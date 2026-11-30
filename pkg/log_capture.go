// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"bufio"
	"context"
	"io"
	"strings"
	"sync"

	lib "github.com/bborbe/agent"
	"github.com/golang/glog"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
)

//counterfeiter:generate -o ../mocks/log_capture.go --fake-name FakeLogCapture . LogCapture

// LogCapture streams a running Job pod's log into a bounded per-Job buffer so a
// failure publish can compose a tail after the container has already terminated.
// It is keyed by Job name because that is the only identity the publish path
// carries: PublishFailure receives the Job name and the pod, never a task id.
type LogCapture interface {
	// Start begins streaming the pod's log for jobName. It is idempotent per job
	// name: a second call while a stream is live is a no-op. An empty jobName or
	// podName is ignored.
	Start(ctx context.Context, taskID lib.TaskIdentifier, namespace, podName, jobName string)
	// Tail returns the most recent buffered output for jobName. ok is false when
	// no capture exists for that job — never started, already released, or the
	// stream could not be opened — and the caller must then fall back to its own
	// read. ok is true with an empty string when the capture exists but the
	// container has produced no output yet.
	Tail(jobName string) (string, bool)
	// Release stops the stream for jobName and drops its buffer. It is
	// idempotent: a second release for the same job is a no-op.
	Release(jobName string)
}

// logTailBuffer holds the most recent lines of one Job pod's log, bounded by
// both logTailMaxLines and logTailMaxBytes. It keeps the NEWEST output: a long
// run drops its oldest lines. A server-side byte cap would do the opposite —
// it stops the stream at the cap — which is why the bound lives here.
type logTailBuffer struct {
	mu    sync.Mutex
	lines []string
	bytes int
}

// Append records one log line and drops the oldest lines until the buffer is
// within both bounds. The last remaining line is never dropped, so a single
// line longer than logTailMaxBytes still yields a tail rather than an empty one.
func (b *logTailBuffer) Append(line string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lines = append(b.lines, line)
	b.bytes += len(line) + 1
	for len(b.lines) > 1 && (len(b.lines) > logTailMaxLines || b.bytes > logTailMaxBytes) {
		b.bytes -= len(b.lines[0]) + 1
		b.lines = b.lines[1:]
	}
}

// Snapshot returns the buffered lines joined with newlines and no trailing
// newline. The caller trims and fences the result.
func (b *logTailBuffer) Snapshot() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Join(b.lines, "\n")
}

// podLogStreamer opens one pod's log stream. The production streamer is built
// from the Kubernetes client; a spec supplies its own so a cancelled stream can
// be observed deterministically.
type podLogStreamer func(ctx context.Context, namespace, podName string) (io.ReadCloser, error)

type logCaptureEntry struct {
	buffer *logTailBuffer
	cancel context.CancelFunc
}

type logCapture struct {
	openStream podLogStreamer
	mu         sync.Mutex
	entries    map[string]*logCaptureEntry
}

// NewLogCapture creates a LogCapture that streams through client. It needs the
// pods/log grant the executor already holds; without it every stream open fails
// and every capture marks itself absent.
func NewLogCapture(client kubernetes.Interface) LogCapture {
	return newLogCaptureWithStreamer(newClientLogStreamer(client))
}

func newLogCaptureWithStreamer(openStream podLogStreamer) LogCapture {
	return &logCapture{
		openStream: openStream,
		entries:    map[string]*logCaptureEntry{},
	}
}

// newClientLogStreamer returns the production streamer. The request carries
// Follow and TailLines only. LimitBytes is deliberately NOT set: the kubelet
// ends a follow stream at that cap, so the buffer would hold the FIRST bytes of
// the log instead of the last (kubectl refuses --follow together with
// --limit-bytes for the same reason). The byte bound is the ring buffer's
// logTailMaxBytes.
func newClientLogStreamer(client kubernetes.Interface) podLogStreamer {
	return func(ctx context.Context, namespace, podName string) (io.ReadCloser, error) {
		tailLines := int64(logTailMaxLines)
		return client.CoreV1().Pods(namespace).
			GetLogs(podName, &corev1.PodLogOptions{
				Follow:    true,
				TailLines: &tailLines,
			}).
			Stream(ctx)
	}
}

// Start implements LogCapture.
func (c *logCapture) Start(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	namespace, podName, jobName string,
) {
	if jobName == "" || podName == "" {
		return
	}
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))

	c.mu.Lock()
	if _, exists := c.entries[jobName]; exists {
		c.mu.Unlock()
		cancel()
		return
	}
	entry := &logCaptureEntry{buffer: &logTailBuffer{}, cancel: cancel}
	c.entries[jobName] = entry
	c.mu.Unlock()

	glog.V(1).Infof(
		"event=log_capture_started task=%s job=%s pod=%s/%s",
		taskID, jobName, namespace, podName,
	)
	go c.stream(streamCtx, entry, taskID, namespace, podName, jobName)
}

// stream reads one pod's log into entry's buffer until the stream ends or the
// context is cancelled. A failed open marks the capture absent so the publish
// path falls back to its own read; a read error after the context was cancelled
// is the normal release path and is not logged.
func (c *logCapture) stream(
	ctx context.Context,
	entry *logCaptureEntry,
	taskID lib.TaskIdentifier,
	namespace, podName, jobName string,
) {
	stream, err := c.openStream(ctx, namespace, podName)
	if err != nil {
		glog.V(1).Infof(
			"event=log_capture_unavailable task=%s job=%s pod=%s/%s error=%v",
			taskID, jobName, namespace, podName, err,
		)
		c.forget(jobName, entry)
		return
	}
	defer func() { _ = stream.Close() }()

	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 0, 64*1024), logTailMaxBytes)
	for scanner.Scan() {
		entry.buffer.Append(scanner.Text())
	}
	if scanner.Err() != nil && ctx.Err() == nil {
		glog.V(1).Infof(
			"event=log_capture_stream_error task=%s job=%s pod=%s/%s error=%v",
			taskID, jobName, namespace, podName, scanner.Err(),
		)
	}
}

// forget removes entry for jobName only when it is still the registered entry.
// A release may already have removed it, and a later start may already have
// replaced it; in both cases the newer entry must survive.
func (c *logCapture) forget(jobName string, entry *logCaptureEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[jobName] == entry {
		delete(c.entries, jobName)
	}
}

// Tail implements LogCapture. The registry mutex and the buffer mutex are
// separate and are never nested.
func (c *logCapture) Tail(jobName string) (string, bool) {
	c.mu.Lock()
	entry, ok := c.entries[jobName]
	c.mu.Unlock()
	if !ok {
		return "", false
	}
	return entry.buffer.Snapshot(), true
}

// Release implements LogCapture. It does not wait for the streaming goroutine:
// the cancelled stream closes, the loop exits, and the buffer is dropped with
// the entry.
func (c *logCapture) Release(jobName string) {
	c.mu.Lock()
	entry, ok := c.entries[jobName]
	if ok {
		delete(c.entries, jobName)
	}
	c.mu.Unlock()
	if !ok {
		return
	}
	entry.cancel()
	glog.V(1).Infof("event=log_capture_released job=%s", jobName)
}

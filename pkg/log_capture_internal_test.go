// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	lib "github.com/bborbe/agent"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// countingReadCloser wraps a reader and signals Close on closed. It is how a
// spec observes that the capture stopped its stream.
type countingReadCloser struct {
	reader io.ReadCloser
	closed chan struct{}
	once   sync.Once
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *countingReadCloser) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.reader.Close()
}

var _ = Describe("logCapture", func() {
	It("bounds the buffer to the last logTailMaxLines lines", func() {
		buffer := &logTailBuffer{}
		for i := 0; i < 250; i++ {
			buffer.Append(fmt.Sprintf("line-%03d", i))
		}

		lines := strings.Split(buffer.Snapshot(), "\n")

		Expect(lines).To(HaveLen(logTailMaxLines))
		Expect(lines[0]).To(Equal("line-050"))
		Expect(lines[len(lines)-1]).To(Equal("line-249"))
	})

	It("bounds the buffer to the last logTailMaxBytes bytes", func() {
		buffer := &logTailBuffer{}
		for i := 0; i < 200; i++ {
			buffer.Append(fmt.Sprintf("line-%03d-", i) + strings.Repeat("x", 392))
		}

		snapshot := buffer.Snapshot()

		Expect(len(snapshot)).To(BeNumerically("<=", logTailMaxBytes))
		Expect(snapshot).NotTo(ContainSubstring("line-000-"))
		Expect(snapshot).To(HaveSuffix(fmt.Sprintf("line-%03d-", 199) + strings.Repeat("x", 392)))
	})

	It("serves the buffered text for the job", func() {
		capture := newLogCaptureWithStreamer(
			func(_ context.Context, _, _ string) (io.ReadCloser, error) {
				return io.NopCloser(
					strings.NewReader("blocked on https://example.invalid/x\n"),
				), nil
			},
		)

		capture.Start(context.Background(), lib.TaskIdentifier("task-1"), "agent", "pod-1", "job-1")

		Eventually(func() string {
			text, ok := capture.Tail("job-1")
			if !ok {
				return ""
			}
			return text
		}).Should(ContainSubstring("blocked on https://example.invalid/x"))
	})

	It("releases the entry and closes the stream", func() {
		streamClosed := make(chan struct{})
		receivedCtxCh := make(chan context.Context, 1)
		capture := newLogCaptureWithStreamer(
			func(ctx context.Context, _, _ string) (io.ReadCloser, error) {
				receivedCtxCh <- ctx
				reader, writer := io.Pipe()
				go func() {
					<-ctx.Done()
					_ = writer.CloseWithError(ctx.Err())
				}()
				return &countingReadCloser{reader: reader, closed: streamClosed}, nil
			},
		)

		capture.Start(context.Background(), lib.TaskIdentifier("task-1"), "agent", "pod-1", "job-1")
		Eventually(func() bool {
			_, ok := capture.Tail("job-1")
			return ok
		}).Should(BeTrue())

		capture.Release("job-1")

		Eventually(streamClosed).Should(BeClosed())
		Eventually(func() bool {
			_, ok := capture.Tail("job-1")
			return ok
		}).Should(BeFalse())

		var receivedCtx context.Context
		Eventually(receivedCtxCh).Should(Receive(&receivedCtx))
		Eventually(func() bool {
			select {
			case <-receivedCtx.Done():
				return true
			default:
				return false
			}
		}).Should(BeTrue())
	})

	It("treats a second release as a no-op", func() {
		var calls atomic.Int32
		capture := newLogCaptureWithStreamer(
			func(ctx context.Context, _, _ string) (io.ReadCloser, error) {
				calls.Add(1)
				reader, writer := io.Pipe()
				go func() {
					<-ctx.Done()
					_ = writer.CloseWithError(ctx.Err())
				}()
				return io.NopCloser(reader), nil
			},
		)

		Expect(func() {
			capture.Release("never-started")
			capture.Release("never-started")
		}).NotTo(Panic())

		capture.Start(context.Background(), lib.TaskIdentifier("task-1"), "agent", "pod-1", "job-1")
		capture.Release("job-1")
		capture.Release("job-1")

		Eventually(func() int32 { return calls.Load() }).Should(Equal(int32(1)))
		_, ok := capture.Tail("job-1")
		Expect(ok).To(BeFalse())
	})

	It("opens one stream per job", func() {
		var calls atomic.Int32
		reader, writer := io.Pipe()
		defer func() { _ = writer.Close() }()
		capture := newLogCaptureWithStreamer(
			func(ctx context.Context, _, _ string) (io.ReadCloser, error) {
				calls.Add(1)
				go func() {
					<-ctx.Done()
					_ = writer.CloseWithError(ctx.Err())
				}()
				return io.NopCloser(reader), nil
			},
		)

		capture.Start(context.Background(), lib.TaskIdentifier("task-1"), "agent", "pod-1", "job-1")
		capture.Start(context.Background(), lib.TaskIdentifier("task-1"), "agent", "pod-1", "job-1")

		Eventually(func() int32 { return calls.Load() }).Should(Equal(int32(1)))
		Consistently(func() int32 { return calls.Load() }).Should(Equal(int32(1)))

		_, err := writer.Write([]byte("second line\n"))
		Expect(err).ToNot(HaveOccurred())
		Eventually(func() string {
			text, ok := capture.Tail("job-1")
			if !ok {
				return ""
			}
			return text
		}).Should(ContainSubstring("second line"))

		capture.Release("job-1")
	})
})

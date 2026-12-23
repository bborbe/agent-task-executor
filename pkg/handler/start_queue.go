// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"sync"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// startQueue holds tasks the event handler has accepted for start. The Kafka
// consumer only enqueues; a bounded set of starters drains the queue and runs
// the spawn path (claim + Job create) outside the consumer, so a slow claim
// never stops the consumer reading the next event.
//
// Coalescing: the queue is keyed by task identifier, so only the newest event
// for a task is kept. A task already in flight is marked again; when the
// starter finishes, the newest snapshot is queued once more.
type startQueue struct {
	mu       sync.Mutex
	pending  map[lib.TaskIdentifier]startEntry
	order    []lib.TaskIdentifier
	inFlight map[lib.TaskIdentifier]struct{}
	wake     chan struct{}
	now      libtime.CurrentDateTimeGetter
}

type startEntry struct {
	task     lib.Task
	config   *pkg.AgentConfiguration
	queuedAt time.Time
}

func newStartQueue(now libtime.CurrentDateTimeGetter) *startQueue {
	return &startQueue{
		pending:  make(map[lib.TaskIdentifier]startEntry),
		inFlight: make(map[lib.TaskIdentifier]struct{}),
		wake:     make(chan struct{}, 1),
		now:      now,
	}
}

// enqueue records a task for start. A newer snapshot for the same task replaces
// an older pending one; a snapshot arriving while the task is in flight is kept
// and queued again when the starter finishes.
func (q *startQueue) enqueue(task lib.Task, config *pkg.AgentConfiguration) {
	q.mu.Lock()
	id := task.TaskIdentifier
	if _, ok := q.pending[id]; !ok {
		q.order = append(q.order, id)
	}
	q.pending[id] = startEntry{task: task, config: config, queuedAt: q.now.Now().Time()}
	q.updateMetricsLocked()
	q.mu.Unlock()
	q.signal()
}

// next blocks until a pending task is available and not already in flight.
// Returns false when ctx is cancelled.
func (q *startQueue) next(ctx context.Context) (startEntry, bool) {
	for {
		select {
		case <-ctx.Done():
			return startEntry{}, false
		default:
		}
		q.mu.Lock()
		for i, id := range q.order {
			if _, ok := q.pending[id]; !ok {
				continue
			}
			if _, busy := q.inFlight[id]; busy {
				continue
			}
			q.order = append(q.order[:i], q.order[i+1:]...)
			entry := q.pending[id]
			delete(q.pending, id)
			q.inFlight[id] = struct{}{}
			q.updateMetricsLocked()
			q.mu.Unlock()
			return entry, true
		}
		q.updateMetricsLocked()
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return startEntry{}, false
		case <-q.wake:
		case <-time.After(startQueueMetricsInterval):
			q.refreshMetrics()
		}
	}
}

// done marks the task's in-flight start as finished. A newer snapshot queued
// while it was in flight stays pending and is picked up by the next next().
func (q *startQueue) done(id lib.TaskIdentifier) {
	q.mu.Lock()
	delete(q.inFlight, id)
	q.updateMetricsLocked()
	q.mu.Unlock()
	q.signal()
}

func (q *startQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// refreshMetrics republishes the queue gauges so the oldest-age gauge keeps
// moving while the queue is idle.
func (q *startQueue) refreshMetrics() {
	q.mu.Lock()
	q.updateMetricsLocked()
	q.mu.Unlock()
}

func (q *startQueue) updateMetricsLocked() {
	metrics.StartQueueLength.Set(float64(len(q.pending)))
	var oldest time.Time
	for _, entry := range q.pending {
		if oldest.IsZero() || entry.queuedAt.Before(oldest) {
			oldest = entry.queuedAt
		}
	}
	if oldest.IsZero() {
		metrics.StartQueueOldestAgeSeconds.Set(0)
		return
	}
	metrics.StartQueueOldestAgeSeconds.Set(q.now.Now().Time().Sub(oldest).Seconds())
}

// DefaultStartWorkers is the bounded starter pool size: enough to keep the
// consumer flowing while one claim hangs, small enough not to multiply load on
// git-rest and vault-api. One until pkg/claim is safe for concurrent claims
// (per-key locking, no mutex across HTTP); raise it then.
const DefaultStartWorkers = 1

// startQueueMetricsInterval is how often the queue gauges are refreshed while
// the queue is idle.
const startQueueMetricsInterval = 5 * time.Second

// defaultCandidateTimeout bounds one candidate drive when no
// RECONCILE_CANDIDATE_TIMEOUT is configured. It is independent of the reconcile
// pass deadline so a pass deadline cannot cancel an in-flight claim read.
const defaultCandidateTimeout = 60 * time.Second

// RunStartWorker is one starter: it takes queued starts and runs the spawn path
// outside the Kafka consumer. main.go runs a bounded number of these as run
// funcs.
func (h *taskEventHandler) RunStartWorker(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		entry, ok := h.startQueue.next(ctx)
		if !ok {
			return nil
		}
		timeout := h.candidateTimeout
		if timeout <= 0 {
			timeout = defaultCandidateTimeout
		}
		driveCtx, cancel := context.WithTimeout(ctx, timeout)
		h.runQueuedStart(driveCtx, entry)
		cancel()
		h.startQueue.done(entry.task.TaskIdentifier)
	}
}

// runQueuedStart runs the spawn path for one queued task. The queued snapshot
// can be old, so the task's current state is re-read from the view first and a
// task that is now terminal or no longer spawnable is skipped.
func (h *taskEventHandler) runQueuedStart(ctx context.Context, entry startEntry) {
	task, ok := h.freshStartTask(entry.task)
	if !ok {
		return
	}
	if _, err := h.spawnIfNeeded(ctx, task, entry.config); err != nil {
		glog.Warningf(
			"event=queued_start_failed task=%s err=%v: reconcile will retry",
			task.TaskIdentifier, err,
		)
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
	}
}

// freshStartTask re-reads the task's current state from the view and reports
// whether the queued start may proceed. A task that is now terminal or no
// longer in a spawnable phase is skipped.
func (h *taskEventHandler) freshStartTask(task lib.Task) (lib.Task, bool) {
	if h.view == nil {
		return task, true
	}
	fresh, ok := h.view.Get(task.TaskIdentifier)
	if !ok {
		return task, true
	}
	if IsTerminalStatus(fresh.Frontmatter.Status()) {
		metrics.TaskEventsTotal.WithLabelValues("skipped_terminal_status").Inc()
		return task, false
	}
	if phase := fresh.Frontmatter.Phase(); phase != nil && applyPhaseGate(fresh, *phase) {
		metrics.TaskEventsTotal.WithLabelValues("skipped_terminal_phase").Inc()
		return task, false
	}
	return fresh, true
}

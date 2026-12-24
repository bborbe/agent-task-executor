// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"reflect"
	"sync"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/run"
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
//
// Bound: the queue holds at most one entry per distinct task identifier, and
// only tasks that passed the spawnable filter (in_progress, a spawnable phase,
// an assignee) are enqueued. Its size is therefore bounded by the number of
// distinct open tasks, and a newer event for a task replaces its entry instead
// of adding one — no task is ever dropped when many events arrive.
type startQueue struct {
	mu       sync.Mutex
	pending  map[lib.TaskIdentifier]startEntry
	order    []lib.TaskIdentifier
	inFlight map[lib.TaskIdentifier]lib.Task
	wake     chan struct{}
	now      libtime.CurrentDateTimeGetter
	// lastMetricsAt is when the queue gauges were last refreshed. While a
	// backlog exists next() returns immediately with the next entry, so the idle
	// metrics tick never runs; enqueue and next refresh the oldest-age gauge at
	// most once per startQueueMetricsInterval instead of leaving it at 0.
	lastMetricsAt time.Time
}

type startEntry struct {
	task   lib.Task
	config *pkg.AgentConfiguration
	// claim pins the reconcile pass's removal epoch for a candidate it queued;
	// nil for the Kafka consumer path.
	claim *deferredClaim
	// fromReconcile marks an entry queued by the reconcile pass, so the starter
	// counts the redrive only once the spawn actually happened.
	fromReconcile bool
	// fromDeferred marks an entry queued by the deferred-respawn loop in lock
	// mode, so the starter clears the queued_at stamp and emits the
	// respawn_after_grace_window signal once the spawn actually happened.
	fromDeferred bool
	queuedAt     time.Time
}

func newStartQueue(now libtime.CurrentDateTimeGetter) *startQueue {
	return &startQueue{
		pending:  make(map[lib.TaskIdentifier]startEntry),
		inFlight: make(map[lib.TaskIdentifier]lib.Task),
		wake:     make(chan struct{}, 1),
		now:      now,
	}
}

// enqueue records a task for start. A newer snapshot for the same task replaces
// an older pending one (keeping the first queuedAt, so a coalesced task is not
// reported as younger than it is); a snapshot arriving while the task is in
// flight is kept and queued again when the starter finishes — dropped again by
// done when that start succeeded with the same snapshot, so an identical
// repeat does not start a second time, but kept when the start failed.
func (q *startQueue) enqueue(
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
	fromReconcile bool,
) {
	q.enqueueEntry(task, config, claim, fromReconcile, false)
}

// enqueueDeferred queues a due deferred-respawn entry in lock mode, carrying
// the fromDeferred flag so the starter clears the queued_at stamp and emits the
// respawn_after_grace_window signal when the spawn succeeds.
func (q *startQueue) enqueueDeferred(
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
) {
	q.enqueueEntry(task, config, claim, false, true)
}

func (q *startQueue) enqueueEntry(
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
	fromReconcile bool,
	fromDeferred bool,
) {
	q.mu.Lock()
	id := task.TaskIdentifier
	queuedAt := q.now.Now().Time()
	if prev, ok := q.pending[id]; ok {
		queuedAt = prev.queuedAt
		fromDeferred = fromDeferred || prev.fromDeferred
	} else {
		q.order = append(q.order, id)
	}
	q.pending[id] = startEntry{
		task:          task,
		config:        config,
		claim:         claim,
		fromReconcile: fromReconcile,
		fromDeferred:  fromDeferred,
		queuedAt:      queuedAt,
	}
	metrics.StartQueueLength.Set(float64(len(q.pending)))
	q.mu.Unlock()
	q.signal()
	q.maybeRefreshMetrics()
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
		// Drop ids that are no longer pending so the list does not grow over a
		// long-lived pod.
		kept := q.order[:0]
		for _, id := range q.order {
			if _, ok := q.pending[id]; ok {
				kept = append(kept, id)
			}
		}
		q.order = kept
		for i, id := range q.order {
			if _, busy := q.inFlight[id]; busy {
				continue
			}
			q.order = append(q.order[:i], q.order[i+1:]...)
			entry := q.pending[id]
			delete(q.pending, id)
			q.inFlight[id] = entry.task
			metrics.StartQueueLength.Set(float64(len(q.pending)))
			q.mu.Unlock()
			q.maybeRefreshMetrics()
			return entry, true
		}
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
func (q *startQueue) done(id lib.TaskIdentifier, started bool) {
	q.mu.Lock()
	running := q.inFlight[id]
	delete(q.inFlight, id)
	if started {
		// An identical snapshot that arrived while this start was in flight is
		// dropped: the task just started, so a second attempt would be a
		// duplicate. A failed start leaves it pending to be retried.
		if pending, ok := q.pending[id]; ok && reflect.DeepEqual(pending.task, running) {
			delete(q.pending, id)
			q.removeOrderLocked(id)
		}
	}
	metrics.StartQueueLength.Set(float64(len(q.pending)))
	q.mu.Unlock()
	q.signal()
	q.maybeRefreshMetrics()
}

// removeOrderLocked drops id from the pending order list.
func (q *startQueue) removeOrderLocked(id lib.TaskIdentifier) {
	for i, existing := range q.order {
		if existing == id {
			q.order = append(q.order[:i], q.order[i+1:]...)
			return
		}
	}
}

func (q *startQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// maybeRefreshMetrics refreshes the oldest-age gauge when the metrics interval
// has elapsed since the last refresh. It runs from enqueue and next so a
// backlog keeps the gauge current even though next() never blocks while entries
// are pending.
func (q *startQueue) maybeRefreshMetrics() {
	q.mu.Lock()
	due := q.metricsDueLocked()
	q.mu.Unlock()
	if due {
		q.refreshMetrics()
	}
}

// metricsDueLocked reports whether the oldest-age gauge is due for a refresh
// and records the refresh as taken. The caller holds q.mu.
func (q *startQueue) metricsDueLocked() bool {
	now := q.now.Now().Time()
	if !q.lastMetricsAt.IsZero() && now.Sub(q.lastMetricsAt) < startQueueMetricsInterval {
		return false
	}
	q.lastMetricsAt = now
	return true
}

// refreshMetrics republishes the oldest-age gauge. It walks the pending map, so
// callers reach it through maybeRefreshMetrics or the idle tick, never once per
// enqueue or dequeue.
func (q *startQueue) refreshMetrics() {
	now := q.now.Now().Time()
	q.mu.Lock()
	q.lastMetricsAt = now
	var oldest time.Time
	for _, entry := range q.pending {
		if oldest.IsZero() || entry.queuedAt.Before(oldest) {
			oldest = entry.queuedAt
		}
	}
	q.mu.Unlock()
	if oldest.IsZero() {
		metrics.StartQueueOldestAgeSeconds.Set(0)
		return
	}
	metrics.StartQueueOldestAgeSeconds.Set(now.Sub(oldest).Seconds())
}

// DefaultStartWorkers is the bounded starter pool size: enough to keep the
// consumer flowing while one claim hangs, small enough not to multiply load on
// git-rest and vault-api. The per-assignee spawn lock is narrowed to admission
// and the Job create (the claim runs outside it, see spawn_reservation.go), so
// several starters can run claims of one assignee in parallel. The default stays
// 1 until the starter count is measured on nuke dev and raised through the
// rollout.
const DefaultStartWorkers = 1

// startQueueMetricsInterval is how often the queue gauges are refreshed while
// the queue is idle.
const startQueueMetricsInterval = 5 * time.Second

// defaultCandidateTimeout bounds one candidate drive when no
// RECONCILE_CANDIDATE_TIMEOUT is configured. It is independent of the reconcile
// pass deadline so a pass deadline cannot cancel an in-flight claim read.
const defaultCandidateTimeout = 60 * time.Second

// RunStartWorkers runs the configured number of starters concurrently and
// blocks until they return. main.go runs this as one run func.
func (h *taskEventHandler) RunStartWorkers(ctx context.Context) error {
	n := h.startWorkers
	if n < 1 {
		n = 1
	}
	funcs := make([]run.Func, 0, n)
	for i := 0; i < n; i++ {
		funcs = append(funcs, h.RunStartWorker)
	}
	for err := range run.Run(ctx, funcs...) {
		if err != nil {
			return err
		}
	}
	return nil
}

// RunStartWorker is one starter: it takes queued starts and runs the spawn path
// outside the Kafka consumer.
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
		if h.lockEnabled && timeout < lockStartBudget {
			// The lock take needs its own 70 s call plus resolution checks and the
			// pre-take floor, so the start context must outlive lockStartBudget.
			timeout = lockStartBudget
		}
		driveCtx, cancel := context.WithTimeout(ctx, timeout)
		started := h.runQueuedStart(driveCtx, entry)
		cancel()
		h.startQueue.done(entry.task.TaskIdentifier, started)
	}
}

// runQueuedStart runs the spawn path for one queued task and reports whether a
// Job was actually started. The queued snapshot can be old, so the task's
// current state is re-read from the view first and a task that is now terminal
// or no longer spawnable is skipped.
func (h *taskEventHandler) runQueuedStart(ctx context.Context, entry startEntry) bool {
	task, ok := h.freshStartTask(entry.task)
	if !ok {
		if entry.fromDeferred {
			h.clearQueuedAtStampIfNotDeferred(entry.task.TaskIdentifier)
		}
		return false
	}
	outcome, err := h.spawnIfNeededClaimed(ctx, task, entry.config, entry.claim)
	if err != nil {
		glog.Warningf(
			"event=queued_start_failed task=%s err=%v: reconcile will retry",
			task.TaskIdentifier, err,
		)
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		if entry.fromDeferred {
			h.clearQueuedAtStampIfNotDeferred(task.TaskIdentifier)
		}
		return false
	}
	started := outcome == spawnOutcomeSpawned
	if entry.fromDeferred {
		// The queued replay ended the deferral: clear the stamp unless the task
		// was re-parked, and keep the respawn_after_grace_window signal that the
		// synchronous deferred path emits.
		h.clearQueuedAtStampIfNotDeferred(task.TaskIdentifier)
		if started {
			jobStartedAt, _ := entry.task.Frontmatter.JobStartedAt()
			elapsed := h.currentDateTime.Now().Time().Sub(jobStartedAt)
			glog.V(1).Infof(
				"event=respawn_after_grace_window task=%s current_job=%s elapsed=%.0fs",
				entry.task.TaskIdentifier, entry.task.Frontmatter.CurrentJob(), elapsed.Seconds(),
			)
			metrics.TaskEventsTotal.WithLabelValues("respawn_after_grace_window").Inc()
		}
	}
	if started && entry.fromReconcile {
		metrics.ReconcileRedrivenTotal.Inc()
		glog.Infof("event=reconcile_redrive task=%s", task.TaskIdentifier)
	}
	return started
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

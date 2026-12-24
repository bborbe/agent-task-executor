// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"strings"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// RecordRunFailure implements claim.RunFailureRecorder: a fenced or lost claim
// stopped a run without a result, so the run is recorded as failed and the
// task's older success record is superseded.
//
// Before recording anything it checks the shared success store for a success
// this run recorded at the phase the Job was spawned for. The spawn phase comes
// from trigger_scope ("phase:ref"), which the controller writes at spawn and
// keeps controller-owned, so it still names the Job's phase after the agent has
// moved the task on; a successful run is left alone. A failed lookup writes
// nothing and returns the error, because the store that failed is usually the
// one whose outage caused the fence; the lease manager retries on a later tick.
//
// It returns an error until the record has landed. It records in two places:
//
//  1. the shared success store gets a run-failure record, which supersedes every
//     older success record of the task, so no reconcile pass or peer can
//     republish an older success as this run's result;
//  2. the task page gets the "## Failure" section and last_result_status failed
//     via PublishRunFailure, which deliberately writes neither trigger_count
//     nor max_triggers nor a re-drive failure — an infrastructure stop must
//     allow a later re-run and never count toward the crash class or the cap.
//
// The pod's in-memory success record is cleared only on the path that records a
// failure, after the check, so a real success is never dropped from memory. On
// the lookup-error path a provably older in-memory success is cleared so the pod
// does not republish it while the store is unreadable, while this run's own
// success is kept.
func (h *taskEventHandler) RecordRunFailure(
	ctx context.Context,
	taskID string,
	reason string,
) error {
	task, hasTask := h.view.Get(lib.TaskIdentifier(taskID))
	if hasTask {
		skip, err := h.succeededRunDecision(ctx, task, taskID, reason)
		if err != nil {
			return err
		}
		if skip {
			// The run already recorded a success, so this failure is moot. Drop
			// any publish marker a failed earlier attempt left, so a later
			// failure of the same task and reason still publishes its page.
			h.clearRunFailurePublished(taskID, reason)
			return nil
		}
	}
	h.taskStore.ClearSucceeded(lib.TaskIdentifier(taskID))
	now := h.currentDateTime.Now()
	var firstErr error
	if store := h.successStore(); store != nil {
		if err := store.RecordFailure(ctx, taskID, now); err != nil {
			glog.Warningf(
				"event=run_failure_store_failed task=%s reason=%s error=%v",
				taskID,
				reason,
				err,
			)
			firstErr = err
		}
	}
	if !hasTask {
		// The task is not in this executor's view (another vault, or already
		// gone). The shared failure record above is what the reconcile reads, so
		// the outcome is recorded; there is no page to publish to.
		glog.Warningf(
			"event=run_failure_task_missing task=%s reason=%s",
			taskID,
			reason,
		)
		if firstErr == nil {
			// The record landed with no page to publish; drop any publish marker
			// a failed earlier attempt left, so a later failure of the same task
			// and reason still publishes its page.
			h.clearRunFailurePublished(taskID, reason)
		}
		return firstErr
	}
	jobName := task.Frontmatter.CurrentJob()
	if jobName == "" {
		jobName = "claim-" + reason + "-" + taskID
	}
	// The page is published once per failure. A retry — the lease manager
	// retries while the record has not landed — must not republish it: while the
	// store is down the page write is usually down too, and each retry would
	// write the same Failure section again.
	if err := h.publishRunFailureOnce(ctx, task, jobName, taskID, reason); err != nil {
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil {
		// The record landed; a later failure of the same task is a new run and
		// publishes its own page.
		h.clearRunFailurePublished(taskID, reason)
	}
	return firstErr
}

// publishRunFailureOnce publishes the failure page unless this handler already
// published it for this task and reason, and records the publish when it
// succeeds.
func (h *taskEventHandler) publishRunFailureOnce(
	ctx context.Context,
	task lib.Task,
	jobName string,
	taskID string,
	reason string,
) error {
	if h.runFailurePublished(taskID, reason) {
		return nil
	}
	if err := h.resultPublisher.PublishRunFailure(ctx, task, jobName, reason); err != nil {
		glog.Warningf(
			"event=run_failure_publish_failed task=%s job=%s reason=%s error=%v",
			taskID,
			jobName,
			reason,
			err,
		)
		return err
	}
	h.markRunFailurePublished(taskID, reason)
	return nil
}

// runFailurePublishKey names one published failure page: a task can fail with
// the same reason more than once across runs, and each run's page is its own.
func runFailurePublishKey(taskID string, reason string) string {
	return taskID + "\x00" + reason
}

// runFailurePublished reports whether this failure page has already been
// published by this handler.
func (h *taskEventHandler) runFailurePublished(taskID string, reason string) bool {
	h.runFailurePublishMu.Lock()
	defer h.runFailurePublishMu.Unlock()
	_, ok := h.runFailurePublishedPages[runFailurePublishKey(taskID, reason)]
	return ok
}

// markRunFailurePublished records that the failure page has been published, so
// a retry of the same failure does not publish it again.
func (h *taskEventHandler) markRunFailurePublished(taskID string, reason string) {
	h.runFailurePublishMu.Lock()
	defer h.runFailurePublishMu.Unlock()
	if h.runFailurePublishedPages == nil {
		h.runFailurePublishedPages = map[string]struct{}{}
	}
	h.runFailurePublishedPages[runFailurePublishKey(taskID, reason)] = struct{}{}
}

// clearRunFailurePublished drops the marker once the whole record has landed, so
// a later failure of the same task publishes its own page.
func (h *taskEventHandler) clearRunFailurePublished(taskID string, reason string) {
	h.runFailurePublishMu.Lock()
	defer h.runFailurePublishMu.Unlock()
	delete(h.runFailurePublishedPages, runFailurePublishKey(taskID, reason))
}

// succeededRunDecision reports whether the recorder must skip the failure
// write because this run already recorded a success, and returns an error when
// the success lookup failed. A failed read is not evidence that the run produced
// no result: nothing is written and the error is returned so the lease manager
// retries; only an in-memory success that cannot be this run's is cleared so the
// pod does not republish an older one while the store is unreadable.
func (h *taskEventHandler) succeededRunDecision(
	ctx context.Context,
	task lib.Task,
	taskID string,
	reason string,
) (bool, error) {
	startedAt, hasStart := runStartedAt(ctx, task)
	if !hasStart {
		return false, nil
	}
	succeeded, err := h.runAlreadySucceeded(ctx, task, taskID, startedAt)
	if err != nil {
		h.clearStaleMemorySuccess(task, taskID, startedAt)
		glog.Warningf(
			"event=run_failure_lookup_failed task=%s reason=%s error=%v",
			taskID,
			reason,
			err,
		)
		return false, err
	}
	if succeeded {
		// The Job completed and recorded its own success before the claim was
		// fenced (e.g. renewals failed during the success hold). Do not replace
		// a real result with a failure record.
		glog.Infof(
			"event=run_failure_skipped_succeeded task=%s reason=%s",
			taskID,
			reason,
		)
		return true, nil
	}
	return false, nil
}

// runStartedAt returns the instant the task's current Job started, from
// job_started_at. A missing or unreadable value reports false, which the caller
// may treat as "not succeeded".
func runStartedAt(ctx context.Context, task lib.Task) (libtime.DateTime, bool) {
	startedRaw, ok := task.Frontmatter.String("job_started_at")
	if !ok || startedRaw == "" {
		return libtime.DateTime{}, false
	}
	startedAt, err := libtime.ParseDateTime(ctx, startedRaw)
	if err != nil {
		return libtime.DateTime{}, false
	}
	return *startedAt, true
}

// spawnPhase returns the phase the task's current Job was spawned for.
//
// trigger_scope is "phase:ref", written by the controller at spawn and kept
// controller-owned against an agent's stale snapshot, so it still names the
// spawn phase after the agent has advanced the task to another phase. A task
// with no usable trigger_scope falls back to its current phase.
func spawnPhase(task lib.Task) string {
	if scope, ok := task.Frontmatter.String("trigger_scope"); ok && scope != "" {
		if phase, _, found := strings.Cut(scope, ":"); found && phase != "" {
			return phase
		}
	}
	return taskPhase(task)
}

// runAlreadySucceeded reports whether this run recorded a success at the phase
// the Job was spawned for, at or after the Job started. A store read error is
// returned, never treated as "not succeeded". A Job that completed before its
// claim was fenced produced a real result, which a failure record must not
// replace.
func (h *taskEventHandler) runAlreadySucceeded(
	ctx context.Context,
	task lib.Task,
	taskID string,
	startedAt libtime.DateTime,
) (bool, error) {
	store := h.successStore()
	if store == nil {
		return false, nil
	}
	phase := spawnPhase(task)
	at, found, err := store.Lookup(ctx, taskID, phase)
	if err != nil {
		return false, errors.Wrapf(
			ctx, err, "look up success for task %s at phase %q", taskID, phase,
		)
	}
	if !found {
		return false, nil
	}
	return !at.Time().Before(startedAt.Time()), nil
}

// clearStaleMemorySuccess drops the pod's in-memory success record when it
// cannot be this run's own (a different phase, or completed before the Job
// started). Used on the lookup-error path: this run's own success is kept, while
// an older success is cleared so the pod does not republish it while the shared
// store is unreadable.
func (h *taskEventHandler) clearStaleMemorySuccess(
	task lib.Task,
	taskID string,
	startedAt libtime.DateTime,
) {
	memory, ok := h.taskStore.LastSucceeded(lib.TaskIdentifier(taskID))
	if !ok {
		return
	}
	if memory.Phase == spawnPhase(task) && !memory.CompletedAt.Before(startedAt.Time()) {
		return
	}
	h.taskStore.ClearSucceeded(lib.TaskIdentifier(taskID))
}

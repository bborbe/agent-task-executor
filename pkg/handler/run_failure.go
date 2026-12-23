// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// RecordRunFailure implements claim.RunFailureRecorder: a fenced or lost claim
// stopped a run without a result, so the run is recorded as failed and the
// task's older success record is superseded.
//
// It returns an error until the record has landed, because the store that
// failed is usually the one whose outage caused the fence; the lease manager
// retries it on every later tick. It records in two places:
//
//  1. the shared success store gets a run-failure record, which supersedes every
//     older success record of the task, so no reconcile pass or peer can
//     republish an older success as this run's result;
//  2. the task page gets the "## Failure" section and last_result_status failed
//     via PublishRunFailure, which deliberately writes neither trigger_count
//     nor max_triggers nor a re-drive failure — an infrastructure stop must
//     allow a later re-run and never count toward the crash class or the cap.
//
// The pod's in-memory success record is cleared first, so even while the shared
// write is still retrying this pod stops treating the older success as current.
func (h *taskEventHandler) RecordRunFailure(
	ctx context.Context,
	taskID string,
	reason string,
) error {
	h.taskStore.ClearSucceeded(lib.TaskIdentifier(taskID))
	task, hasTask := h.view.Get(lib.TaskIdentifier(taskID))
	if hasTask && h.runAlreadySucceeded(ctx, task, taskID) {
		// The Job completed and recorded its own success before the claim was
		// fenced (e.g. renewals failed during the success hold). Do not replace
		// a real result with a failure record.
		glog.Infof(
			"event=run_failure_skipped_succeeded task=%s reason=%s",
			taskID,
			reason,
		)
		return nil
	}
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
		return firstErr
	}
	jobName := task.Frontmatter.CurrentJob()
	if jobName == "" {
		jobName = "claim-" + reason + "-" + taskID
	}
	if err := h.resultPublisher.PublishRunFailure(
		ctx,
		task,
		jobName,
		reason,
	); err != nil {
		glog.Warningf(
			"event=run_failure_publish_failed task=%s job=%s reason=%s error=%v",
			taskID,
			jobName,
			reason,
			err,
		)
		if firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// runAlreadySucceeded reports whether the task's current run recorded a success
// at its current phase after it started. A Job that completed before its claim
// was fenced produced a real result, which a failure record must not replace.
func (h *taskEventHandler) runAlreadySucceeded(
	ctx context.Context,
	task lib.Task,
	taskID string,
) bool {
	startedRaw, ok := task.Frontmatter.String("job_started_at")
	if !ok || startedRaw == "" {
		return false
	}
	startedAt, err := libtime.ParseDateTime(ctx, startedRaw)
	if err != nil {
		return false
	}
	store := h.successStore()
	if store == nil {
		return false
	}
	at, found, err := store.Lookup(ctx, taskID, taskPhase(task))
	if err != nil || !found {
		return false
	}
	return !at.Time().Before(startedAt.Time())
}

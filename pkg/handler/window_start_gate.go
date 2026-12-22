// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"time"

	lib "github.com/bborbe/agent"
	"github.com/golang/glog"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// suppressForStartedInWindow reports whether the task already started a Job
// inside the current run window, and if so suppresses the spawn until the
// window closes.
//
// It replaces the run_claim gate's missing producer. The run_claim gate
// (run_claim_gate.go) reads a frontmatter key written at execution start, but
// its only producer was removed on 2026-11-21 (bborbe/trading 7dcb280087)
// because the vault API refuses the run_claim field, and the operator decided
// the field stays out of the PATCH allowlist — so the gate reads a key nothing
// writes and never fires. job_started_at is written by the executor itself at
// every spawn (PublishSpawnNotification), so a task whose job_started_at falls
// inside the current run window has already had its start and must not be
// started again in that window.
//
// Only a configured run window bounds a task here: an agent with no runWindow
// is never suppressed by this gate. A task that has never started (no
// job_started_at) is admitted. An unparseable value is admitted too, the same
// direction suppressForLiveRunClaim takes, because a value the executor wrote
// and cannot read must not strand the task for a whole window.
func (h *taskEventHandler) suppressForStartedInWindow(
	task lib.Task,
	config *pkg.AgentConfiguration,
) bool {
	if config == nil {
		return false
	}
	window := pkg.EffectiveRunWindow(task, config.RunWindow)
	if window == nil {
		return false
	}
	now := h.currentDateTime.Now().Time()
	windowStart, ok := pkg.CurrentRunWindowStart(now, window)
	if !ok {
		// Outside the window: deferIfOutsideRunWindow owns that decision.
		return false
	}
	startedAt, err := task.Frontmatter.JobStartedAt()
	if err != nil || startedAt.IsZero() {
		return false
	}
	if startedAt.Before(windowStart) {
		return false
	}
	glog.V(1).Infof(
		"event=spawn_suppressed_window_started task=%s job_started_at=%s window_start=%s",
		task.TaskIdentifier,
		startedAt.UTC().Format(time.RFC3339),
		windowStart.UTC().Format(time.RFC3339),
	)
	metrics.TaskEventsTotal.WithLabelValues("skipped_window_started").Inc()
	return true
}

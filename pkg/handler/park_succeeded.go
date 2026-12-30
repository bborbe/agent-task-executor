// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/vault/pkg/domain"
	"github.com/golang/glog"

	"github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

const (
	// landedNoteBudget bounds how much of a reconcile pass noteParkLanded may
	// spend on the shared park snapshot and landed-marker writes. The ref store
	// is slow under load (measured 2026-12-20: PUTs timing out at 30 s), and an
	// unbounded write loop starved the pass of its whole 45 s budget, aborting
	// it with evaluated=0.
	landedNoteBudget = 5 * time.Second
	// landedMarkerWriteTimeout bounds one shared landed-marker PUT.
	landedMarkerWriteTimeout = 2 * time.Second
)

// maxRedrivesWithoutAdvance bounds how many spawns a task may accumulate at one
// phase:ref scope on a non-done result before the park proceeds anyway.
//
// It exists because the park is the only thing that stops a task re-spawning
// forever at an unchanged phase, and the trigger cap that would otherwise bound
// it engages only for a task with a ref or an explicit max_triggers. A
// human-authored task carrying neither is uncapped by design, so a run that ends
// in_progress without advancing — a step runner saving progress and exiting —
// would re-drive every grace period indefinitely. Three is deliberately more
// permissive than the single run the park used to allow: a transient failure now
// gets retried, and only a task that cannot get past the phase is escalated.
const maxRedrivesWithoutAdvance = 3

// redriveBudgetSpent reports whether a task has used up its re-drive budget at
// the scope it is still sitting at, so a non-done result should park instead of
// re-driving again.
//
// trigger_count is the counter rather than a new one: it is charged once per
// spawn (recordTriggerSpawn) and scoped to phase:ref, resetting to 1 whenever
// that scope changes (triggerBudgetWrite). It therefore reads as "spawns at this
// scope since the task last advanced". That scoping only holds because
// trigger_scope and trigger_count are CONTROLLER-owned — the controller's result
// writer keeps the on-disk value over an agent's spawn-time snapshot
// (bborbe/agent-task-controller, controllerOwnedFields, v0.22.3) — so an agent
// pod cannot reset the counter it is being measured by. Without that guard the
// count would be rewritten by every delivery and the cap would never fire.
//
// The scope comparison is load-bearing, not defensive: the scope is only
// rewritten on the NEXT spawn, so between a phase change and that spawn the count
// still belongs to the old scope. A count-only check would cap a task that has
// just advanced, stranding exactly the task the reset exists to release — the
// same hazard redriveStreakCapped documents for its own counter.
func redriveBudgetSpent(task lib.Task) bool {
	if task.Frontmatter.TriggerCount() < maxRedrivesWithoutAdvance {
		return false
	}
	storedScope, hasScope := task.Frontmatter.String("trigger_scope")
	if !hasScope || storedScope != triggerScope(task.Frontmatter) {
		return false
	}
	return true
}

// suppressOrPark reports whether this pass must not spawn, and is the single
// entry point the reconcile uses so both decisions share one clock: inside the
// write-back grace recentlySucceeded suppresses, and past it a task still at the
// phase its last Job succeeded for is parked.
func (h *taskEventHandler) suppressOrPark(ctx context.Context, task lib.Task) bool {
	if h.recentlySucceeded(ctx, task) {
		return true
	}
	if _, recurring := recurringPeriod(task.Frontmatter); recurring {
		// A recurring task is released at its cadence and is never parked. Its phase
		// does not advance between occurrences, so a park would send a human to the
		// same record on every run — the outcome the cadence release exists to avoid.
		return false
	}
	return h.parkSucceededWithoutPhaseMove(ctx, task)
}

// parkSucceededWithoutPhaseMove publishes phase human_review for a task whose
// last Job succeeded at the phase the task is still at, and reports whether it
// parked.
//
// It runs in the shared spawn funnel, immediately after recentlySucceeded — the
// funnel every spawn path goes through (the reconcile, the Kafka consumer and
// the deferred-respawn loop), not the reconcile alone. That placement is the
// whole point: a succeeded Job whose phase never moved will never be advanced by
// anything else, so without a park the reconcile finds the task eligible on
// every pass and re-spawns it forever.
//
// "Succeeded Job" is not the same as "the agent finished cleanly", and this is
// where that distinction is made. The park reads last_result_status, which the
// agent's delivery stamps and the spawn notification clears:
//
//   - done — the run finished and did not advance the phase. Park.
//   - failed — the run reported a transient failure. Re-drive, up to
//     maxRedrivesWithoutAdvance spawns at this scope, then park anyway.
//   - in_progress — a step runner saving progress and exiting. Re-drive, same
//     bound. Parking it would stop every multi-run task in the fleet at its
//     first non-advancing run, which is a far larger blast radius than this
//     defect and not reversible without another release.
//   - needs_input — the agent asked for a human. The task waits for a person
//     and the spawn funnel refuses it outright (waitingForNeedsInput), because
//     the cleared assignee alone did not stop the reconcile floor from
//     restoring the routing value and re-spawning it every grace period; it
//     surfaces in the operator inbox either way.
//   - absent or unrecognised — unknown: an older agent, or a run that died
//     before delivering. Re-drive, because parking is the irreversible direction.
//
// The cap that bounds the re-drive loop engages only for a task with a ref or an
// explicit max_triggers; an uncapped task relies on maxRedrivesWithoutAdvance
// alone.
//
// Why here and not on the succeeded-Job path in the job watcher: the decision has
// to wait out the write-back, because a succeeded Job means the agent published
// its result but the vault learns about it on the controller's own cycle. For up
// to defaultRespawnGracePeriod the task file still reads the phase the Job ran
// for, so parking at completion cannot tell "the agent parked" from "the agent
// advanced and the write has not landed". The grace is exactly the window
// recentlySucceeded suppresses re-drive in — so a park on the job watcher would
// become possible at the same instant the re-drive resumes, on a slower clock (a
// 5-minute informer resync against a 60-second reconcile), and would lose the
// race almost every time. Evaluating both decisions in one place makes them
// mutually exclusive by construction: this pass either suppresses (inside the
// grace), parks, or spawns.
//
// The phase comparison is what keeps a multi-phase agent alive. A Job is spawned
// for one phase and the agent may advance the task inside it and still exit 0 —
// an agent that finishes planning writes phase: execution and expects the next
// phase to be driven. So the test is "the task is still at the phase the Job was
// spawned for", not "the task is still in a drive phase"; the latter would park
// every task that legitimately advanced. recentlySucceeded compares the same two
// values for the same reason.
//
// task is the reconcile's own view of the task — the fresh one. Reading the
// TaskStore entry here instead would compare the spawn-time snapshot, whose phase
// always equals the recorded phase, and park everything.
func (h *taskEventHandler) parkSucceededWithoutPhaseMove(
	ctx context.Context,
	task lib.Task,
) bool {
	// A handler built without a view cannot park: there is no fresh phase to
	// compare against, and parking on the caller's snapshot would rewrite
	// human_review over a task that has since advanced. Every deployed handler has
	// one; this guard keeps the funnel safe for the ones a test builds bare.
	if h.view == nil {
		return false
	}
	// Re-read from the view rather than trusting the caller's task. Two of the
	// three callers of this funnel pass a snapshot taken earlier: the Kafka
	// consumer hands over the decoded event, and the deferred-respawn loop hands
	// over the entry stored when the task was deferred. Either can be minutes
	// stale on a replayed or backlogged event, and parking on a stale phase would
	// rewrite human_review over a task that has since advanced.
	current, ok := h.view.Get(task.TaskIdentifier)
	if !ok {
		return false
	}
	// A park answers "a Job ran here and did not move the phase". The success
	// record that drives it is shared, so it can exist for a task this cluster
	// never ran — another cluster's success, or one whose Job this cluster never
	// recorded. Parking on the record alone writes human_review onto a task with
	// no run behind it, and the assignee clear the human_review chokepoint
	// applies then makes it unspawnable. The evidence may come from either
	// source: the fresh view, or the in-memory task store for a spawn this
	// executor started whose spawn-notification write the vault lost during an
	// outage. A task with neither on-disk nor in-memory evidence still never
	// parks. Measured on bborbe/github-releaser-agent#44 @ 28a4415b:
	// no current_job, no job_started_at, `## Parked / Reason: parked_succeeded`.
	if !h.priorRunRecorded(current) {
		return false
	}
	now := h.currentDateTime.Now().Time()
	// A park published for this task inside the grace holds the spawn even when
	// the phase-scoped lookup below cannot see the success it acted on. See
	// holdParkGrace: this is the terminal-view divergence the SILVER incident
	// measured, where the completion-keyed marker was never reached.
	if h.holdParkGrace(ctx, task, current, now) {
		return true
	}
	// The success comes from the shared record, not the pod's own memory: the pod
	// that ran the Job may be gone, and a restart must not turn a record that was
	// due to be parked back into an eligible one. lastSuccess is phase-scoped, so
	// it answers exactly the question this park asks — did this task succeed at the
	// phase it is still at — and writes a shared hit back into memory, so the next
	// pass on this pod is free.
	succeeded, ok := h.lastSuccess(ctx, current, taskPhase(current))
	if !ok {
		return false
	}
	// A succeeded Job is not by itself evidence of a deliberate park. An agent
	// that reports failure still exits 0 — publishing a failed result returns nil —
	// so a transient failure leaves a succeeded Job at an unchanged phase, and
	// nothing in the Job distinguishes it from an agent that parked on purpose.
	// The park therefore reads the result status the agent's delivery stamps
	// (last_result_status, written by bborbe/agent delivery.content-generator) and
	// parks only a done result.
	//
	// failed, needs_input, in_progress, an unrecognised value and an ABSENT field
	// all re-drive instead. Absent is the one most likely to be got wrong: an older
	// agent, a record written before the field existed, or any path that omits it
	// must not be read as "done". Parking is the irreversible direction — it writes
	// human_review, which is outside the trigger phases, so nothing re-drives the
	// task and only a human can undo it. Observed 2026-11-09 on bborbe/trading#480:
	// the reviewer agent hit `GH rate limit nearly exhausted (0/12500 remaining)`,
	// reported failed, exited 0, and was parked here — where it stayed for good.
	//
	// Re-driving is bounded by maxRedrivesWithoutAdvance below. That check sits
	// after the success-record gate, so it cannot fire for a task with no run to
	// park; it still runs above the grace and park-published gates, so a pass that
	// ends in one of those can log park_redrive_cap without parking. That is
	// deliberate — the log records the decision, not the outcome.
	// parkedAtCap separates the two parks this function can make, and the
	// distinction is load-bearing: only a done result is finished work and may
	// close the record. A non-done result that has spent its re-drive budget is
	// an escalation to a human and must stay open — closing it would report
	// failed work as completed.
	parkedAtCap := false
	if resultStatus, _ := current.Frontmatter.String("last_result_status"); resultStatus != string(
		lib.AgentStatusDone,
	) {
		if !redriveBudgetSpent(current) {
			return false
		}
		glog.V(2).Infof(
			"event=park_redrive_cap task=%s phase=%s last_result_status=%q trigger_count=%d",
			task.TaskIdentifier,
			taskPhase(current),
			resultStatus,
			current.Frontmatter.TriggerCount(),
		)
		metrics.TaskEventsTotal.WithLabelValues("park_redrive_cap").Inc()
		parkedAtCap = true
	}
	elapsed := now.Sub(succeeded.CompletedAt)
	if elapsed < 0 {
		// CompletedAt is stamped by the API server, "now" by this pod; a small
		// skew must not read as a Job that finished in the future.
		elapsed = 0
	}
	if elapsed < defaultRespawnGracePeriod {
		// Inside the write-back window: recentlySucceeded already suppressed
		// this pass, and the phase may still be about to move.
		return false
	}
	return h.publishPark(ctx, task, current, succeeded, elapsed, now, parkedAtCap)
}

// priorRunRecorded reports whether some Job ran this task. The fresh view is
// the first source: the spawn notification writes current_job and
// job_started_at to the vault. The local spawn record is the second: it
// outlives the task entry the job watcher evicts on success, and it is the
// evidence the 900 s park needs when the vault lost the spawn marker — the
// eviction happens seconds after completion, while the park only runs past the
// write-back grace. Without it the park is skipped, the task is re-spawned,
// and the re-run repeats (bounded only by the trigger cap, if any) — measured
// 2026-12-28 on task a5fd457d-aafe-59f1-9d5b-e3217fcf91a5.
func (h *taskEventHandler) priorRunRecorded(current lib.Task) bool {
	if taskShowsPriorRun(current) {
		return true
	}
	if h.taskStore == nil {
		return false
	}
	return h.taskStore.WasSpawnedHere(current.TaskIdentifier)
}

// publishPark publishes the park for a succeeded task still at its succeeded
// phase and reports whether the spawn must be held.
//
// A park already published for this success is not published again while its
// write-back window is open: inside it the controller has not applied the park
// yet, so suppress. Past the window the task still reading this phase has two
// meanings: the park landed and an operator re-armed the task — the documented
// way out of the terminal park — or the park write-back never landed. The body
// cannot tell them apart: the controller writes the "## Parked" body section
// before the frontmatter patch, and a refused patch leaves the section behind on
// a task that is still at the succeeded phase (measured 2026-12-20 on
// vault-api-openclaw: the vault API's complete gate refused the park's
// `status: completed` for a task with no `# Results`, so the body landed and the
// task stayed at execution). The landed signal is therefore the task having been
// OBSERVED at a terminal phase after the park went out — recorded by the
// reconcile pass (noteParkLanded). Absent that observation the park never
// landed: re-publish it and hold the spawn; treating it as a re-arm is what let
// a succeeded task re-run every grace period.
func (h *taskEventHandler) publishPark(
	ctx context.Context,
	task lib.Task,
	current lib.Task,
	succeeded pkg.SucceededJob,
	elapsed time.Duration,
	now time.Time,
	parkedAtCap bool,
) bool {
	publishedAt, hasPublished := h.parkPublishedAt(
		ctx, task.TaskIdentifier, succeeded.CompletedAt,
	)
	if hasPublished && now.Sub(publishedAt) < defaultRespawnGracePeriod {
		glog.V(2).Infof(
			"event=park_awaiting_write_back task=%s elapsed=%.0fs",
			task.TaskIdentifier,
			now.Sub(publishedAt).Seconds(),
		)
		return true
	}
	republished := false
	if hasPublished {
		if h.parkLandedAt(ctx, task.TaskIdentifier, succeeded.CompletedAt) {
			// The park landed and the task was re-armed by an operator: let it spawn.
			return false
		}
		republished = true
	}
	// A park whose `status: completed` write the complete gate refuses can never
	// land. Publishing it again would loop forever, and releasing the spawn would
	// re-run a task whose Job already succeeded — an unbounded agent re-run loop
	// for uncapped tasks. Escalate instead: the terminal complete-gate park
	// writes status: hold, which the complete gate accepts and which leaves the
	// trigger population. The redrive-cap park already writes status: hold, so
	// only the succeeded park is checked.
	if !parkedAtCap && completeGateRefuses(current.Content) {
		return h.parkCompleteGateRefused(ctx, task, current, succeeded, elapsed, now)
	}
	var publishErr error
	if parkedAtCap {
		publishErr = h.resultPublisher.PublishParkRedriveCap(ctx, current)
	} else {
		publishErr = h.resultPublisher.PublishParkSucceeded(ctx, current)
	}
	if publishErr != nil {
		// Suppress this pass rather than fall through to the spawn: spawning is
		// the loop the park exists to end, so a park that could not be written
		// must not re-run the work. The next pass re-evaluates and retries.
		glog.Errorf(
			"publish park for task %s (phase %s): %v",
			task.TaskIdentifier,
			succeeded.Phase,
			publishErr,
		)
		return true
	}
	if republished {
		glog.Infof(
			"event=park_republished task=%s phase=%s elapsed=%.0fs",
			task.TaskIdentifier,
			succeeded.Phase,
			elapsed.Seconds(),
		)
		metrics.TaskEventsTotal.WithLabelValues("park_republished").Inc()
	} else {
		glog.Infof(
			"event=parked_succeeded task=%s phase=%s elapsed=%.0fs",
			task.TaskIdentifier,
			succeeded.Phase,
			elapsed.Seconds(),
		)
		metrics.TaskEventsTotal.WithLabelValues("parked_succeeded").Inc()
	}
	// Record the publish, keyed by the success it acted on and carrying when it
	// went out. The time is load-bearing: until the controller applies the write
	// the task still reads this phase, and only the window distinguishes that lag
	// from an operator re-arming the task to the same phase.
	h.markParkPublished(ctx, task.TaskIdentifier, succeeded.Phase, succeeded.CompletedAt, now)
	return true
}

// parkCompleteGateRefused handles a succeeded-Job park vault-api's complete
// gate refuses. The park's `status: completed` write can never land while the
// gate is open, so the executor neither republishes it forever nor releases the
// spawn every pass (an unbounded agent re-run loop for uncapped tasks).
//
// The first refusal for a success releases the spawn once, so the agent can
// re-drive and finish the record itself (closing the criteria or writing the
// evidence section lets the park land). The release is recorded in the shared
// park store keyed by the success completion, so it survives a restart and a
// peer cluster. The same success stays released while the spawn is deferred
// (for example by the agent's run window). A later success — a re-drive that
// again succeeded without moving the phase while the gate still refuses — parks
// the task terminally at phase human_review.
func (h *taskEventHandler) parkCompleteGateRefused(
	ctx context.Context,
	task lib.Task,
	current lib.Task,
	succeeded pkg.SucceededJob,
	elapsed time.Duration,
	now time.Time,
) bool {
	releasedAt, released, known := h.parkReleasedCompletion(ctx, task.TaskIdentifier)
	switch {
	case !known:
		// The release marker could not be read and the per-pod floor has no
		// entry: hold this pass without publishing anything and retry on the
		// next one. A timeout must neither release again (an unbounded re-run)
		// nor park the task at human_review before its one re-drive.
		glog.V(1).Infof(
			"event=park_release_marker_unknown task=%s phase=%s",
			task.TaskIdentifier,
			succeeded.Phase,
		)
		return true
	case !released:
		h.recordParkRefused(task, succeeded, elapsed)
		h.markParkReleased(ctx, task.TaskIdentifier, succeeded.Phase, succeeded.CompletedAt)
		glog.Infof(
			"event=park_released_complete_gate task=%s phase=%s elapsed=%.0fs reason=complete_gate_failed",
			task.TaskIdentifier,
			succeeded.Phase,
			elapsed.Seconds(),
		)
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate").Inc()
		return false
	case releasedAt.Unix() == succeeded.CompletedAt.Unix():
		// The same success was already released: this pass is a deferred or
		// repeated retry of that one release, so the spawn stays released.
		// Compared in whole seconds because the shared marker stores the
		// completion as unix seconds, so a sub-second CompletedAt would fail an
		// exact match after a restart and park the task early.
		return false
	default:
		return h.parkCompleteGateTerminal(ctx, task, current, succeeded, elapsed, now)
	}
}

// parkCompleteGateTerminal publishes the terminal complete-gate park (phase
// human_review, `## Parked` reason parked_complete_gate) after the one release
// did not let the park land. It holds the pass and restarts the write-back
// window so a lagging view cannot publish the park twice.
func (h *taskEventHandler) parkCompleteGateTerminal(
	ctx context.Context,
	task lib.Task,
	current lib.Task,
	succeeded pkg.SucceededJob,
	elapsed time.Duration,
	now time.Time,
) bool {
	if publishErr := h.resultPublisher.PublishParkCompleteGate(ctx, current); publishErr != nil {
		// Suppress this pass rather than fall through to the spawn: spawning is
		// the loop the park exists to end, so an escalation that could not be
		// written must not re-run the work. The next pass retries.
		glog.Errorf(
			"publish complete-gate park for task %s (phase %s): %v",
			task.TaskIdentifier,
			succeeded.Phase,
			publishErr,
		)
		return true
	}
	h.recordParkRefused(task, succeeded, elapsed)
	h.markParkPublished(ctx, task.TaskIdentifier, succeeded.Phase, succeeded.CompletedAt, now)
	glog.Infof(
		"event=parked_complete_gate task=%s phase=%s elapsed=%.0fs reason=complete_gate_failed",
		task.TaskIdentifier,
		succeeded.Phase,
		elapsed.Seconds(),
	)
	metrics.TaskEventsTotal.WithLabelValues("parked_complete_gate").Inc()
	return true
}

// recordParkRefused records that vault-api's complete gate refuses the park's
// `status: completed` write for this success, once per success, and counts it.
// The refusal is terminal for the park: the write cannot land while the gate is
// open, so the task is escalated instead of republished.
func (h *taskEventHandler) recordParkRefused(
	task lib.Task,
	succeeded pkg.SucceededJob,
	elapsed time.Duration,
) {
	if h.taskStore.ParkRefused(task.TaskIdentifier, succeeded.CompletedAt) {
		return
	}
	h.taskStore.MarkParkRefused(task.TaskIdentifier, succeeded.CompletedAt)
	glog.Infof(
		"event=park_refused_complete_gate task=%s phase=%s elapsed=%.0fs reason=complete_gate_failed",
		task.TaskIdentifier,
		succeeded.Phase,
		elapsed.Seconds(),
	)
	metrics.TaskEventsTotal.WithLabelValues("park_refused_complete_gate").Inc()
}

// ownedTasksNotingParkLanded filters the pass snapshot to this executor's vault
// and records the park-landed observation before the candidates are gathered.
func (h *taskEventHandler) ownedTasksNotingParkLanded(
	ctx context.Context,
	snapshot []lib.Task,
) []lib.Task {
	owned := ownedTasks(snapshot, h.vaultMatcher)
	h.noteParkLanded(ctx, owned)
	return owned
}

// noteParkLanded records, for every owned task the reconcile pass sees at a
// terminal phase, that the park published for its last success landed.
//
// It is the observation that separates a landed park an operator re-armed from a
// park whose write-back never landed (see publishPark). The park marker is read
// from memory first and from the shared store's per-pass snapshot otherwise, so
// a restarted pod still records the landed signal for a task parked by an
// earlier pod. Recorded in memory and in the shared store, so a re-arm after a
// pod restart is not silently re-parked.
func (h *taskEventHandler) noteParkLanded(ctx context.Context, tasks []lib.Task) {
	deadline := time.Now().Add(landedNoteBudget)
	var shared map[string]map[int64]claim.ParkMarker
	sharedLoaded := false
	loadShared := func() map[string]map[int64]claim.ParkMarker {
		if !sharedLoaded {
			sharedLoaded = true
			shared = h.sharedParkMarkers(ctx)
		}
		return shared
	}
	for _, task := range tasks {
		if ctx.Err() != nil || time.Now().After(deadline) {
			return
		}
		phase := task.Frontmatter.Phase()
		if phase == nil || !IsTerminal(*phase) {
			continue
		}
		if completedAt, ok := h.taskStore.LatestParkCompletedAt(task.TaskIdentifier); ok {
			if !h.taskStore.ParkLanded(task.TaskIdentifier, completedAt) {
				h.markParkLanded(ctx, task.TaskIdentifier, string(*phase), completedAt)
			}
			continue
		}
		h.noteSharedParksLanded(
			ctx,
			task.TaskIdentifier,
			string(*phase),
			loadShared()[string(task.TaskIdentifier)],
			deadline,
		)
	}
}

// noteSharedParksLanded records every shared park marker of one task as landed,
// skipping those this pod already recorded. One task's markers can spend the
// whole budget, so it stops at the deadline; the next pass picks up the rest.
func (h *taskEventHandler) noteSharedParksLanded(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	phase string,
	markers map[int64]claim.ParkMarker,
	deadline time.Time,
) {
	for unix := range markers {
		if ctx.Err() != nil || time.Now().After(deadline) {
			return
		}
		completedAt := time.Unix(unix, 0).UTC()
		if h.taskStore.ParkLanded(taskID, completedAt) {
			continue
		}
		h.markParkLanded(ctx, taskID, phase, completedAt)
	}
}

// sharedParkMarkers returns every live park marker from the shared store, one
// list per call. Nil when no store is configured or the read fails; the memory
// path still runs.
func (h *taskEventHandler) sharedParkMarkers(
	ctx context.Context,
) map[string]map[int64]claim.ParkMarker {
	store := h.parkStore()
	if store == nil {
		return nil
	}
	readCtx, cancel := context.WithTimeout(ctx, landedNoteBudget)
	defer cancel()
	snapshot, err := store.Snapshot(readCtx)
	if err != nil {
		glog.Warningf("event=park_marker_snapshot_failed error=%v", err)
		return nil
	}
	return snapshot
}

// holdParkGrace reports whether a park published for this task inside the
// success grace must suppress the spawn even though the phase-scoped success
// lookup cannot see the success the re-armed task is actually at.
//
// The park writes the terminal pair (status completed / phase done). The view is
// a projection fed from the controller, so it can catch that terminal phase
// before the vault index has replayed an operator's re-arm. In that window the
// task passed to the funnel carries the vault's NON-terminal phase (the terminal
// gate rewrote it — see applyTerminalStatusGate), while the view reads the
// terminal phase the park wrote. The success the re-arm is about was recorded at
// the non-terminal phase, so lastSuccess at the view's phase misses, the
// completion-keyed marker in the caller is never consulted, and the spawn slips
// through inside the grace.
//
// Measured 2026-11-24 on nuke dev (Prototype SILVER Donchian Breakout Daily,
// c35d9c7d-e32c-4d37-9ef7-a664e44eff4b): park published 20:12:24Z, the view
// caught done by 20:12:38Z, and the reconcile admitted the task at 20:12:39Z —
// 15 s into a 900 s grace — which spawned a Job whose success recorded a NEWER
// completion the park's marker did not cover.
//
// The hold is keyed on the park's publish time, not a completion: the grace is
// about how long ago the park went out, which is exactly the fact the one-behind
// completion key loses. It is scoped to the terminal-view divergence so the
// ordinary path (view and caller agree) pays no extra store read, and it only
// ever suppresses — the spawn resumes once the grace has elapsed.
func (h *taskEventHandler) holdParkGrace(
	ctx context.Context,
	task lib.Task,
	current lib.Task,
	now time.Time,
) bool {
	viewPhase := domain.TaskPhase(taskPhase(current))
	if !IsTerminal(viewPhase) {
		return false
	}
	if IsTerminal(domain.TaskPhase(taskPhase(task))) {
		return false
	}
	publishedAt, ok := h.latestParkPublishedAt(ctx, task.TaskIdentifier)
	if !ok {
		return false
	}
	since := now.Sub(publishedAt)
	if since < 0 {
		since = 0
	}
	if since >= defaultRespawnGracePeriod {
		return false
	}
	glog.V(2).Infof(
		"event=park_grace_hold task=%s view_phase=%s task_phase=%s since_park=%.0fs",
		task.TaskIdentifier,
		viewPhase,
		taskPhase(task),
		since.Seconds(),
	)
	metrics.TaskEventsTotal.WithLabelValues("park_grace_hold").Inc()
	return true
}

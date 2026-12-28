// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// parkFixture builds a handler whose view holds the task, a recording publisher,
// and the handler's own idea of "now" so every spec sets CompletedAt relative to
// it rather than to a fixed wall-clock instant.
func parkFixture(
	t *testing.T,
	phase string,
) (*taskEventHandler, *parkRecordingPublisher, lib.Task, time.Time) {
	t.Helper()
	publisher := &parkRecordingPublisher{}
	h, _ := newDecisionHandler(t, 0, nil, publisher)
	now := h.currentDateTime.Now().Time()
	task := lib.Task{
		TaskIdentifier: "task-park",
		Frontmatter: lib.TaskFrontmatter{
			"phase":    phase,
			"status":   "in_progress",
			"assignee": "claude",
			// A park answers "a Job ran here and did not move the phase", so the
			// fixture carries the Job evidence every park spec is about.
			"current_job": "agent-task-park",
			// The park also requires a done result: a Job that exits 0 while
			// reporting failure is not a deliberate park. The default fixture is a
			// successful run; the status matrix is exercised separately.
			"last_result_status": string(lib.AgentStatusDone),
		},
	}
	// The park reads the phase from the view, never from the caller's snapshot.
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	return h, publisher, task, now
}

// longAgo is safely past the write-back grace.
var longAgo = 2 * defaultRespawnGracePeriod

// TestParkSucceededWithoutPhaseMoveDoesNotParkATaskThatNeverRan pins the rule
// that a park answers "a Job ran here and did not move the phase".
//
// A success record alone is not that answer: the record is shared, so a success
// written for this task by a cluster that could not spawn it — or one left by a
// run whose Job this cluster never recorded — leaves a task with no
// current_job and no job_started_at. Parking it writes human_review onto a task
// that never ran, and the assignee clear that follows makes it unspawnable.
// Measured on bborbe/github-releaser-agent#44 @ 28a4415b: created 23:46:28Z,
// parked 00:07:58Z with `## Parked / Reason: parked_succeeded`, no current_job
// and no job_started_at.
func TestParkSucceededWithoutPhaseMoveDoesNotParkATaskThatNeverRan(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	delete(task.Frontmatter, "current_job")
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false for a task that never ran here")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0 for a task that never ran", got)
	}
}

// TestParkSucceededWithoutPhaseMoveParksWhenTheVaultLostTheSpawnMarker pins the
// regression: the spawn notification's vault write can be lost during an outage,
// leaving the fresh view with neither current_job nor job_started_at while the
// local spawn record still says this executor spawned the task. Without the
// local evidence the park was skipped and the task re-spawned on every pass.
func TestParkSucceededWithoutPhaseMoveParksWhenTheVaultLostTheSpawnMarker(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	delete(task.Frontmatter, "current_job")
	delete(task.Frontmatter, "job_started_at")
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore.MarkSpawned(task.TaskIdentifier, now.Add(-longAgo))
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = false; want true with local spawn evidence")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1", got)
	}
}

// The spawn record outlives the task entry the job watcher evicts on success:
// handleSucceeded deletes the store entry seconds after completion, while the
// park only runs past the 900 s write-back grace. With the view carrying no
// marker and the task entry gone, the local spawn record must still park.
func TestParkSucceededWithoutPhaseMoveParksAfterSuccessEviction(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	delete(task.Frontmatter, "current_job")
	delete(task.Frontmatter, "job_started_at")
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore.MarkSpawned(task.TaskIdentifier, now.Add(-longAgo))
	// Simulate the job watcher's success eviction of the task entry.
	h.taskStore.Delete(task.TaskIdentifier)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = false; want true after the success eviction")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1", got)
	}
}

// storeSpawnedJob must record the local spawn record so the park guard sees a
// run this executor started even after the task entry is evicted.
func TestStoreSpawnedJobRecordsTheLocalSpawnRecord(t *testing.T) {
	h, _, task, _ := parkFixture(t, "execution")
	h.storeSpawnedJob(task, "job-1")

	if !h.taskStore.WasSpawnedHere(task.TaskIdentifier) {
		t.Fatal("WasSpawnedHere = false; want true after storeSpawnedJob")
	}
}

// With neither on-disk nor in-memory evidence the task still never parks.
func TestParkSucceededWithoutPhaseMoveDoesNotParkWithoutAnyRunEvidence(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	delete(task.Frontmatter, "current_job")
	delete(task.Frontmatter, "job_started_at")
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false with no run evidence")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// A handler built bare without a task store must return false rather than panic.
func TestParkSucceededWithoutPhaseMoveDoesNotPanicWithoutATaskStore(t *testing.T) {
	h, publisher, task, _ := parkFixture(t, "execution")
	delete(task.Frontmatter, "current_job")
	delete(task.Frontmatter, "job_started_at")
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore = nil

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false without a task store")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// parkCase is one row of the park's result-status matrix.
type parkCase struct {
	name         string
	status       string
	present      bool
	triggerCount int
	staleScope   bool
	want         bool
	// wantCap marks a row that parks through the re-drive cap rather than on a
	// done result. The two write different outcomes — the cap park stays open at
	// human_review, the done park closes the record — so a row that asserts only
	// "a park happened" cannot tell them apart.
	wantCap bool
}

// seeded builds a handler whose view holds the task this row describes, with the
// run evidence the park requires already recorded.
func (tc parkCase) seeded(t *testing.T) (*taskEventHandler, *parkRecordingPublisher, lib.Task) {
	t.Helper()
	h, publisher, task, now := parkFixture(t, "execution")
	seedLastResultStatus(task, tc.status, tc.present)
	seedTriggerBudget(task, tc.triggerCount, tc.staleScope)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))
	return h, publisher, task
}

func seedLastResultStatus(task lib.Task, status string, present bool) {
	if present {
		task.Frontmatter["last_result_status"] = status
		return
	}
	delete(task.Frontmatter, "last_result_status")
}

// seedTriggerBudget gives the task a spent or unspent spawn budget at the scope
// it is sitting at. The fixture's phase is "execution" and it carries no ref, so
// the computed scope is "execution:"; a stale row carries the scope the task had
// before it advanced, which the cap must not honour.
func seedTriggerBudget(task lib.Task, count int, stale bool) {
	task.Frontmatter["trigger_count"] = count
	if count == 0 {
		return
	}
	task.Frontmatter["trigger_scope"] = "execution:"
	if stale {
		task.Frontmatter["trigger_scope"] = "planning:"
	}
}

// TestParkSucceededWithoutPhaseMoveParksOnlyOnADoneResult pins the rule that a
// succeeded Job is not by itself a deliberate park.
//
// An agent that reports failure still exits 0 — publishing a failed result
// returns nil — so a transient failure leaves a succeeded Job at an unchanged
// phase and nothing in the Job separates it from an agent that parked on
// purpose. The park therefore reads last_result_status, which the agent's
// delivery stamps, and only a done result may park.
//
// The absent row is the one that matters most. Parking is the irreversible
// direction: human_review is outside the trigger phases, so nothing re-drives
// the task and only a human can undo it. An older agent, a record written before
// the field existed, or any write path that omits it must therefore fail toward
// RE-DRIVING, never toward parking — reading an absent field as "done" would
// rebuild the original false premise in a new place.
//
// Observed 2026-11-09 on bborbe/trading#480: the reviewer agent hit
// `GH rate limit nearly exhausted (0/12500 remaining)`, reported failed, exited
// 0, and was parked here — where nothing dispatched it again.
func TestParkSucceededWithoutPhaseMoveParksOnlyOnADoneResult(t *testing.T) {
	cases := []parkCase{
		{name: "done result parks", status: string(lib.AgentStatusDone), present: true, want: true},
		{
			name:    "failed result does not park",
			status:  string(lib.AgentStatusFailed),
			present: true,
			want:    false,
		},
		{
			name:    "needs_input result does not park",
			status:  string(lib.AgentStatusNeedsInput),
			present: true,
			want:    false,
		},
		{
			name:    "in_progress result does not park",
			status:  string(lib.AgentStatusInProgress),
			present: true,
			want:    false,
		},
		{name: "absent status does not park", present: false, want: false},
		{
			name:    "unrecognised status does not park",
			status:  "something-else",
			present: true,
			want:    false,
		},
		// The re-drive cap: a task that cannot get past the phase is escalated
		// once its spawn budget at this scope is spent, so the non-done statuses
		// above cannot loop forever on an uncapped task.
		{
			name:         "failed result parks once the re-drive budget is spent",
			status:       string(lib.AgentStatusFailed),
			present:      true,
			triggerCount: maxRedrivesWithoutAdvance,
			want:         true,
			wantCap:      true,
		},
		{
			name:         "absent status parks once the re-drive budget is spent",
			present:      false,
			triggerCount: maxRedrivesWithoutAdvance,
			want:         true,
			wantCap:      true,
		},
		{
			name:         "failed result still re-drives one spawn below the cap",
			status:       string(lib.AgentStatusFailed),
			present:      true,
			triggerCount: maxRedrivesWithoutAdvance - 1,
			want:         false,
		},
		// The count only applies to the scope the task is still at: a task that
		// has just advanced carries the previous scope's count until its next
		// spawn rewrites it, and capping there would strand it.
		{
			name:         "failed result re-drives when the count belongs to a stale scope",
			status:       string(lib.AgentStatusFailed),
			present:      true,
			triggerCount: maxRedrivesWithoutAdvance,
			staleScope:   true,
			want:         false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, publisher, task := tc.seeded(t)
			got := h.parkSucceededWithoutPhaseMove(context.Background(), task)
			if got != tc.want {
				t.Fatalf("parkSucceededWithoutPhaseMove = %t; want %t", got, tc.want)
			}
			assertParkCalls(t, publisher, tc.want, tc.wantCap)
		})
	}
}

// assertParkCalls pins which of the two parks fired. A row that asserts only
// that some park happened cannot tell the terminal done park from the open
// cap-exhausted one, and getting that backwards reports failed work as finished.
func assertParkCalls(
	t *testing.T,
	publisher *parkRecordingPublisher,
	want bool,
	wantCap bool,
) {
	t.Helper()
	wantSucceeded, wantCaps := 0, 0
	if want {
		if wantCap {
			wantCaps = 1
		} else {
			wantSucceeded = 1
		}
	}
	if got := len(publisher.parkedSucceeded); got != wantSucceeded {
		t.Fatalf("succeeded-park count = %d; want %d", got, wantSucceeded)
	}
	if got := len(publisher.parkedRedriveCap); got != wantCaps {
		t.Fatalf("cap-park count = %d; want %d", got, wantCaps)
	}
}

func TestParkSucceededWithoutPhaseMoveParksWhenThePhaseDidNotMove(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = false; want true")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1", got)
	}
	if published := publisher.parkedSucceeded[0]; published.TaskIdentifier != task.TaskIdentifier {
		t.Fatalf("published task = %q; want %q", published.TaskIdentifier, task.TaskIdentifier)
	}
}

// The regression this guard exists to avoid: a Job is spawned for one phase and
// the agent may advance the task inside it and still exit 0. Parking there would
// stall every multi-phase agent at its first phase.
func TestParkSucceededWithoutPhaseMoveDoesNotParkATaskTheAgentAdvanced(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "planning", now.Add(-longAgo))

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false for an advanced phase")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// The caller's task is not trustworthy: the Kafka consumer passes the decoded
// event and the deferred loop passes a snapshot taken when the task was
// deferred, so a replayed or backlogged pass can carry a phase the task has long
// left. The park must read the view instead.
func TestParkSucceededWithoutPhaseMoveIgnoresAStaleCallerSnapshot(t *testing.T) {
	h, publisher, _, now := parkFixture(t, "execution")
	stale := lib.Task{
		TaskIdentifier: "task-park",
		Frontmatter:    lib.TaskFrontmatter{"phase": "planning"},
	}
	h.taskStore.MarkSucceeded(stale.TaskIdentifier, "planning", now.Add(-longAgo))

	if h.parkSucceededWithoutPhaseMove(context.Background(), stale) {
		t.Fatal("parked on a stale caller snapshot; the view says the task advanced")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

func TestParkSucceededWithoutPhaseMoveDoesNotParkInsideTheGrace(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	// Half the grace ago: the vault write-back may still be in flight.
	h.taskStore.MarkSucceeded(
		task.TaskIdentifier,
		"execution",
		now.Add(-defaultRespawnGracePeriod/2),
	)

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false inside the grace")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// The exact `>=` edge is not pinnable here: the fixture's clock is the real one,
// so the second read of Now() inside the guard is strictly later than the first.
// The inside-grace spec above and this one bracket the transition.
func TestParkSucceededWithoutPhaseMoveParksOncePastTheGrace(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-defaultRespawnGracePeriod))

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = false; want true past the grace")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1", got)
	}
}

func TestParkSucceededWithoutPhaseMoveDoesNotParkWithoutASuccessRecord(t *testing.T) {
	h, publisher, task, _ := parkFixture(t, "execution")

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false with no success record")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

func TestParkSucceededWithoutPhaseMoveDoesNotParkWithoutAViewEntry(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	h.view = &fakeTaskView{}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parked with no view entry; an unreadable phase proves nothing")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

func TestParkSucceededWithoutPhaseMoveSuppressesThePassWhenThePublishFails(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))
	publisher.failParkSucceeded = true

	// True = this pass must not spawn. Spawning is the loop the park exists to
	// end, so a park that could not be written must not re-run the work.
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal(
			"parkSucceededWithoutPhaseMove = false; want true (suppress) when the publish fails",
		)
	}
	if _, ok := h.taskStore.ParkPublishedAt(task.TaskIdentifier, now.Add(-longAgo)); ok {
		t.Fatal("a failed publish must not be recorded as a park")
	}
}

// The park is published, not applied: until the controller writes it the view
// still reads the succeeded phase. Falling through to a spawn in that window
// would re-run the very work the park exists to stop.
func TestParkSucceededWithoutPhaseMoveSuppressesUntilTheParkIsObservable(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", completedAt)

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("first pass did not park")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1", got)
	}

	// The view has not caught up yet; a second pass must suppress, not spawn.
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("a pass inside the park's write-back window did not suppress")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1 (no second publish)", got)
	}
}

// Past the write-back window the task still reading this phase means an operator
// re-armed it — the documented way out of human_review — so it must spawn. The
// landed signal is the reconcile having observed the task terminal after the
// park went out, recorded in the task store.
func TestParkSucceededWithoutPhaseMoveLetsAReArmSpawnOnceTheWindowHasPassed(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", completedAt)
	// A park published long ago, whose write-back window is over, and observed landed.
	h.taskStore.MarkParkPublished(task.TaskIdentifier, completedAt, now.Add(-longAgo))
	h.taskStore.MarkParkLanded(task.TaskIdentifier, completedAt)

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("re-armed task was suppressed; the park's window had passed")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// A park published past its write-back window that was never observed landed
// did not land — even when the task body carries the "## Parked" section. The
// controller writes the body before the frontmatter patch, so a lost patch
// leaves the section behind on a task still at the succeeded phase. That is not
// an operator re-arm: re-publish the park and hold the spawn instead of admitting
// a re-run every grace period.
//
// The body carries a closed complete gate (every Success Criteria box ticked and
// a # Results section), so the park's status: completed write can land once the
// write-back is retried. A body the complete gate refuses is the terminal case
// pinned by TestParkSucceededWithoutPhaseMoveRefusesATerminalParkWhenTheCompleteGateIsOpen.
//
// Measured 2026-12-20 on vault-api-openclaw: the park's `status: completed` was
// refused by the complete gate, the body landed with `## Parked / parked_succeeded`
// while the task stayed in_progress/execution, and v0.72.9 read the body as a
// re-arm and re-spawned the dev github-fleet-scan task (task_rerun at 14:51Z).
func TestParkSucceededWithoutPhaseMoveRepublishesWhenTheParkNeverLanded(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", completedAt)
	h.taskStore.MarkParkPublished(task.TaskIdentifier, completedAt, now.Add(-longAgo))
	// The body carries the parked section the controller's body write left behind.
	task.Content = lib.TaskContent(closedGateBody)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("a park that never landed was treated as a re-arm; the spawn was admitted")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1 (re-published)", got)
	}
	if got := publisher.parkedSucceeded[0].TaskIdentifier; got != task.TaskIdentifier {
		t.Fatalf("republished task = %q; want %q", got, task.TaskIdentifier)
	}
	// The re-publish restarts the write-back window so the next pass suppresses
	// rather than re-publishing again immediately.
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("a pass inside the re-published park's write-back window did not suppress")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1 (no second re-publish inside the window)", got)
	}
}

// closedGateBody is a task body whose complete gate is closed: every Success
// Criteria box is ticked and a # Results evidence section is present, so the
// park's `status: completed` write lands.
const closedGateBody = "Tags: [[Task]]\n\n" +
	"# Success Criteria\n\n- [x] the run leaves a result\n\n" +
	"# Results\n\nok\n"

// openGateBody is a task body whose complete gate is open: an unticked Success
// Criteria box and no # Results / # Pull Requests evidence section, so vault-api
// refuses the park's `status: completed` write with complete_gate_failed.
const openGateBody = "Tags: [[Task]]\n\n" +
	"# Success Criteria\n\n- [ ] the run leaves a result\n\n" +
	"# Tasks\n\n- [ ] run\n"

// TestParkSucceededWithoutPhaseMoveReleasesOnceThenParksCompleteGate pins the
// complete-gate refusal handling: the first refusal for a success releases the
// spawn once so the agent can re-drive and finish the record itself; the same
// success stays released while that spawn is deferred; a later success — a
// re-drive that again succeeded without moving the phase while the gate still
// refuses — parks terminally at phase human_review instead of releasing again.
//
// The reviewer found the first attempt's loop: returning false on every refusal
// released the spawn on every pass, replacing the park-republish loop with an
// unbounded agent re-run loop for uncapped tasks. The one-release marker is
// recorded in the shared park store keyed by the success completion, so it
// survives a restart (pinned by the restart test below).
//
// The refusal is a property of the task body the gate reads, and the publish is
// asynchronous — the executor never sees the refusal — so the executor evaluates
// the same gate before publishing.
func TestParkSucceededWithoutPhaseMoveReleasesOnceThenParksCompleteGate(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	task.Content = lib.TaskContent(openGateBody)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	firstSuccess := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", firstSuccess)

	refusedBefore := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_refused_complete_gate"),
	)
	releasedBefore := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate"),
	)

	// First refusal: release the spawn once, publish neither park.
	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("first refusal = true; want false (spawn released once so the agent can re-drive)")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("succeeded-park count = %d; want 0 — the complete gate refuses the write", got)
	}
	if got := len(publisher.parkedCompleteGate); got != 0 {
		t.Fatalf("complete-gate park count = %d; want 0 on the first refusal", got)
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_refused_complete_gate"),
	); got != refusedBefore+1 {
		t.Fatalf("park_refused_complete_gate = %v; want %v", got, refusedBefore+1)
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate"),
	); got != releasedBefore+1 {
		t.Fatalf("park_released_complete_gate = %v; want %v", got, releasedBefore+1)
	}

	// A second pass for the SAME success (the deferred spawn retrying) stays
	// released and does not escalate or publish anything.
	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("same-success retry = true; want false (the one release stays open)")
	}
	if got := len(publisher.parkedCompleteGate); got != 0 {
		t.Fatalf("complete-gate park count = %d on the same-success retry; want 0", got)
	}

	// The re-drive succeeds again without moving the phase: a new success. The
	// one release is spent, so this refusal parks terminally at human_review.
	nextSuccess := firstSuccess.Add(time.Minute)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", nextSuccess)
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("post-redrive refusal = false; want true (parked terminally, not released)")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("succeeded-park count = %d; want 0", got)
	}
	if got := len(publisher.parkedCompleteGate); got != 1 {
		t.Fatalf("complete-gate park count = %d; want 1 (parked terminally)", got)
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("parked_complete_gate"),
	); got != 1 {
		t.Fatalf("parked_complete_gate = %v; want 1", got)
	}

	// No third run: a further pass for the same success neither republishes nor
	// releases the spawn again (the write-back window suppresses it).
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("third pass = false; want true (spawn stays held after the terminal park)")
	}
	if got := len(publisher.parkedCompleteGate); got != 1 {
		t.Fatalf("complete-gate park count = %d after third pass; want 1", got)
	}
}

// TestParkSucceededWithoutPhaseMoveRepublishesWhenTheCompleteGateIsClosed pins
// the other side of the gate check: a never-landed park whose body the complete
// gate ACCEPTS is still re-published and still holds the spawn, so the refusal
// path cannot swallow a park that could have landed.
func TestParkSucceededWithoutPhaseMoveRepublishesWhenTheCompleteGateIsClosed(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", completedAt)
	h.taskStore.MarkParkPublished(task.TaskIdentifier, completedAt, now.Add(-longAgo))
	task.Content = lib.TaskContent(closedGateBody)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("parkSucceededWithoutPhaseMove = false; want true (re-publish + hold)")
	}
	if got := len(publisher.parkedSucceeded); got != 1 {
		t.Fatalf("park count = %d; want 1 (re-published)", got)
	}
}

// TestParkSucceededWithoutPhaseMoveRefusesAParkWithNoEvidenceSection pins the
// other half of vault-api's complete gate: a task whose Success Criteria are
// all ticked but which carries no # Results / # Pull Requests evidence section
// is refused the same way — the first refusal releases the spawn once, and a
// later success parks terminally at human_review.
func TestParkSucceededWithoutPhaseMoveRefusesAParkWithNoEvidenceSection(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	task.Content = lib.TaskContent(
		"Tags: [[Task]]\n\n# Success Criteria\n\n- [x] the run leaves a result\n\n# Tasks\n\n- [x] run\n",
	)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	firstSuccess := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", firstSuccess)

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("first refusal = true; want false (released once) " +
			"when the evidence section is missing")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("succeeded-park count = %d; want 0 — no evidence section refuses the write", got)
	}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", firstSuccess.Add(time.Minute))
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("post-redrive refusal = false; want true (parked terminally)")
	}
	if got := len(publisher.parkedCompleteGate); got != 1 {
		t.Fatalf("complete-gate park count = %d; want 1", got)
	}
}

// TestParkSucceededWithoutPhaseMoveCompleteGateReleaseSurvivesRestart pins the
// durable side of the one-release limit: the release marker is recorded in the
// shared park store keyed by the success completion, so a fresh pod (empty
// per-pod memory) still sees it and parks a later success terminally instead of
// releasing the spawn a second time.
func TestParkSucceededWithoutPhaseMoveCompleteGateReleaseSurvivesRestart(t *testing.T) {
	store := newFakeParkStore()
	h1, _, task, base := newParkMarkerHandler(t, store)
	task.Content = lib.TaskContent(openGateBody)
	h1.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	firstSuccess := base.Add(-longAgo)
	h1.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", firstSuccess)

	if h1.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("first refusal = true; want false (released once)")
	}

	// Restart: a fresh handler with empty per-pod memory, same shared store.
	h2, publisher2, task2, _ := newParkMarkerHandler(t, store)
	task2.Content = lib.TaskContent(openGateBody)
	h2.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task2.TaskIdentifier: task2}}
	h2.taskStore.MarkSucceeded(
		task2.TaskIdentifier, "execution", firstSuccess.Add(time.Minute),
	)

	if !h2.parkSucceededWithoutPhaseMove(context.Background(), task2) {
		t.Fatal("post-restart refusal = false; want true (the shared release marker is spent)")
	}
	if got := len(publisher2.parkedCompleteGate); got != 1 {
		t.Fatalf("complete-gate park count = %d after restart; want 1", got)
	}
}

// TestParkSucceededWithoutPhaseMoveCompleteGateReadErrorKeepsReleasedSuccess pins
// the read-error fallback: when the shared release-marker read fails but the
// per-pod floor carries the release for the SAME success, that success stays
// released and is not parked early.
func TestParkSucceededWithoutPhaseMoveCompleteGateReadErrorKeepsReleasedSuccess(t *testing.T) {
	store := newFakeParkStore()
	h, publisher, task, base := newParkMarkerHandler(t, store)
	task.Content = lib.TaskContent(openGateBody)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	firstSuccess := base.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", firstSuccess)

	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("first refusal = true; want false (released once)")
	}

	store.readErr = stderrors.New("git-rest timeout")
	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("read-error pass = true; want false (the floor keeps the same success released)")
	}
	if got := len(publisher.parkedCompleteGate); got != 0 {
		t.Fatalf("complete-gate park count = %d on a read error; want 0 (no early park)", got)
	}
}

// TestParkSucceededWithoutPhaseMoveCompleteGateReadErrorWithNoFloorHolds pins
// the other read-error direction: with no per-pod floor entry the release state
// is unknown, so the pass holds without publishing anything — neither a release
// (an unbounded re-run) nor a terminal park (before the one re-drive).
func TestParkSucceededWithoutPhaseMoveCompleteGateReadErrorWithNoFloorHolds(t *testing.T) {
	store := newFakeParkStore()
	store.readErr = stderrors.New("git-rest timeout")
	h, publisher, task, base := newParkMarkerHandler(t, store)
	task.Content = lib.TaskContent(openGateBody)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{task.TaskIdentifier: task}}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", base.Add(-longAgo))

	releasedBefore := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate"),
	)
	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("unknown-state pass = false; want true (held, neither released nor parked)")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("succeeded-park count = %d; want 0", got)
	}
	if got := len(publisher.parkedCompleteGate); got != 0 {
		t.Fatalf("complete-gate park count = %d; want 0", got)
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate"),
	); got != releasedBefore {
		t.Fatalf("park_released_complete_gate = %v; want %v (no release on unknown state)",
			got, releasedBefore)
	}

	// The next good read releases the spawn once.
	store.readErr = nil
	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("good-read pass = true; want false (released once)")
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate"),
	); got != releasedBefore+1 {
		t.Fatalf("park_released_complete_gate = %v; want %v (released once after the good read)",
			got, releasedBefore+1)
	}
	if h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("second good-read pass = true; want false (same success stays released)")
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("park_released_complete_gate"),
	); got != releasedBefore+1 {
		t.Fatalf("park_released_complete_gate = %v; want %v (released once, not twice)",
			got, releasedBefore+1)
	}
}

// noteParkLanded records the landed signal only for a terminal task that has a
// park published, and a new publish clears it.
func TestNoteParkLandedRecordsTerminalTasksWithAParkPublished(t *testing.T) {
	h, _, task, now := parkFixture(t, "done")
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", completedAt)
	h.taskStore.MarkParkPublished(task.TaskIdentifier, completedAt, now.Add(-longAgo))

	h.noteParkLanded(context.Background(), []lib.Task{task})

	if !h.taskStore.ParkLanded(task.TaskIdentifier, completedAt) {
		t.Fatal("ParkLanded = false; want true after observing the task terminal")
	}

	other := lib.Task{
		TaskIdentifier: "task-not-terminal",
		Frontmatter:    lib.TaskFrontmatter{"phase": "execution"},
	}
	h.taskStore.MarkSucceeded(other.TaskIdentifier, "execution", completedAt)
	h.taskStore.MarkParkPublished(other.TaskIdentifier, completedAt, now.Add(-longAgo))
	h.noteParkLanded(context.Background(), []lib.Task{other})
	if h.taskStore.ParkLanded(other.TaskIdentifier, completedAt) {
		t.Fatal("ParkLanded = true for a task still at a working phase")
	}

	h.taskStore.MarkParkPublished(task.TaskIdentifier, completedAt, now)
	if h.taskStore.ParkLanded(task.TaskIdentifier, completedAt) {
		t.Fatal("ParkLanded = true after a new publish; want cleared")
	}
}

// The SILVER regression: the park writes the terminal phase, the view catches it
// before the vault index replays the re-arm, and the non-terminal phase the spawn
// is actually for survives only on the caller's task (rewritten by the terminal
// gate). The phase-scoped success lookup at the view's phase then misses, so the
// completion-keyed marker is never consulted and the spawn slips through inside
// the grace. The hold must key on the park's publish time instead.
//
// Measured 2026-11-24 on nuke dev (c35d9c7d…): park 20:12:24Z, view caught done
// 20:12:38Z, admit 20:12:39Z — 15 s into a 900 s grace.
func TestParkSucceededWithoutPhaseMoveHoldsTheGraceWhenTheViewShowsTheParkedPhase(t *testing.T) {
	h, publisher, _, now := parkFixture(t, "execution")
	const id = lib.TaskIdentifier("task-park")
	// The view is the projection: it has caught the terminal pair the park wrote.
	viewTask := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "done",
			"status":             "completed",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{id: viewTask}}
	// The success the re-arm is actually about was recorded at the non-terminal
	// phase, and the park for it went out 15 s ago.
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(id, "execution", completedAt)
	h.taskStore.MarkParkPublished(id, completedAt, now.Add(-15*time.Second))
	// The caller carries the vault's authoritative, re-armed phase.
	caller := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "execution",
			"status":             "in_progress",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}

	if !h.parkSucceededWithoutPhaseMove(context.Background(), caller) {
		t.Fatal(
			"a park inside its grace did not hold the spawn when the view showed the parked phase",
		)
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0 (the grace holds, no second park)", got)
	}
}

// Past the grace the hold releases: the re-armed task spawns (no park) so the
// operator's re-arm is not stranded. This is the far side of the SILVER spec.
func TestParkSucceededWithoutPhaseMoveReleasesTheGraceWhenTheParkIsOlderThanTheGrace(t *testing.T) {
	h, publisher, _, now := parkFixture(t, "execution")
	const id = lib.TaskIdentifier("task-park")
	viewTask := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "done",
			"status":             "completed",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{id: viewTask}}
	completedAt := now.Add(-longAgo)
	h.taskStore.MarkSucceeded(id, "execution", completedAt)
	// The park went out longer ago than the grace, so it no longer holds.
	h.taskStore.MarkParkPublished(id, completedAt, now.Add(-longAgo))
	caller := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "execution",
			"status":             "in_progress",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}

	if h.parkSucceededWithoutPhaseMove(context.Background(), caller) {
		t.Fatal("the hold did not release past the grace")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// The hold is marker-driven, not phase-driven: with the same terminal-view
// divergence but no park marker, the guard must not fire and the task spawns.
// Paired with the HOLD spec above, this proves the marker is what changes the
// outcome (the HOLD spec fails without the guard; this one is its control).
func TestParkSucceededWithoutPhaseMoveDoesNotHoldWithoutAParkMarker(t *testing.T) {
	h, publisher, _, now := parkFixture(t, "execution")
	const id = lib.TaskIdentifier("task-park")
	viewTask := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "done",
			"status":             "completed",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{id: viewTask}}
	// A success exists but NO park was ever published for it.
	h.taskStore.MarkSucceeded(id, "execution", now.Add(-longAgo))
	caller := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "execution",
			"status":             "in_progress",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}

	if h.parkSucceededWithoutPhaseMove(context.Background(), caller) {
		t.Fatal("held the spawn with no park marker; the hold must be marker-driven")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// The shared marker is the authority across a restart and a peer cluster; the
// hold must read it when the per-pod floor is empty. This exercises the
// shared-store branch of latestParkPublishedAt (the other specs hit memory).
func TestParkSucceededWithoutPhaseMoveHoldsTheGraceFromTheSharedMarker(t *testing.T) {
	h, publisher, _, now := parkFixture(t, "execution")
	const id = lib.TaskIdentifier("task-park")
	// Inject the shared store before the first parkStore() call, and seed it
	// alone: the memory floor carries no marker, so only the shared read can hold.
	store := newFakeParkStore()
	store.seed(string(id), now.Add(-longAgo), now.Add(-15*time.Second))
	h.parkRecordStore = store
	viewTask := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "done",
			"status":             "completed",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{id: viewTask}}
	h.taskStore.MarkSucceeded(id, "execution", now.Add(-longAgo))
	caller := lib.Task{
		TaskIdentifier: id,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "execution",
			"status":             "in_progress",
			"assignee":           "claude",
			"current_job":        "agent-task-park",
			"last_result_status": string(lib.AgentStatusDone),
		},
	}

	if !h.parkSucceededWithoutPhaseMove(context.Background(), caller) {
		t.Fatal("the shared marker did not hold the grace when the memory floor was empty")
	}
	if got := len(publisher.parkedSucceeded); got != 0 {
		t.Fatalf("park count = %d; want 0", got)
	}
}

// A genuinely later success is a different unit of work and may park again.
func TestParkSucceededWithoutPhaseMoveParksAgainForALaterSuccess(t *testing.T) {
	h, publisher, task, now := parkFixture(t, "execution")
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo))

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("first pass did not park")
	}
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-longAgo/2))

	if !h.parkSucceededWithoutPhaseMove(context.Background(), task) {
		t.Fatal("a later success was not parked")
	}
	if got := len(publisher.parkedSucceeded); got != 2 {
		t.Fatalf("park count = %d; want 2", got)
	}
}

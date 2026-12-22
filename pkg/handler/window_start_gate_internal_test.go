// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"context"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// prototypeRunWindow mirrors the trading-strategy-prototype-agent Config CR.
var prototypeRunWindow = &agentv1.RunWindow{
	Timezone:      "Europe/Berlin",
	WeekdayStart:  "20:00",
	WeekdayEnd:    "06:00",
	WeekendAllDay: true,
}

// windowClock returns a clock fixed at Tuesday 2026-12-22 21:30 Europe/Berlin
// (20:30Z), inside the 20:00–06:00 window.
func windowClock() libtime.CurrentDateTime {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		panic(err)
	}
	clock := libtime.NewCurrentDateTime()
	clock.SetNow(libtime.DateTime(time.Date(2026, time.December, 22, 21, 30, 0, 0, berlin)))
	return clock
}

func newWindowGateHandler(
	t *testing.T,
	clock libtime.CurrentDateTime,
	window *agentv1.RunWindow,
) (*taskEventHandler, *stubJobSpawner) {
	t.Helper()
	spawner := &stubJobSpawner{}
	built := NewTaskEventHandler(
		spawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		staticResolver{config: pkg.AgentConfiguration{
			Assignee:  "claude",
			Image:     "img",
			RunWindow: window,
		}},
		stubResultPublisher{},
		pkg.NewTaskStore(),
		clock,
		nil,
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		pkg.ClaimModeOff,
		func() claim.ClaimRefClient { return noopClaimRefClient{} },
	)
	h, ok := built.(*taskEventHandler)
	if !ok {
		t.Fatalf("expected *taskEventHandler, got %T", built)
	}
	return h, spawner
}

func windowGateTask(startedAt string) lib.Task {
	fm := lib.TaskFrontmatter{
		"status":   "in_progress",
		"phase":    "planning",
		"assignee": "claude",
	}
	if startedAt != "" {
		fm["job_started_at"] = startedAt
	}
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier("tid-window-start"),
		Vault:          "v",
		Frontmatter:    fm,
	}
}

// TestStartedInWindowSuppressesSecondStart drives the unexported funnel: a task
// whose job_started_at falls inside the current run window must end in
// spawnOutcomeSuppressed without a SpawnJob call.
func TestStartedInWindowSuppressesSecondStart(t *testing.T) {
	ctx := context.Background()
	h, spawner := newWindowGateHandler(t, windowClock(), prototypeRunWindow)

	task := windowGateTask("2026-12-22T20:10:00Z") // 21:10 CET, same window
	outcome, err := h.spawnIfNeededClaimed(ctx, task, &pkg.AgentConfiguration{
		Assignee:  "claude",
		Image:     "img",
		RunWindow: prototypeRunWindow,
	}, nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if outcome != spawnOutcomeSuppressed {
		t.Fatalf("outcome = %v, want spawnOutcomeSuppressed", outcome)
	}
	if spawner.spawned != 0 {
		t.Fatalf("spawned = %d, want 0", spawner.spawned)
	}
}

func TestStartedBeforeWindowIsAdmitted(t *testing.T) {
	ctx := context.Background()
	h, spawner := newWindowGateHandler(t, windowClock(), prototypeRunWindow)

	// 2026-12-21 20:00Z is the previous night's window, before tonight's 19:00Z
	// window start.
	task := windowGateTask("2026-12-21T20:00:00Z")
	outcome, err := h.spawnIfNeededClaimed(ctx, task, &pkg.AgentConfiguration{
		Assignee:  "claude",
		Image:     "img",
		RunWindow: prototypeRunWindow,
	}, nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if outcome != spawnOutcomeSpawned {
		t.Fatalf("outcome = %v, want spawnOutcomeSpawned", outcome)
	}
	if spawner.spawned != 1 {
		t.Fatalf("spawned = %d, want 1", spawner.spawned)
	}
}

func TestNeverStartedTaskIsAdmitted(t *testing.T) {
	ctx := context.Background()
	h, spawner := newWindowGateHandler(t, windowClock(), prototypeRunWindow)

	outcome, err := h.spawnIfNeededClaimed(ctx, windowGateTask(""), &pkg.AgentConfiguration{
		Assignee:  "claude",
		Image:     "img",
		RunWindow: prototypeRunWindow,
	}, nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if outcome != spawnOutcomeSpawned {
		t.Fatalf("outcome = %v, want spawnOutcomeSpawned", outcome)
	}
	if spawner.spawned != 1 {
		t.Fatalf("spawned = %d, want 1", spawner.spawned)
	}
}

func TestAgentWithoutRunWindowIsAdmitted(t *testing.T) {
	ctx := context.Background()
	h, spawner := newWindowGateHandler(t, windowClock(), nil)

	task := windowGateTask("2026-12-22T20:10:00Z")
	outcome, err := h.spawnIfNeededClaimed(ctx, task, &pkg.AgentConfiguration{
		Assignee: "claude",
		Image:    "img",
	}, nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if outcome != spawnOutcomeSpawned {
		t.Fatalf("outcome = %v, want spawnOutcomeSpawned", outcome)
	}
	if spawner.spawned != 1 {
		t.Fatalf("spawned = %d, want 1", spawner.spawned)
	}
}

// TestStartedExactlyAtWindowStartIsSuppressed pins the boundary: the window
// opened at 19:00Z (20:00 CET), and a job_started_at equal to it is inside the
// window, not before it.
func TestStartedExactlyAtWindowStartIsSuppressed(t *testing.T) {
	ctx := context.Background()
	h, spawner := newWindowGateHandler(t, windowClock(), prototypeRunWindow)

	task := windowGateTask("2026-12-22T19:00:00Z")
	outcome, err := h.spawnIfNeededClaimed(ctx, task, &pkg.AgentConfiguration{
		Assignee:  "claude",
		Image:     "img",
		RunWindow: prototypeRunWindow,
	}, nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if outcome != spawnOutcomeSuppressed {
		t.Fatalf("outcome = %v, want spawnOutcomeSuppressed", outcome)
	}
	if spawner.spawned != 0 {
		t.Fatalf("spawned = %d, want 0", spawner.spawned)
	}
}

// TestUnparseableJobStartedAtIsAdmitted pins the fail-open direction: a value
// the executor cannot read must not strand the task for a whole window.
func TestUnparseableJobStartedAtIsAdmitted(t *testing.T) {
	ctx := context.Background()
	h, spawner := newWindowGateHandler(t, windowClock(), prototypeRunWindow)

	task := windowGateTask("not-a-timestamp")
	outcome, err := h.spawnIfNeededClaimed(ctx, task, &pkg.AgentConfiguration{
		Assignee:  "claude",
		Image:     "img",
		RunWindow: prototypeRunWindow,
	}, nil)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if outcome != spawnOutcomeSpawned {
		t.Fatalf("outcome = %v, want spawnOutcomeSpawned", outcome)
	}
	if spawner.spawned != 1 {
		t.Fatalf("spawned = %d, want 1", spawner.spawned)
	}
}

// TestNilConfigIsAdmitted pins the gate's nil guard: a nil config cannot carry
// a run window, so the gate admits.
func TestNilConfigIsAdmitted(t *testing.T) {
	h, _ := newWindowGateHandler(t, windowClock(), prototypeRunWindow)

	task := windowGateTask("2026-12-22T20:10:00Z")
	if h.suppressForStartedInWindow(task, nil) {
		t.Fatal("suppressForStartedInWindow(nil config) = true, want false")
	}
}

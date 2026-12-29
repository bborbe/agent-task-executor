// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	lib "github.com/bborbe/agent"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	"github.com/prometheus/client_golang/prometheus/testutil"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

type internalReleaseCall struct {
	ctx         context.Context
	taskID      string
	lockID      string
	ctxErr      error
	deadline    time.Time
	hasDeadline bool
}

type internalLockManager struct {
	mu               sync.Mutex
	takeCalls        []lock.Lock
	releaseByIDCalls []internalReleaseCall
	takeHook         func(ctx context.Context, taskID string, l lock.Lock) (*lock.HeldLock, error)
}

func (m *internalLockManager) Take(
	ctx context.Context,
	taskID string,
	l lock.Lock,
) (*lock.HeldLock, error) {
	m.mu.Lock()
	m.takeCalls = append(m.takeCalls, l)
	hook := m.takeHook
	m.mu.Unlock()
	if hook != nil {
		return hook(ctx, taskID, l)
	}
	return &lock.HeldLock{
		TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil, JobName: l.Job,
		TakeStatus: "in_progress", TakePhase: "execution",
	}, nil
}

func (m *internalLockManager) Check(context.Context, string) (*lock.State, error) {
	return &lock.State{}, nil
}

func (m *internalLockManager) Release(context.Context, string) error { return nil }

func (m *internalLockManager) ReleaseByID(
	ctx context.Context,
	taskID string,
	lockID string,
) error {
	deadline, hasDeadline := ctx.Deadline()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releaseByIDCalls = append(m.releaseByIDCalls, internalReleaseCall{
		ctx: ctx, taskID: taskID, lockID: lockID,
		ctxErr: ctx.Err(), deadline: deadline, hasDeadline: hasDeadline,
	})
	return nil
}

func (m *internalLockManager) ReleaseFromJob(
	context.Context, string, string, time.Time, string, string, bool, time.Time,
) error {
	return nil
}

func (m *internalLockManager) AddUnresolved(string, string, time.Time, time.Time) {}

func (m *internalLockManager) Held(string) (lock.HeldLock, bool) {
	return lock.HeldLock{}, false
}

func (m *internalLockManager) Tick(context.Context) error { return nil }

func (m *internalLockManager) Run(context.Context) error { return nil }

func (m *internalLockManager) takeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.takeCalls)
}

func (m *internalLockManager) takeLock(i int) lock.Lock {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.takeCalls[i]
}

func (m *internalLockManager) releaseByIDCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.releaseByIDCalls)
}

func (m *internalLockManager) releaseByIDCall(i int) internalReleaseCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.releaseByIDCalls[i]
}

type internalLockSpawner struct {
	mu         sync.Mutex
	spawnCalls int
	spawnHook  func(
		ctx context.Context,
		task lib.Task,
		config pkg.AgentConfiguration,
		sessionID string,
		lockInfo *spawner.LockInfo,
	) (string, error)
}

func (s *internalLockSpawner) SpawnJob(
	ctx context.Context,
	task lib.Task,
	config pkg.AgentConfiguration,
	sessionID string,
	lockInfo *spawner.LockInfo,
) (string, error) {
	s.mu.Lock()
	s.spawnCalls++
	hook := s.spawnHook
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx, task, config, sessionID, lockInfo)
	}
	if lockInfo != nil {
		return lockInfo.JobName, nil
	}
	return "job-1", nil
}

func (s *internalLockSpawner) IsJobActive(
	context.Context, libk8s.Namespace, lib.TaskIdentifier,
) (bool, error) {
	return false, nil
}

func (s *internalLockSpawner) CountActiveJobs(
	context.Context, libk8s.Namespace, string,
) (int, error) {
	return 0, nil
}

func (s *internalLockSpawner) ListActiveJobs(
	context.Context, libk8s.Namespace, string,
) (map[lib.TaskIdentifier]bool, error) {
	return map[lib.TaskIdentifier]bool{}, nil
}

func (s *internalLockSpawner) JobExists(
	context.Context, libk8s.Namespace, string,
) (bool, error) {
	return true, nil
}

func (s *internalLockSpawner) spawned() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spawnCalls
}

func internalLockInt32(v int32) *int32 { return &v }

func newInternalLockHandler(
	jobSpawner spawner.JobSpawner,
	manager lock.Manager,
) *taskEventHandler {
	clock := libtime.NewCurrentDateTime()
	clock.SetNow(libtime.DateTime(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)))
	built := NewTaskEventHandler(
		jobSpawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		nil,
		stubResultPublisher{},
		pkg.NewTaskStore(),
		clock,
		nil,
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		pkg.ClaimModeOff,
		nil,
		WithLockManager(manager),
		WithLockConfig("http://vault-api", "vault-api-gateway", true),
	)
	h, ok := built.(*taskEventHandler)
	if !ok {
		panic("expected *taskEventHandler")
	}
	return h
}

func internalLockTask(id string) lib.Task {
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier(id),
		Vault:          "v",
		Frontmatter: lib.TaskFrontmatter{
			"status":    "in_progress",
			"phase":     "execution",
			"assignee":  "claude",
			"stage":     "prod",
			"task_type": "build-fix",
			"repo":      "acme/app",
		},
		Content: lib.TaskContent("do the work"),
	}
}

func internalLockConfig() *pkg.AgentConfiguration {
	return &pkg.AgentConfiguration{
		Assignee:                "claude",
		Image:                   "img",
		ZombieJobTimeoutSeconds: internalLockInt32(900),
	}
}

func TestLockPreTakeDeadlineRefusesWithoutTake(t *testing.T) {
	t.Run("deadline below 210s", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Second)
		defer cancel()
		assertLockPreTakeRefused(t, ctx, "tid-deadline")
	})
	t.Run("no deadline", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		assertLockPreTakeRefused(t, ctx, "tid-no-deadline")
	})
}

func assertLockPreTakeRefused(t *testing.T, ctx context.Context, taskID string) {
	t.Helper()
	manager := &internalLockManager{}
	jobSpawner := &internalLockSpawner{}
	h := newInternalLockHandler(jobSpawner, manager)

	before := testutil.ToFloat64(metrics.LockTotal("failed"))
	out := captureInternalStderr(func() {
		_, _ = h.spawnIfNeededClaimed(
			ctx, internalLockTask(taskID), internalLockConfig(), nil,
		)
	})
	if !strings.Contains(out, "event=lock_take_failed") {
		t.Fatalf("expected lock_take_failed log, got %q", out)
	}
	if manager.takeCount() != 0 {
		t.Fatalf("take calls = %d, want 0", manager.takeCount())
	}
	if jobSpawner.spawned() != 0 {
		t.Fatalf("spawn calls = %d, want 0", jobSpawner.spawned())
	}
	if got := testutil.ToFloat64(metrics.LockTotal("failed")) - before; got != 1 {
		t.Fatalf("failed metric delta = %v, want 1", got)
	}
}

func TestLockCancelledContextRefusesBeforeTake(t *testing.T) {
	manager := &internalLockManager{}
	jobSpawner := &internalLockSpawner{}
	h := newInternalLockHandler(jobSpawner, manager)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	before := testutil.ToFloat64(metrics.LockTotal("failed"))
	out := captureInternalStderr(func() {
		_, _ = h.spawnIfNeededClaimed(
			ctx, internalLockTask("tid-cancelled"), internalLockConfig(), nil,
		)
	})
	if !strings.Contains(out, "event=lock_take_failed") {
		t.Fatalf("expected lock_take_failed log, got %q", out)
	}
	if manager.takeCount() != 0 {
		t.Fatalf("take calls = %d, want 0", manager.takeCount())
	}
	if jobSpawner.spawned() != 0 {
		t.Fatalf("spawn calls = %d, want 0", jobSpawner.spawned())
	}
	if got := testutil.ToFloat64(metrics.LockTotal("failed")) - before; got != 1 {
		t.Fatalf("failed metric delta = %v, want 1", got)
	}
}

func TestLockPanicAfterTakeReleasesOnceOnFreshContext(t *testing.T) {
	manager := &internalLockManager{}
	jobSpawner := &internalLockSpawner{}
	var cancel context.CancelFunc
	jobSpawner.spawnHook = func(
		context.Context,
		lib.Task,
		pkg.AgentConfiguration,
		string,
		*spawner.LockInfo,
	) (string, error) {
		cancel()
		panic("boom")
	}
	h := newInternalLockHandler(jobSpawner, manager)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	func() {
		defer func() {
			if recovered := recover(); recovered == nil {
				t.Fatal("expected the spawn panic to propagate")
			}
		}()
		_, _ = h.spawnIfNeededClaimed(
			ctx, internalLockTask("tid-panic"), internalLockConfig(), nil,
		)
	}()

	if manager.takeCount() != 1 {
		t.Fatalf("take calls = %d, want 1", manager.takeCount())
	}
	if manager.releaseByIDCount() != 1 {
		t.Fatalf("release calls = %d, want 1", manager.releaseByIDCount())
	}
	release := manager.releaseByIDCall(0)
	if release.lockID != manager.takeLock(0).ID {
		t.Fatalf("released lock id = %q, want %q", release.lockID, manager.takeLock(0).ID)
	}
	if release.ctxErr != nil {
		t.Fatalf("release context must survive the cancelled start, got %v", release.ctxErr)
	}
	if !release.hasDeadline {
		t.Fatal("release context must carry a deadline")
	}
	if remaining := time.Until(release.deadline); remaining <= 0 || remaining > 10*time.Second {
		t.Fatalf("release deadline remaining = %s, want within (0, 10s]", remaining)
	}
	if len(h.taskStore.Snapshot()) != 0 {
		t.Fatalf("expected no stored Job after panic, got %d", len(h.taskStore.Snapshot()))
	}
}

// TestLockReleaseOldLockWhileSpawnPending covers the J1-failed, spawn-pending
// order: the old lock L1 is released while the replacement spawn is pending, so
// the replacement's take succeeds and gets its own L2, which is left untouched.
// lockStateTestServer models one live lock per task: a take while a lock is
// live answers 409 LOCK_HELD, a release of the current lock clears it, and a
// release of any other id answers 409 LOCK_ID_MISMATCH.
type lockStateTestServer struct {
	mu       sync.Mutex
	current  string
	releases []string
	takes    []string
}

func newLockStateTestServer() *lockStateTestServer {
	return &lockStateTestServer{current: "lock-L1"}
}

func (s *lockStateTestServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodPost:
		s.handleTake(w, r)
	case http.MethodGet:
		s.handleGet(w)
	case http.MethodDelete:
		s.handleRelease(w, r)
	}
}

func (s *lockStateTestServer) handleTake(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LockID string `json:"lock_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	s.mu.Lock()
	if s.current != "" {
		held := s.current
		s.mu.Unlock()
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error":   map[string]any{"code": "LOCK_HELD", "message": "held"},
			"lock_id": held,
		})
		return
	}
	s.current = body.LockID
	s.takes = append(s.takes, body.LockID)
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"task_id": "task-release-old",
		"lock_id": body.LockID,
		"status":  "in_progress",
		"phase":   "execution",
	})
}

func (s *lockStateTestServer) handleGet(w http.ResponseWriter) {
	s.mu.Lock()
	id := s.current
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"task_id": "task-release-old",
		"lock_id": id,
		"status":  "in_progress",
		"phase":   "execution",
	})
}

func (s *lockStateTestServer) handleRelease(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("lock_id")
	s.mu.Lock()
	if id != s.current {
		s.mu.Unlock()
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{"code": "LOCK_ID_MISMATCH", "message": "mismatch"},
		})
		return
	}
	s.current = ""
	s.releases = append(s.releases, id)
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"task_id": "task-release-old"})
}

func (s *lockStateTestServer) snapshot() (string, []string, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current,
		append([]string(nil), s.releases...),
		append([]string(nil), s.takes...)
}

func TestLockReleaseOldLockWhileSpawnPending(t *testing.T) {
	state := newLockStateTestServer()
	server := httptest.NewServer(state)
	defer server.Close()

	clock := libtime.NewCurrentDateTime()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	clock.SetNow(libtime.DateTime(now))
	mgr := lock.NewManager(
		lock.NewClient(server.URL, "", ""),
		clock,
		libtime.NewWaiterDuration(),
	)
	jobSpawner := &internalLockSpawner{}
	h := newInternalLockHandlerWithClock(jobSpawner, mgr, clock, server.URL)
	task := internalLockTask("task-release-old")
	h.markSpawnPending(task.TaskIdentifier)

	if err := h.ReleaseTaskLock(
		context.Background(), task.TaskIdentifier, "lock-L1",
		now.Add(2*time.Hour), "in_progress", "execution", false, time.Time{},
	); err != nil {
		t.Fatalf("ReleaseTaskLock = %v, want nil", err)
	}
	h.clearSpawnPending(task.TaskIdentifier)

	current, releases, _ := state.snapshot()
	if current != "" || len(releases) != 1 || releases[0] != "lock-L1" {
		t.Fatalf(
			"after release: releases=%v current=%q, want [lock-L1] and empty",
			releases,
			current,
		)
	}

	spawnCtx, spawnCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer spawnCancel()
	outcome, err := h.spawnIfNeededClaimed(spawnCtx, task, internalLockConfig(), nil)
	if err != nil || outcome != spawnOutcomeSpawned || jobSpawner.spawned() != 1 {
		t.Fatalf(
			"spawn outcome=%v err=%v spawns=%d, want spawned with 1",
			outcome,
			err,
			jobSpawner.spawned(),
		)
	}
	held, ok := mgr.Held(string(task.TaskIdentifier))
	if !ok || held.LockID == "" || held.LockID == "lock-L1" {
		t.Fatalf("held = %+v ok=%v, want replacement lock L2", held, ok)
	}
	_, releases, takes := state.snapshot()
	if len(releases) != 1 || releases[0] != "lock-L1" {
		t.Fatalf("releases after replacement = %v, want only [lock-L1] (L2 untouched)", releases)
	}
	if len(takes) != 1 || takes[0] != held.LockID {
		t.Fatalf("takes = %v, held=%q", takes, held.LockID)
	}
}

func newInternalLockHandlerWithClock(
	jobSpawner spawner.JobSpawner,
	manager lock.Manager,
	clock libtime.CurrentDateTimeGetter,
	serverURL string,
) *taskEventHandler {
	built := NewTaskEventHandler(
		jobSpawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		nil,
		stubResultPublisher{},
		pkg.NewTaskStore(),
		clock,
		nil,
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		pkg.ClaimModeOff,
		nil,
		WithLockManager(manager),
		WithLockConfig(serverURL, "vault-api-gateway", true),
	)
	h, ok := built.(*taskEventHandler)
	if !ok {
		panic("expected *taskEventHandler")
	}
	return h
}

type panicSpawnPublisher struct{ stubResultPublisher }

func (panicSpawnPublisher) PublishSpawnNotification(
	context.Context, lib.Task, string, string,
) error {
	panic("boom after Job create")
}

func newInternalLockHandlerWithPublisher(
	jobSpawner spawner.JobSpawner,
	manager lock.Manager,
	publisher pkg.ResultPublisher,
) *taskEventHandler {
	clock := libtime.NewCurrentDateTime()
	clock.SetNow(libtime.DateTime(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)))
	built := NewTaskEventHandler(
		jobSpawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		nil,
		publisher,
		pkg.NewTaskStore(),
		clock,
		nil,
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		pkg.ClaimModeOff,
		nil,
		WithLockManager(manager),
		WithLockConfig("http://vault-api", "vault-api-gateway", true),
	)
	h, ok := built.(*taskEventHandler)
	if !ok {
		panic("expected *taskEventHandler")
	}
	return h
}

func TestLockPanicAfterJobCreateKeepsLock(t *testing.T) {
	manager := &internalLockManager{}
	jobSpawner := &internalLockSpawner{}
	h := newInternalLockHandlerWithPublisher(jobSpawner, manager, panicSpawnPublisher{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	func() {
		defer func() {
			if recovered := recover(); recovered == nil {
				t.Fatal("expected the post-create panic to propagate")
			}
		}()
		_, _ = h.spawnIfNeededClaimed(
			ctx, internalLockTask("tid-panic-after-create"), internalLockConfig(), nil,
		)
	}()

	if manager.takeCount() != 1 || jobSpawner.spawned() != 1 {
		t.Fatalf("takes=%d spawns=%d, want 1 and 1", manager.takeCount(), jobSpawner.spawned())
	}
	if manager.releaseByIDCount() != 0 {
		t.Fatalf("release calls = %d, want 0: the lock release is disarmed once the Job exists",
			manager.releaseByIDCount())
	}
}

type terminalTaskView struct{ task lib.Task }

func (v terminalTaskView) CaptureHighWaterMarks(context.Context) error { return nil }

func (v terminalTaskView) ConsumeMessage(context.Context, *sarama.ConsumerMessage) error {
	return nil
}

func (v terminalTaskView) Ready() bool { return true }

func (v terminalTaskView) Snapshot() []lib.Task { return nil }

func (v terminalTaskView) Get(lib.TaskIdentifier) (lib.Task, bool) {
	return v.task, true
}

func (v terminalTaskView) Evict(lib.TaskIdentifier) {}

func TestLockDeferredQueuedSkipClearsQueuedAtStamp(t *testing.T) {
	manager := &internalLockManager{}
	jobSpawner := &internalLockSpawner{}
	task := internalLockTask("tid-deferred-skip")
	terminal := internalLockTask("tid-deferred-skip")
	terminal.Frontmatter["status"] = "completed"
	clock := libtime.NewCurrentDateTime()
	clock.SetNow(libtime.DateTime(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)))
	built := NewTaskEventHandler(
		jobSpawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		nil,
		stubResultPublisher{},
		pkg.NewTaskStore(),
		clock,
		terminalTaskView{task: terminal},
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		pkg.ClaimModeOff,
		nil,
		WithLockManager(manager),
		WithLockConfig("http://vault-api", "vault-api-gateway", true),
	)
	h, ok := built.(*taskEventHandler)
	if !ok {
		t.Fatal("expected *taskEventHandler")
	}
	h.queuedAtStamps[task.TaskIdentifier] = "2026-12-24T11:00:00Z"
	h.startQueue.enqueueDeferred(task, internalLockConfig(), nil)
	nextCtx, nextCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer nextCancel()
	entry, ok := h.startQueue.next(nextCtx)
	if !ok {
		t.Fatal("expected a queued entry")
	}

	before := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("skipped_terminal_status"),
	)
	runCtx, runCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer runCancel()
	if h.runQueuedStart(runCtx, entry) {
		t.Fatal("expected the terminal task to be skipped")
	}
	if _, exists := h.queuedAtStamps[task.TaskIdentifier]; exists {
		t.Fatal("queued_at stamp must be cleared when the deferred start is skipped")
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("skipped_terminal_status"),
	) - before; got != 1 {
		t.Fatalf("skipped_terminal_status delta = %v, want 1 (the view skip must be observed)", got)
	}
	if manager.takeCount() != 0 || jobSpawner.spawned() != 0 {
		t.Fatalf("takes=%d spawns=%d, want 0 and 0", manager.takeCount(), jobSpawner.spawned())
	}
}

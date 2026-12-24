// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

// Plain Go tests with testing.T, not Ginkgo: the concurrency assertions here
// drive goroutines, channels and sync primitives directly.

import (
	"context"
	stderrors "errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	"github.com/prometheus/client_golang/prometheus/testutil"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/claim/claimtest"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

// lockTestSpawner is a JobSpawner whose behaviour each test sets through hooks.
type lockTestSpawner struct {
	mu         sync.Mutex
	spawnCalls []lib.TaskIdentifier
	spawnJob   func(
		ctx context.Context,
		task lib.Task,
		config pkg.AgentConfiguration,
		sessionID string,
	) (string, error)
	listActive func(
		ctx context.Context,
		namespace libk8s.Namespace,
		assignee string,
	) (map[lib.TaskIdentifier]bool, error)
	isActive      func(ctx context.Context, namespace libk8s.Namespace, taskID lib.TaskIdentifier) (bool, error)
	isActiveCalls []lib.TaskIdentifier
}

func (s *lockTestSpawner) SpawnJob(
	ctx context.Context,
	task lib.Task,
	config pkg.AgentConfiguration,
	sessionID string,
	_ *spawner.LockInfo,
) (string, error) {
	s.mu.Lock()
	s.spawnCalls = append(s.spawnCalls, task.TaskIdentifier)
	fn := s.spawnJob
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, task, config, sessionID)
	}
	return "job-" + string(task.TaskIdentifier), nil
}

func (s *lockTestSpawner) IsJobActive(
	ctx context.Context,
	namespace libk8s.Namespace,
	taskID lib.TaskIdentifier,
) (bool, error) {
	s.mu.Lock()
	s.isActiveCalls = append(s.isActiveCalls, taskID)
	fn := s.isActive
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, namespace, taskID)
	}
	return false, nil
}

func (s *lockTestSpawner) CountActiveJobs(
	context.Context,
	libk8s.Namespace,
	string,
) (int, error) {
	return 0, nil
}

func (s *lockTestSpawner) ListActiveJobs(
	ctx context.Context,
	namespace libk8s.Namespace,
	assignee string,
) (map[lib.TaskIdentifier]bool, error) {
	if s.listActive != nil {
		return s.listActive(ctx, namespace, assignee)
	}
	return map[lib.TaskIdentifier]bool{}, nil
}

func (s *lockTestSpawner) JobExists(
	context.Context,
	libk8s.Namespace,
	string,
) (bool, error) {
	return false, nil
}

func (s *lockTestSpawner) spawnedIDs() []lib.TaskIdentifier {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]lib.TaskIdentifier, len(s.spawnCalls))
	copy(out, s.spawnCalls)
	return out
}

func (s *lockTestSpawner) spawnCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.spawnCalls)
}

func (s *lockTestSpawner) isActiveReads() []lib.TaskIdentifier {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]lib.TaskIdentifier, len(s.isActiveCalls))
	copy(out, s.isActiveCalls)
	return out
}

// lockTestClaimRefClient is a thread-safe ClaimRefClient whose Put can block,
// fail or panic through putHook.
type lockTestClaimRefClient struct {
	mu      sync.Mutex
	putHook func(ctx context.Context, key, expectedSha string) (string, error)
}

func (c *lockTestClaimRefClient) List(context.Context, string) ([]claim.ClaimRef, error) {
	return nil, nil
}

func (c *lockTestClaimRefClient) Put(
	ctx context.Context,
	key string,
	expectedSha string,
	_ string,
	_ string,
	_ libtime.DateTime,
) (string, error) {
	c.mu.Lock()
	hook := c.putHook
	c.mu.Unlock()
	if hook != nil {
		return hook(ctx, key, expectedSha)
	}
	return "sha-1", nil
}

func (c *lockTestClaimRefClient) Delete(context.Context, string, string) error {
	return nil
}

// lockTestClaimStore is an in-memory ClaimRefClient modelling the git-rest
// compare-and-swap ref store: a released claim really frees the key for the
// next claim. Calls on a cancelled context fail, as the real client does.
type lockTestClaimStore struct {
	mu      sync.Mutex
	refs    map[string]claim.ClaimRef
	nextSHA int
	// afterPut runs after a successful write; a test cancels its context here
	// to model a request cancelled just after the claim was taken.
	afterPut func(ctx context.Context, key string)
}

func (s *lockTestClaimStore) List(ctx context.Context, prefix string) ([]claim.ClaimRef, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]claim.ClaimRef, 0, len(s.refs))
	for key, ref := range s.refs {
		if strings.HasPrefix(key, prefix) {
			out = append(out, ref)
		}
	}
	return out, nil
}

func (s *lockTestClaimStore) Put(
	ctx context.Context,
	key string,
	expectedSha string,
	cluster string,
	taskID string,
	leaseUntil libtime.DateTime,
) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	ref, ok := s.refs[key]
	if (ok && ref.Sha != expectedSha) || (!ok && expectedSha != "") {
		s.mu.Unlock()
		return "", claim.ErrLeaseConflict
	}
	s.nextSHA++
	sha := fmt.Sprintf("sha-%d", s.nextSHA)
	s.refs[key] = claim.ClaimRef{
		Ref:        "refs/" + key,
		Sha:        sha,
		Cluster:    cluster,
		TaskID:     taskID,
		LeaseUntil: leaseUntil.UTC().Format(time.RFC3339),
	}
	hook := s.afterPut
	s.mu.Unlock()
	if hook != nil {
		hook(ctx, key)
	}
	return sha, nil
}

func (s *lockTestClaimStore) Delete(ctx context.Context, key, expectedSha string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ref, ok := s.refs[key]
	if !ok || ref.Sha != expectedSha {
		return claim.ErrLeaseConflict
	}
	delete(s.refs, key)
	return nil
}

// taskClaimKeys returns the task claim keys the store currently holds.
func (s *lockTestClaimStore) taskClaimKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.refs))
	for key := range s.refs {
		if strings.HasPrefix(key, "claims/task/") {
			out = append(out, key)
		}
	}
	return out
}

// lockTestSetActive sets or clears ids in the active map under mu.
func lockTestSetActive(
	mu *sync.Mutex,
	active map[lib.TaskIdentifier]bool,
	ids []lib.TaskIdentifier,
	on bool,
) {
	mu.Lock()
	defer mu.Unlock()
	for _, id := range ids {
		if on {
			active[id] = true
			continue
		}
		delete(active, id)
	}
}

// lockTestActiveLister returns a ListActiveJobs hook over a mutable active set.
func lockTestActiveLister(
	mu *sync.Mutex,
	active map[lib.TaskIdentifier]bool,
) func(context.Context, libk8s.Namespace, string) (map[lib.TaskIdentifier]bool, error) {
	return func(context.Context, libk8s.Namespace, string) (map[lib.TaskIdentifier]bool, error) {
		mu.Lock()
		defer mu.Unlock()
		out := make(map[lib.TaskIdentifier]bool, len(active))
		for id, ok := range active {
			out[id] = ok
		}
		return out, nil
	}
}

// lockTestPendingID returns the first task id from all that is not in spawned.
func lockTestPendingID(
	t *testing.T,
	all []string,
	spawned []lib.TaskIdentifier,
) string {
	t.Helper()
	for _, id := range all {
		if !lockTestContains(spawned, lib.TaskIdentifier(id)) {
			return id
		}
	}
	t.Fatalf("expected deferred tasks, all spawned: %v", spawned)
	return ""
}

// newLockTestHandler builds a handler for the per-assignee lock tests.
func newLockTestHandler(
	t *testing.T,
	jobSpawner spawner.JobSpawner,
	mode pkg.ClaimMode,
	client claim.ClaimRefClient,
	now libtime.CurrentDateTime,
	opts ...HandlerOption,
) *taskEventHandler {
	t.Helper()
	if now == nil {
		now = libtime.NewCurrentDateTime()
	}
	handlerOpts := []HandlerOption{WithClaimJobControl(noopJobControl{})}
	var refClientFactory pkg.ClaimRefClientFactory
	if client != nil {
		refClientFactory = func() claim.ClaimRefClient { return client }
		handlerOpts = append(handlerOpts, WithClaimClientFactory(func() claim.ClaimClient {
			return claimtest.NewClient(client, now.Now)
		}))
	}
	handlerOpts = append(handlerOpts, opts...)
	created := NewTaskEventHandler(
		jobSpawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		nil,
		stubResultPublisher{},
		pkg.NewTaskStore(),
		now,
		&fakeTaskView{},
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		mode,
		refClientFactory,
		handlerOpts...,
	)
	h, ok := created.(*taskEventHandler)
	if !ok {
		t.Fatalf("expected *taskEventHandler, got %T", created)
	}
	return h
}

func lockTestTask(id string) lib.Task {
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier(id),
		Vault:          "v",
		Frontmatter: lib.TaskFrontmatter{
			"status":   "in_progress",
			"phase":    "execution",
			"assignee": "claude",
		},
	}
}

func lockTestConfig(maxConcurrentJobs int) *pkg.AgentConfiguration {
	return &pkg.AgentConfiguration{
		Assignee:          "claude",
		Image:             "img",
		MaxConcurrentJobs: maxConcurrentJobs,
	}
}

func waitForLockTest(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestBlockedClaimDoesNotHoldUpAnotherStartOfTheSameAssignee pins SC1: the
// per-assignee spawn lock is no longer held across the claim, so a slow claim
// of one task does not stop another task of the same assignee from starting.
func TestBlockedClaimDoesNotHoldUpAnotherStartOfTheSameAssignee(t *testing.T) {
	ctx := context.Background()
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	client := &lockTestClaimRefClient{
		putHook: func(_ context.Context, key, expectedSha string) (string, error) {
			if key == "claims/task/tid-blocked" && expectedSha == "" {
				once.Do(func() { close(entered) })
				<-unblock
			}
			return "sha-1", nil
		},
	}
	spawner := &lockTestSpawner{}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, client, nil)
	config := lockTestConfig(2)

	blockedDone := make(chan error, 1)
	go func() {
		_, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-blocked"), config, nil)
		blockedDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("claim of tid-blocked never started")
	}

	fastDone := make(chan error, 1)
	go func() {
		_, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-fast"), config, nil)
		fastDone <- err
	}()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("second start: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked claim held up another start of the same assignee")
	}
	if got := spawner.spawnedIDs(); len(got) != 1 || got[0] != "tid-fast" {
		t.Fatalf("spawned = %v, want [tid-fast]", got)
	}

	close(unblock)
	if err := <-blockedDone; err != nil {
		t.Fatalf("blocked start: %v", err)
	}
	if got := spawner.spawnedIDs(); len(got) != 2 {
		t.Fatalf("spawned = %v, want both tasks", got)
	}
}

// TestConcurrentStartsWithSlowClaimNeverExceedTheCap pins SC2: concurrent starts
// with slow claims never create more Jobs than the assignee's cap allows, even
// before the created Jobs show up in the active list.
func TestConcurrentStartsWithSlowClaimNeverExceedTheCap(t *testing.T) {
	ctx := context.Background()
	releaseClaims := make(chan struct{})
	var claimEntered atomic.Int32
	client := &lockTestClaimRefClient{
		putHook: func(_ context.Context, key, expectedSha string) (string, error) {
			if strings.HasPrefix(key, "claims/task/") && expectedSha == "" {
				claimEntered.Add(1)
				<-releaseClaims
			}
			return "sha-1", nil
		},
	}
	var activeMu sync.Mutex
	active := map[lib.TaskIdentifier]bool{}
	spawner := &lockTestSpawner{
		listActive: lockTestActiveLister(&activeMu, active),
		// The created Jobs are active in the cluster even before the active list
		// shows them, so a reservation is never freed by a stale list read.
		isActive: func(_ context.Context, _ libk8s.Namespace, _ lib.TaskIdentifier) (bool, error) {
			return true, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, client, nil)
	config := lockTestConfig(2)

	allIDs := []string{"tid-1", "tid-2", "tid-3", "tid-4", "tid-5"}
	var wg sync.WaitGroup
	for _, id := range allIDs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = h.spawnIfNeededClaimed(ctx, lockTestTask(id), config, nil)
		}()
	}
	waitForLockTest(t, 5*time.Second, "two admitted claims in flight", func() bool {
		return claimEntered.Load() == 2
	})
	// Only the two admitted tasks may reach the claim; the other three defer
	// under the lock before claiming.
	time.Sleep(50 * time.Millisecond)
	if got := claimEntered.Load(); got != 2 {
		t.Fatalf("claims started = %d, want 2", got)
	}
	close(releaseClaims)
	wg.Wait()
	if got := spawner.spawnCount(); got != 2 {
		t.Fatalf("SpawnJob calls = %d, want 2 (cap)", got)
	}

	firstBatch := spawner.spawnedIDs()
	pending := lockTestPendingID(t, allIDs, firstBatch)
	// Both Jobs appear in the active list: the cap is full from the active set
	// alone, so the next task defers.
	lockTestSetActive(&activeMu, active, firstBatch, true)
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask(pending), config, nil); err != nil {
		t.Fatalf("retry %s: %v", pending, err)
	}
	if got := spawner.spawnCount(); got != 2 {
		t.Fatalf("SpawnJob calls = %d, want 2 while at cap", got)
	}
	// One Job finishes: the next task spawns into the free slot.
	lockTestSetActive(&activeMu, active, firstBatch[:1], false)
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask(pending), config, nil); err != nil {
		t.Fatalf("retry %s after slot freed: %v", pending, err)
	}
	if got := spawner.spawnCount(); got != 3 {
		t.Fatalf("SpawnJob calls = %d, want 3", got)
	}
}

func lockTestContains(ids []lib.TaskIdentifier, want lib.TaskIdentifier) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

// TestTwoConcurrentStartsOfOneTaskCreateOneJob pins SC2: a second start of the
// same task while the first is in flight creates no second Job.
func TestTwoConcurrentStartsOfOneTaskCreateOneJob(t *testing.T) {
	ctx := context.Background()
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	client := &lockTestClaimRefClient{
		putHook: func(_ context.Context, key, expectedSha string) (string, error) {
			if key == "claims/task/tid-same" && expectedSha == "" {
				once.Do(func() { close(entered) })
				<-unblock
			}
			return "sha-1", nil
		},
	}
	spawner := &lockTestSpawner{}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, client, nil)
	// Uncapped: the per-task reservation is the only guard against a double
	// start while the claim runs outside the per-assignee lock.
	config := lockTestConfig(0)

	firstDone := make(chan error, 1)
	go func() {
		_, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-same"), config, nil)
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first claim never started")
	}

	inFlightBefore := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("skipped_start_in_flight"),
	)
	secondDone := make(chan error, 1)
	go func() {
		_, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-same"), config, nil)
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second start: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second start blocked instead of being suppressed")
	}
	if got := spawner.spawnCount(); got != 0 {
		t.Fatalf("second start spawned while the first was in flight: %d", got)
	}
	if got := testutil.ToFloat64(
		metrics.TaskEventsTotal.WithLabelValues("skipped_start_in_flight"),
	) - inFlightBefore; got != 1 {
		t.Fatalf("skipped_start_in_flight delta = %v, want 1", got)
	}

	close(unblock)
	if err := <-firstDone; err != nil {
		t.Fatalf("first start: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("SpawnJob calls = %d, want 1", got)
	}
}

// TestFailedClaimFreesTheReservedSlot pins SC2: a failed claim releases the
// task's reservation, so the slot is free for the next task.
func TestFailedClaimFreesTheReservedSlot(t *testing.T) {
	ctx := context.Background()
	client := &lockTestClaimRefClient{
		putHook: func(_ context.Context, key, expectedSha string) (string, error) {
			if key == "claims/task/tid-fail" && expectedSha == "" {
				return "", stderrors.New("vault-api unavailable")
			}
			return "sha-1", nil
		},
	}
	spawner := &lockTestSpawner{}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, client, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-fail"), config, nil); err != nil {
		t.Fatalf("failed start returned error: %v", err)
	}
	if h.hasSpawnReservation("tid-fail") {
		t.Fatal("failed claim left its reservation held")
	}
	if got := spawner.spawnCount(); got != 0 {
		t.Fatalf("failed claim spawned a Job: %d", got)
	}

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-ok"), config, nil); err != nil {
		t.Fatalf("second start: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("SpawnJob calls = %d, want 1", got)
	}
}

// TestPanickingClaimFreesTheReservedSlot pins SC2: a panic in the claim path
// releases the reservation and the per-task claim lock.
func TestPanickingClaimFreesTheReservedSlot(t *testing.T) {
	ctx := context.Background()
	client := &lockTestClaimRefClient{
		putHook: func(_ context.Context, key, expectedSha string) (string, error) {
			if key == "claims/task/tid-panic" && expectedSha == "" {
				panic("claim client exploded")
			}
			return "sha-1", nil
		},
	}
	spawner := &lockTestSpawner{}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, client, nil)
	config := lockTestConfig(1)

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected the claim panic to propagate")
			}
		}()
		_, _ = h.spawnIfNeededClaimed(ctx, lockTestTask("tid-panic"), config, nil)
	}()
	if h.hasSpawnReservation("tid-panic") {
		t.Fatal("panicking claim left its reservation held")
	}
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-ok"), config, nil); err != nil {
		t.Fatalf("second start: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("SpawnJob calls = %d, want 1", got)
	}
}

// TestRestartAdmitsNothingBeforeTheActiveSetIsRead pins SC2: after a restart
// the reservations map is empty, so admission depends on a complete active-set
// read — a failed read admits nothing, and a fresh handler counts the active set.
func TestRestartAdmitsNothingBeforeTheActiveSetIsRead(t *testing.T) {
	ctx := context.Background()

	t.Run("failed active list admits nothing", func(t *testing.T) {
		spawner := &lockTestSpawner{
			listActive: func(
				context.Context, libk8s.Namespace, string,
			) (map[lib.TaskIdentifier]bool, error) {
				return nil, stderrors.New("list jobs failed")
			},
		}
		h := newLockTestHandler(t, spawner, pkg.ClaimModeOff, nil, nil)
		if _, err := h.spawnIfNeededClaimed(
			ctx, lockTestTask("tid-new"), lockTestConfig(1), nil,
		); err == nil {
			t.Fatal("expected an error when the active set cannot be read")
		}
		if got := spawner.spawnCount(); got != 0 {
			t.Fatalf("admitted a start without a complete active set: %d", got)
		}
	})

	t.Run("fresh handler counts the active set", func(t *testing.T) {
		spawner := &lockTestSpawner{
			listActive: func(
				context.Context, libk8s.Namespace, string,
			) (map[lib.TaskIdentifier]bool, error) {
				return map[lib.TaskIdentifier]bool{"tid-running": true}, nil
			},
		}
		h := newLockTestHandler(t, spawner, pkg.ClaimModeOff, nil, nil)
		if _, err := h.spawnIfNeededClaimed(
			ctx, lockTestTask("tid-new"), lockTestConfig(1), nil,
		); err != nil {
			t.Fatalf("start: %v", err)
		}
		if got := spawner.spawnCount(); got != 0 {
			t.Fatalf("spawned past the cap after a restart: %d", got)
		}
	})
}

// TestReservationIsFreedWhenTheJobIsSeenInTheActiveSet pins the reservation
// lifecycle: it counts toward the cap until the Job shows up in the active list,
// then the active list itself keeps the slot.
func TestReservationIsFreedWhenTheJobIsSeenInTheActiveSet(t *testing.T) {
	ctx := context.Background()
	var activeMu sync.Mutex
	active := map[lib.TaskIdentifier]bool{}
	spawner := &lockTestSpawner{
		listActive: lockTestActiveLister(&activeMu, active),
		isActive: func(_ context.Context, _ libk8s.Namespace, _ lib.TaskIdentifier) (bool, error) {
			return true, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOff, nil, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-a"), config, nil); err != nil {
		t.Fatalf("start tid-a: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("SpawnJob calls after tid-a = %d, want 1", got)
	}
	if !h.hasSpawnReservation("tid-a") {
		t.Fatal("reservation not kept after the Job was created")
	}

	// The Job is not in the active list yet (but it exists): the reservation
	// still holds the only slot, so the next task defers.
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-b"), config, nil); err != nil {
		t.Fatalf("start tid-b: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("tid-b spawned past the held reservation: %d", got)
	}

	// The Job appears in the active list: the reservation is released, and the
	// active set itself keeps the cap full.
	activeMu.Lock()
	active["tid-a"] = true
	activeMu.Unlock()
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-b"), config, nil); err != nil {
		t.Fatalf("start tid-b: %v", err)
	}
	if h.hasSpawnReservation("tid-a") {
		t.Fatal("reservation kept after the Job was seen in the active set")
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("tid-b spawned while tid-a is active: %d", got)
	}

	// The Job finished and was deleted: the slot is free and the next task
	// spawns.
	activeMu.Lock()
	delete(active, "tid-a")
	activeMu.Unlock()
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-b"), config, nil); err != nil {
		t.Fatalf("start tid-b: %v", err)
	}
	if got := spawner.spawnCount(); got != 2 {
		t.Fatalf("tid-b did not spawn after the slot freed: %d", got)
	}
}

// TestReservationIsKeptWhileTheJobIsActiveAndFreedWhenNotActive pins the
// active-state read: a Job never seen in the active list keeps its reservation
// while it is active, and frees it once it is gone or terminal.
func TestReservationIsKeptWhileTheJobIsActiveAndFreedWhenNotActive(t *testing.T) {
	ctx := context.Background()
	now := libtime.NewCurrentDateTime()
	now.SetNow(libtime.DateTime(time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)))
	var activeMu sync.Mutex
	active := true
	spawner := &lockTestSpawner{
		isActive: func(_ context.Context, _ libk8s.Namespace, _ lib.TaskIdentifier) (bool, error) {
			activeMu.Lock()
			defer activeMu.Unlock()
			return active, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOff, nil, now)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-a"), config, nil); err != nil {
		t.Fatalf("start tid-a: %v", err)
	}

	// The Job is active: the reservation stays held and the next task defers.
	now.SetNow(libtime.DateTime(time.Date(2026, 12, 24, 0, 5, 0, 0, time.UTC)))
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-b"), config, nil); err != nil {
		t.Fatalf("start tid-b: %v", err)
	}
	reads := spawner.isActiveReads()
	if len(reads) == 0 {
		t.Fatal("expected the Job's active state to be read")
	}
	for _, read := range reads {
		if read != "tid-a" {
			t.Fatalf("IsJobActive reads = %v, want only tid-a", reads)
		}
	}
	if !h.hasSpawnReservation("tid-a") {
		t.Fatal("reservation freed while the Job is active")
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("tid-b spawned while tid-a's Job is active: %d", got)
	}

	// The Job is gone or terminal: the next attempt frees the reservation and
	// spawns without waiting for a Job TTL deletion.
	activeMu.Lock()
	active = false
	activeMu.Unlock()
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-b"), config, nil); err != nil {
		t.Fatalf("start tid-b: %v", err)
	}
	if h.hasSpawnReservation("tid-a") {
		t.Fatal("reservation kept after the Job was no longer active")
	}
	if got := spawner.spawnCount(); got != 2 {
		t.Fatalf("tid-b did not spawn after the Job was no longer active: %d", got)
	}
}

// TestReservationFreedWhenTheJobIsTerminal pins the reviewer's blocking finding:
// a terminal Job retained for ttlSecondsAfterFinished must not pin a concurrency
// slot or block the next task until it is deleted. IsJobActive is false for a
// terminal Job even though JobExists is still true.
func TestReservationFreedWhenTheJobIsTerminal(t *testing.T) {
	ctx := context.Background()
	spawner := &lockTestSpawner{
		isActive: func(_ context.Context, _ libk8s.Namespace, _ lib.TaskIdentifier) (bool, error) {
			return false, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOff, nil, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-a"), config, nil); err != nil {
		t.Fatalf("start tid-a: %v", err)
	}
	if !h.hasSpawnReservation("tid-a") {
		t.Fatal("reservation not kept after the Job was created")
	}

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-b"), config, nil); err != nil {
		t.Fatalf("start tid-b: %v", err)
	}
	if h.hasSpawnReservation("tid-a") {
		t.Fatal("terminal Job's reservation still pins the slot")
	}
	if got := spawner.spawnCount(); got != 2 {
		t.Fatalf("tid-b did not spawn after tid-a's Job became terminal: %d", got)
	}
}

// TestRecheckRefusesWhenTheTaskBecomesActiveBeforeTheJobCreate pins the
// reviewer's blocking finding: the pre-Job re-check must not admit a duplicate
// Job when the task's own reservation was reconciled away because the task now
// has an active Job in the fresh active set.
func TestRecheckRefusesWhenTheTaskBecomesActiveBeforeTheJobCreate(t *testing.T) {
	ctx := context.Background()
	var listCalls atomic.Int32
	spawner := &lockTestSpawner{
		listActive: func(
			context.Context, libk8s.Namespace, string,
		) (map[lib.TaskIdentifier]bool, error) {
			// The first three reads (admission, pre-claim check, pre-Job check)
			// see no active Job; the fourth, the re-check immediately before the
			// Job create, sees the task active.
			if listCalls.Add(1) >= 4 {
				return map[lib.TaskIdentifier]bool{"tid-a": true}, nil
			}
			return map[lib.TaskIdentifier]bool{}, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOff, nil, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-a"), config, nil); err != nil {
		t.Fatalf("start tid-a: %v", err)
	}
	if got := spawner.spawnCount(); got != 0 {
		t.Fatalf("duplicate Job created after the task became active: %d", got)
	}
	if h.hasSpawnReservation("tid-a") {
		t.Fatal("suppressed re-check left the reservation held")
	}
}

// TestRefusedRecheckReleasesTheSpawnClaim pins the review finding: a spawn
// claim taken before the pre-Job re-checks is released when those re-checks
// refuse the spawn, so the task can claim again at once instead of blocking
// its own retry for the 300 s jobless grace.
func TestRefusedRecheckReleasesTheSpawnClaim(t *testing.T) {
	ctx := context.Background()
	store := &lockTestClaimStore{refs: map[string]claim.ClaimRef{}}
	var refuse atomic.Bool
	refuse.Store(true)
	var listCalls atomic.Int32
	spawner := &lockTestSpawner{
		listActive: func(
			context.Context, libk8s.Namespace, string,
		) (map[lib.TaskIdentifier]bool, error) {
			if refuse.Load() && listCalls.Add(1) >= 4 {
				return map[lib.TaskIdentifier]bool{"tid-other": true}, nil
			}
			return map[lib.TaskIdentifier]bool{}, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, store, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-refused"), config, nil); err != nil {
		t.Fatalf("start: %v", err)
	}
	if got := spawner.spawnCount(); got != 0 {
		t.Fatalf("SpawnJob calls = %d, want 0 after a refused re-check", got)
	}
	if keys := store.taskClaimKeys(); len(keys) != 0 {
		t.Fatalf("claim left held after a refused re-check: %v", keys)
	}
	manager, err := h.ClaimLeaseManager(ctx)
	if err != nil {
		t.Fatalf("lease manager: %v", err)
	}
	if held := manager.HeldClaims(); len(held) != 0 {
		t.Fatalf("HeldClaims = %v, want empty", held)
	}

	// Reload the claim state: the following try claims at once and spawns.
	refuse.Store(false)
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-refused"), config, nil); err != nil {
		t.Fatalf("following try: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("following try did not spawn: %d", got)
	}
}

// TestFailedRecheckReleasesTheSpawnClaim pins the error path: a pre-Job
// re-check that errors releases the claim it was taken under.
func TestFailedRecheckReleasesTheSpawnClaim(t *testing.T) {
	ctx := context.Background()
	store := &lockTestClaimStore{refs: map[string]claim.ClaimRef{}}
	var failRecheck atomic.Bool
	failRecheck.Store(true)
	var listCalls atomic.Int32
	spawner := &lockTestSpawner{
		listActive: func(
			context.Context, libk8s.Namespace, string,
		) (map[lib.TaskIdentifier]bool, error) {
			if failRecheck.Load() && listCalls.Add(1) >= 4 &&
				failRecheck.CompareAndSwap(true, false) {
				return nil, stderrors.New("list jobs failed")
			}
			return map[lib.TaskIdentifier]bool{}, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, store, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-error"), config, nil); err == nil {
		t.Fatal("expected the re-check error to be returned")
	}
	if got := spawner.spawnCount(); got != 0 {
		t.Fatalf("SpawnJob calls = %d, want 0 after a re-check error", got)
	}
	if keys := store.taskClaimKeys(); len(keys) != 0 {
		t.Fatalf("claim left held after a re-check error: %v", keys)
	}

	// A following try claims at once and creates the Job.
	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-error"), config, nil); err != nil {
		t.Fatalf("following try: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("following try did not spawn: %d", got)
	}
}

// TestCancelledContextAfterClaimReleasesTheSpawnClaim pins the cancelled-context
// path: a claim taken before the context is cancelled must still be released,
// so the task can claim again at once.
func TestCancelledContextAfterClaimReleasesTheSpawnClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &lockTestClaimStore{refs: map[string]claim.ClaimRef{}}
	store.afterPut = func(_ context.Context, key string) {
		if strings.HasPrefix(key, "claims/task/") {
			cancel()
		}
	}
	spawner := &lockTestSpawner{
		listActive: func(
			ctx context.Context, _ libk8s.Namespace, _ string,
		) (map[lib.TaskIdentifier]bool, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return map[lib.TaskIdentifier]bool{}, nil
		},
	}
	h := newLockTestHandler(t, spawner, pkg.ClaimModeOn, store, nil)
	config := lockTestConfig(1)

	if _, err := h.spawnIfNeededClaimed(ctx, lockTestTask("tid-cancel"), config, nil); err == nil {
		t.Fatal("expected the cancelled context to fail the start")
	}
	if got := spawner.spawnCount(); got != 0 {
		t.Fatalf("SpawnJob calls = %d, want 0 after a cancelled context", got)
	}
	if keys := store.taskClaimKeys(); len(keys) != 0 {
		t.Fatalf("claim left held after a cancelled context: %v", keys)
	}
	if h.spawnPendingFor("tid-cancel") {
		t.Fatal("spawn-pending marker left set after the release")
	}

	// A fresh context claims at once and creates the Job.
	if _, err := h.spawnIfNeededClaimed(
		context.Background(), lockTestTask("tid-cancel"), config, nil,
	); err != nil {
		t.Fatalf("following try: %v", err)
	}
	if got := spawner.spawnCount(); got != 1 {
		t.Fatalf("following try did not spawn: %d", got)
	}
	if keys := store.taskClaimKeys(); len(keys) != 1 {
		t.Fatalf("following try claim keys = %v, want 1", keys)
	}
}

// TestDefaultStartWorkersStaysOne pins the rollout boundary: the lock narrowing
// lands with one starter still the default.
func TestDefaultStartWorkersStaysOne(t *testing.T) {
	if DefaultStartWorkers != 1 {
		t.Fatalf("DefaultStartWorkers = %d, want 1", DefaultStartWorkers)
	}
}

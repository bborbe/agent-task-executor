// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	lib "github.com/bborbe/agent"

	"github.com/bborbe/agent-task-executor/pkg/lock"
)

// slowEnv reads the three env vars of one slow scenario.
func slowEnv(t *testing.T, prefix string) (vaultA, vaultB, taskID string) {
	t.Helper()
	vaultA = os.Getenv(prefix + "_VAULT_A")
	vaultB = os.Getenv(prefix + "_VAULT_B")
	taskID = os.Getenv(prefix + "_TASK")
	if vaultA == "" || vaultB == "" || taskID == "" {
		t.Skipf("%s_VAULT_A/B/TASK not set; run via hack/lock-race-probe.sh", prefix)
	}
	return vaultA, vaultB, taskID
}

// newSlowExecutor builds an executor whose manager cleanup loop is running, so
// an unresolved take is cleaned up as it is in production.
func newSlowExecutor(t *testing.T, vaultURL string) *raceProbeExecutor {
	t.Helper()
	e := newRaceProbeExecutor(t, vaultURL)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = e.manager.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return e
}

type slowSpawnResult struct {
	outcome spawnOutcome
	err     error
	started int
	elapsed time.Duration
}

func startSlowSpawn(e *raceProbeExecutor, task lib.Task) <-chan slowSpawnResult {
	ch := make(chan slowSpawnResult, 1)
	go func() {
		before := e.spawner.spawned()
		startedAt := time.Now()
		outcome, err := e.spawn(task)
		ch <- slowSpawnResult{
			outcome: outcome,
			err:     err,
			started: e.spawner.spawned() - before,
			elapsed: time.Since(startedAt),
		}
	}()
	return ch
}

// slowWatch polls the task's lock every second and records the first time it
// was seen and the first time it disappeared after being seen.
type slowWatch struct {
	mu         sync.Mutex
	seenAt     time.Duration
	releasedAt time.Duration
	lockID     string
	lastSeenAt time.Duration
}

func startSlowWatch(
	t *testing.T,
	client lock.Client,
	taskID string,
	startedAt time.Time,
	stop <-chan struct{},
) *slowWatch {
	t.Helper()
	w := &slowWatch{}
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			checkCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			state, err := client.Check(checkCtx, taskID)
			cancel()
			elapsed := time.Since(startedAt)
			if err == nil && state != nil {
				w.mu.Lock()
				switch {
				case state.LockID != "" && w.seenAt == 0:
					w.seenAt = elapsed
					w.lockID = state.LockID
					t.Logf("slow: lock seen at %.1fs lock_id=%s", elapsed.Seconds(), state.LockID)
				case state.LockID == "" && w.seenAt > 0 && w.releasedAt == 0:
					w.releasedAt = elapsed
					t.Logf("slow: lock released at %.1fs", elapsed.Seconds())
				case state.LockID != "" && w.seenAt > 0:
					w.lastSeenAt = elapsed
				}
				w.mu.Unlock()
			}
			time.Sleep(time.Second)
		}
	}()
	return w
}

func (w *slowWatch) snapshot() (seenAt, releasedAt time.Duration, lockID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seenAt, w.releasedAt, w.lockID
}

func (w *slowWatch) waitUntil(timeout time.Duration, cond func(seen, released time.Duration) bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		seen, released, _ := w.snapshot()
		if cond(seen, released) {
			return true
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

// TestLockRealSlowAWithout is case (a) on vault-api v0.96.0: the push takes
// 35 s, vault-api cuts its answer at 30 s, the executor refuses the start and
// hands the take to cleanup; the late lock lands at 35 s and cleanup releases
// it; a later attempt starts one Job.
func TestLockRealSlowAWithout(t *testing.T) {
	vaultA, vaultB, taskID := slowEnv(t, "LOCK_SLOW_A_WITHOUT")
	execA := newSlowExecutor(t, vaultA)
	execB := newSlowExecutor(t, vaultB)
	clientA := lock.NewClient(vaultA, "", "agent-task-executor")
	task := raceProbeTask(taskID, "build-fix", "acme/slow-a", "do the work")

	startedAt := time.Now()
	stop := make(chan struct{})
	watch := startSlowWatch(t, clientA, taskID, startedAt, stop)
	res := <-startSlowSpawn(execA, task)
	t.Logf(
		"slow-a-without: A spawn returned after %.1fs outcome=%v err=%v started=%d",
		res.elapsed.Seconds(), res.outcome, res.err, res.started,
	)
	if res.err != nil {
		t.Fatalf("slow-a-without: A spawn error: %v", res.err)
	}
	if res.started > 1 {
		t.Fatalf("slow-a-without: A started=%d, want at most 1", res.started)
	}
	if res.started == 1 {
		// The lost answer was resolved by the 503 Check finding A's own lock.
		watch.waitUntil(10*time.Second, func(seen, released time.Duration) bool {
			return seen > 0
		})
		seen, _, lockID := watch.snapshot()
		close(stop)
		t.Logf(
			"slow-a-without: A started one Job after the lost answer (lock seen=%v at %.1fs lock_id=%s)",
			seen > 0, seen.Seconds(), lockID,
		)
		resB := <-startSlowSpawn(execB, task)
		t.Logf(
			"slow-a-without: B spawn while A holds the lock took %.1fs outcome=%v err=%v started=%d",
			resB.elapsed.Seconds(), resB.outcome, resB.err, resB.started,
		)
		if resB.err != nil {
			t.Fatalf("slow-a-without: B spawn error: %v", resB.err)
		}
		if resB.started != 0 {
			t.Fatalf("slow-a-without: B started=%d while A held the lock, want 0", resB.started)
		}
		return
	}
	ok := watch.waitUntil(90*time.Second, func(seen, released time.Duration) bool {
		return seen > 0 && released > 0
	})
	seen, released, lockID := watch.snapshot()
	close(stop)
	t.Logf(
		"slow-a-without: lock seen=%v at %.1fs lock_id=%s released=%v at %.1fs (cleanup delay after seen %.1fs)",
		seen > 0, seen.Seconds(), lockID, released > 0, released.Seconds(),
		(released - seen).Seconds(),
	)
	if !ok {
		t.Fatalf("slow-a-without: lock not seen and released within 90s (seen=%v released=%v)",
			seen > 0, released > 0)
	}
	if released-seen > 20*time.Second {
		t.Fatalf("slow-a-without: cleanup took %.1fs after the lock landed, want <= 20s",
			(released - seen).Seconds())
	}

	resB := <-startSlowSpawn(execB, task)
	t.Logf(
		"slow-a-without: B spawn after release took %.1fs outcome=%v err=%v started=%d",
		resB.elapsed.Seconds(), resB.outcome, resB.err, resB.started,
	)
	if resB.err != nil {
		t.Fatalf("slow-a-without: B spawn error: %v", resB.err)
	}
	if resB.started != 1 {
		t.Fatalf("slow-a-without: B started=%d after release, want 1", resB.started)
	}
}

// TestLockRealSlowAWith is case (a) on vault-api db54fe64 (PR #252): the same
// 35 s push now returns its 200 after 35 s and the executor starts one Job; a
// second executor arriving then is refused.
func TestLockRealSlowAWith(t *testing.T) {
	vaultA, vaultB, taskID := slowEnv(t, "LOCK_SLOW_A_WITH")
	execA := newSlowExecutor(t, vaultA)
	execB := newSlowExecutor(t, vaultB)
	clientA := lock.NewClient(vaultA, "", "agent-task-executor")
	task := raceProbeTask(taskID, "build-fix", "acme/slow-a", "do the work")

	startedAt := time.Now()
	stop := make(chan struct{})
	watch := startSlowWatch(t, clientA, taskID, startedAt, stop)
	res := <-startSlowSpawn(execA, task)
	t.Logf(
		"slow-a-with: A spawn returned after %.1fs outcome=%v err=%v started=%d",
		res.elapsed.Seconds(), res.outcome, res.err, res.started,
	)
	if res.err != nil {
		t.Fatalf("slow-a-with: A spawn error: %v", res.err)
	}
	if res.started != 1 {
		t.Fatalf("slow-a-with: A started=%d, want 1", res.started)
	}
	if res.elapsed < 30*time.Second {
		t.Fatalf("slow-a-with: A spawn took %.1fs, want >= 30s", res.elapsed.Seconds())
	}
	watch.waitUntil(10*time.Second, func(seen, released time.Duration) bool {
		return seen > 0
	})
	seen, _, lockID := watch.snapshot()
	t.Logf("slow-a-with: lock seen=%v at %.1fs lock_id=%s", seen > 0, seen.Seconds(), lockID)
	close(stop)

	resB := <-startSlowSpawn(execB, task)
	t.Logf(
		"slow-a-with: B spawn while A holds the lock took %.1fs outcome=%v err=%v started=%d",
		resB.elapsed.Seconds(), resB.outcome, resB.err, resB.started,
	)
	if resB.err != nil {
		t.Fatalf("slow-a-with: B spawn error: %v", resB.err)
	}
	if resB.started != 0 {
		t.Fatalf("slow-a-with: B started=%d while A held the lock, want 0", resB.started)
	}
}

// TestLockRealSlowBOrphan is case (b) with one executor: two 25 s rejected
// pushes and a third 20 s accepted push take the take past vault-api's 60 s
// timeout; git-rest still wins the lock at ~71 s after the caller is gone.
// Cleanup must find and release it; the task is free afterwards.
func TestLockRealSlowBOrphan(t *testing.T) {
	vaultA, vaultB, taskID := slowEnv(t, "LOCK_SLOW_B1")
	execA := newSlowExecutor(t, vaultA)
	execB := newSlowExecutor(t, vaultB)
	clientA := lock.NewClient(vaultA, "", "agent-task-executor")
	task := raceProbeTask(taskID, "build-fix", "acme/slow-b1", "do the work")

	startedAt := time.Now()
	stop := make(chan struct{})
	watch := startSlowWatch(t, clientA, taskID, startedAt, stop)
	res := <-startSlowSpawn(execA, task)
	t.Logf(
		"slow-b1: A spawn returned after %.1fs outcome=%v err=%v started=%d",
		res.elapsed.Seconds(), res.outcome, res.err, res.started,
	)
	if res.err != nil {
		t.Fatalf("slow-b1: A spawn error: %v", res.err)
	}
	if res.started != 0 {
		t.Fatalf("slow-b1: A started=%d, want 0", res.started)
	}
	ok := watch.waitUntil(150*time.Second, func(seen, released time.Duration) bool {
		return seen > 0 && released > 0
	})
	seen, released, lockID := watch.snapshot()
	close(stop)
	t.Logf(
		"slow-b1: lock seen=%v at %.1fs lock_id=%s released=%v at %.1fs (after spawn return %.1fs, cleanup after seen %.1fs)",
		seen > 0, seen.Seconds(), lockID, released > 0, released.Seconds(),
		(released - res.elapsed).Seconds(), (released - seen).Seconds(),
	)
	if !ok {
		t.Fatalf("slow-b1: lock not seen and released (seen=%v released=%v)",
			seen > 0, released > 0)
	}
	if seen < res.elapsed {
		t.Fatalf("slow-b1: lock seen at %.1fs before spawn returned at %.1fs, want a late win",
			seen.Seconds(), res.elapsed.Seconds())
	}
	if released-seen > 25*time.Second {
		t.Fatalf("slow-b1: cleanup took %.1fs after the late lock landed, want <= 25s",
			(released - seen).Seconds())
	}

	resB := <-startSlowSpawn(execB, task)
	t.Logf(
		"slow-b1: B spawn after release took %.1fs outcome=%v err=%v started=%d",
		resB.elapsed.Seconds(), resB.outcome, resB.err, resB.started,
	)
	if resB.err != nil {
		t.Fatalf("slow-b1: B spawn error: %v", resB.err)
	}
	if resB.started != 1 {
		t.Fatalf("slow-b1: B started=%d after release, want 1", resB.started)
	}
}

// TestLockRealSlowBSecond is case (b) with a second executor arriving at 62 s,
// after A's spawn returned at 60 s and while git-rest A's third push is still
// in flight. B must be able to take the task and start one Job; A's late push
// must lose and leave B's lock untouched.
func TestLockRealSlowBSecond(t *testing.T) {
	vaultA, vaultB, taskID := slowEnv(t, "LOCK_SLOW_B2")
	execA := newSlowExecutor(t, vaultA)
	execB := newSlowExecutor(t, vaultB)
	clientA := lock.NewClient(vaultA, "", "agent-task-executor")
	task := raceProbeTask(taskID, "build-fix", "acme/slow-b2", "do the work")

	startedAt := time.Now()
	stop := make(chan struct{})
	watch := startSlowWatch(t, clientA, taskID, startedAt, stop)
	resA := <-startSlowSpawn(execA, task)
	t.Logf(
		"slow-b2: A spawn returned after %.1fs outcome=%v err=%v started=%d",
		resA.elapsed.Seconds(), resA.outcome, resA.err, resA.started,
	)
	if resA.err != nil {
		t.Fatalf("slow-b2: A spawn error: %v", resA.err)
	}
	if resA.started != 0 {
		t.Fatalf("slow-b2: A started=%d, want 0", resA.started)
	}

	resB := <-startSlowSpawn(execB, task)
	t.Logf(
		"slow-b2: B spawn at %.1fs took %.1fs outcome=%v err=%v started=%d",
		time.Since(startedAt).Seconds(), resB.elapsed.Seconds(),
		resB.outcome, resB.err, resB.started,
	)
	if resB.err != nil {
		t.Fatalf("slow-b2: B spawn error: %v", resB.err)
	}
	if resB.started != 1 {
		t.Fatalf("slow-b2: B started=%d, want 1", resB.started)
	}
	checkCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	afterB, err := clientA.Check(checkCtx, taskID)
	cancel()
	if err != nil {
		t.Fatalf("slow-b2: check after B: %v", err)
	}
	afterBLockID := ""
	if afterB != nil {
		afterBLockID = afterB.LockID
	}
	t.Logf("slow-b2: lock after B at %.1fs lock_id=%s", time.Since(startedAt).Seconds(), afterBLockID)
	if afterBLockID == "" {
		t.Fatalf("slow-b2: no lock after B started")
	}

	time.Sleep(20 * time.Second)
	checkCtx2, cancel2 := context.WithTimeout(context.Background(), 15*time.Second)
	final, err := clientA.Check(checkCtx2, taskID)
	cancel2()
	if err != nil {
		t.Fatalf("slow-b2: final check: %v", err)
	}
	finalLockID := ""
	if final != nil {
		finalLockID = final.LockID
	}
	close(stop)
	seen, released, _ := watch.snapshot()
	t.Logf(
		"slow-b2: final at %.1fs lock_id=%s (same as after B=%v) A started=%d B started=%d watch seen=%.1fs released=%.1fs",
		time.Since(startedAt).Seconds(), finalLockID, finalLockID == afterBLockID,
		execA.spawner.spawned(), execB.spawner.spawned(),
		seen.Seconds(), released.Seconds(),
	)
	if execA.spawner.spawned() != 0 {
		t.Fatalf("slow-b2: A started a job, want 0")
	}
	if finalLockID != afterBLockID {
		t.Fatalf("slow-b2: lock id changed from %q to %q; A's late push overwrote B's lock",
			afterBLockID, finalLockID)
	}
}

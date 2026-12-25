// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"

	"github.com/bborbe/agent-task-executor/pkg/lock"
)

func raceProbeTask(id, taskType, repo, content string) lib.Task {
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier(id),
		Vault:          "v",
		Frontmatter: lib.TaskFrontmatter{
			"status":    "in_progress",
			"phase":     "execution",
			"assignee":  "claude",
			"stage":     "prod",
			"task_type": taskType,
			"repo":      repo,
		},
		Content: lib.TaskContent(content),
	}
}

type raceProbeExecutor struct {
	handler *taskEventHandler
	spawner *internalLockSpawner
	manager lock.Manager
}

func newRaceProbeExecutor(t *testing.T, vaultURL string) *raceProbeExecutor {
	t.Helper()
	clock := libtime.NewCurrentDateTime()
	manager := lock.NewManager(
		lock.NewClient(vaultURL, "", "agent-task-executor"),
		clock,
		libtime.NewWaiterDuration(),
	)
	spawner := &internalLockSpawner{}
	handler := newInternalLockHandlerWithClock(spawner, manager, clock, vaultURL)
	return &raceProbeExecutor{handler: handler, spawner: spawner, manager: manager}
}

func (e *raceProbeExecutor) spawn(task lib.Task) (spawnOutcome, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	return e.handler.spawnIfNeededClaimed(ctx, task, internalLockConfig(), nil)
}

func raceProbeBoth(t *testing.T, a, b *raceProbeExecutor, taskA, taskB lib.Task) int {
	t.Helper()
	before := a.spawner.spawned() + b.spawner.spawned()
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	var outcomes [2]spawnOutcome
	var errs [2]error
	go func() {
		defer wg.Done()
		<-start
		outcomes[0], errs[0] = a.spawn(taskA)
	}()
	go func() {
		defer wg.Done()
		<-start
		outcomes[1], errs[1] = b.spawn(taskB)
	}()
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("executor %d spawn error: %v", i, err)
		}
	}
	t.Logf("outcomes: A=%d B=%d", outcomes[0], outcomes[1])
	return a.spawner.spawned() + b.spawner.spawned() - before
}

func raceProbeKeys(task lib.Task) ([]string, bool) {
	owner, repo := claimOwnerRepo(task)
	keys, fallback, err := lock.DeriveKeys(
		context.Background(),
		string(task.Frontmatter.TaskType()),
		string(task.TaskIdentifier),
		owner,
		repo,
		string(task.Content),
	)
	if err != nil {
		return []string{"ERR:" + err.Error()}, fallback
	}
	return keys, fallback
}

func TestLockRealRace(t *testing.T) {
	vaultA := os.Getenv("LOCK_RACE_VAULT_A")
	vaultB := os.Getenv("LOCK_RACE_VAULT_B")
	if vaultA == "" || vaultB == "" {
		t.Skip("LOCK_RACE_VAULT_A/B not set; run via hack/lock-race-probe.sh")
	}
	execA := newRaceProbeExecutor(t, vaultA)
	execB := newRaceProbeExecutor(t, vaultB)

	const runs = 20
	for i := 1; i <= runs; i++ {
		taskID := fmt.Sprintf("race-task-%02d", i)
		// A build-fix is repo-keyed, so each run gets its own repo: the two
		// executors then share only this run's task key, and one run's live
		// lock does not block the next run.
		task := raceProbeTask(
			taskID, "build-fix", fmt.Sprintf("acme/task-%02d", i), "do the work",
		)
		started := raceProbeBoth(t, execA, execB, task, task)
		t.Logf("run=%d case=task started=%d", i, started)
		if started != 1 {
			t.Fatalf("run=%d case=task started=%d, want 1", i, started)
		}
	}
	for i := 1; i <= runs; i++ {
		prURL := fmt.Sprintf("review the pull request\nhttps://github.com/acme/app/pull/%d\n", 100+i)
		taskA := raceProbeTask(fmt.Sprintf("race-pr-a-%02d", i), "pr-review", "acme/app", prURL)
		taskB := raceProbeTask(fmt.Sprintf("race-pr-b-%02d", i), "pr-review", "acme/app", prURL)
		keysA, fbA := raceProbeKeys(taskA)
		keysB, fbB := raceProbeKeys(taskB)
		t.Logf("run=%d case=pr keysA=%v fallbackA=%v keysB=%v fallbackB=%v",
			i, keysA, fbA, keysB, fbB)
		started := raceProbeBoth(t, execA, execB, taskA, taskB)
		t.Logf("run=%d case=pr started=%d", i, started)
		if started != 1 {
			t.Fatalf("run=%d case=pr started=%d, want 1", i, started)
		}
	}
}

// TestLockRealOldCounterRepro brings back the old run's setup on purpose: the
// old raceProbeBoth returned the cumulative spawn count and every build-fix
// task shared repo acme/app. It logs both the new-start delta and the old
// cumulative value so the old "started=2" line is explained by the numbers.
func TestLockRealOldCounterRepro(t *testing.T) {
	vaultA := os.Getenv("LOCK_OLD_REPRO_VAULT_A")
	vaultB := os.Getenv("LOCK_OLD_REPRO_VAULT_B")
	if vaultA == "" || vaultB == "" {
		t.Skip("LOCK_OLD_REPRO_VAULT_A/B not set; run via hack/lock-race-probe.sh")
	}
	execA := newRaceProbeExecutor(t, vaultA)
	execB := newRaceProbeExecutor(t, vaultB)
	clientA := lock.NewClient(vaultA, "", "agent-task-executor")

	for i := 1; i <= 2; i++ {
		task := raceProbeTask(
			fmt.Sprintf("old-task-%02d", i), "build-fix", "acme/app", "do the work",
		)
		started := raceProbeBoth(t, execA, execB, task, task)
		cumulative := execA.spawner.spawned() + execB.spawner.spawned()
		t.Logf(
			"old-repro run=%d case=task newStarted=%d cumulative=%d oldWouldLog=%d",
			i, started, cumulative, cumulative,
		)
	}

	prURL := "review the pull request\nhttps://github.com/acme/app/pull/101\n"
	taskA := raceProbeTask("old-pr-a-01", "pr-review", "acme/app", prURL)
	taskB := raceProbeTask("old-pr-b-01", "pr-review", "acme/app", prURL)
	keysA, fbA := raceProbeKeys(taskA)
	keysB, fbB := raceProbeKeys(taskB)
	before := execA.spawner.spawned() + execB.spawner.spawned()
	started := raceProbeBoth(t, execA, execB, taskA, taskB)
	after := execA.spawner.spawned() + execB.spawner.spawned()
	t.Logf(
		"old-repro run=1 case=pr keysA=%v fallbackA=%v keysB=%v fallbackB=%v newStarted=%d cumulativeBefore=%d cumulativeAfter=%d oldWouldLog=%d",
		keysA, fbA, keysB, fbB, started, before, after, after,
	)
	if started != 1 {
		t.Fatalf("old-repro: PR run newStarted=%d, want 1", started)
	}
	if before != 1 || after != 2 {
		t.Fatalf("old-repro: cumulative %d -> %d, want 1 -> 2", before, after)
	}
	for _, taskID := range []string{"old-pr-a-01", "old-pr-b-01"} {
		checkCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		state, err := clientA.Check(checkCtx, taskID)
		cancel()
		if err != nil {
			t.Fatalf("old-repro: check %s: %v", taskID, err)
		}
		lockID := ""
		if state != nil {
			lockID = state.LockID
		}
		t.Logf("old-repro: lock state %s lock_id=%q", taskID, lockID)
	}
}

func TestLockRealSlowPush(t *testing.T) {
	vaultA := os.Getenv("LOCK_RACE_VAULT_A")
	bare := os.Getenv("LOCK_RACE_BARE")
	if vaultA == "" || bare == "" {
		t.Skip("LOCK_RACE_VAULT_A/BARE not set; run via hack/lock-race-probe.sh")
	}
	exec := newRaceProbeExecutor(t, vaultA)
	if err := os.WriteFile(filepath.Join(bare, "slow-marker"), []byte("1"), 0o644); err != nil {
		t.Fatalf("write slow marker: %v", err)
	}
	task := raceProbeTask("race-slow-01", "build-fix", "acme/app", "do the work")
	startedAt := time.Now()
	outcome, err := exec.spawn(task)
	takeDone := time.Since(startedAt)
	t.Logf("slow: spawn returned after %.1fs outcome=%v err=%v started=%d",
		takeDone.Seconds(), outcome, err, exec.spawner.spawned())
	if err != nil {
		t.Fatalf("slow spawn error: %v", err)
	}
	if exec.spawner.spawned() != 0 {
		t.Fatalf("slow: started=%d jobs, want 0", exec.spawner.spawned())
	}
	client := lock.NewClient(vaultA, "", "agent-task-executor")
	seenLockAt := time.Duration(-1)
	releasedAt := time.Duration(-1)
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		checkCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		state, checkErr := client.Check(checkCtx, string(task.TaskIdentifier))
		cancel()
		elapsed := time.Since(startedAt)
		if checkErr == nil && state != nil && state.LockID != "" && seenLockAt < 0 {
			seenLockAt = elapsed
			t.Logf("slow: lock seen at %.1fs lock_id=%s", elapsed.Seconds(), state.LockID)
		}
		if checkErr == nil && state != nil && state.LockID == "" && seenLockAt >= 0 {
			releasedAt = elapsed
			t.Logf("slow: lock released at %.1fs", elapsed.Seconds())
			break
		}
		if checkErr == nil && state != nil && state.LockID == "" && seenLockAt < 0 && elapsed > 50*time.Second {
			t.Logf("slow: lock never seen by %.1fs", elapsed.Seconds())
		}
		time.Sleep(time.Second)
	}
	if seenLockAt >= 0 && releasedAt < 0 {
		t.Fatalf("slow: lock seen at %.1fs but not released within 2m", seenLockAt.Seconds())
	}
	if exec.spawner.spawned() != 0 {
		t.Fatalf("slow: second job started, want 0")
	}
	t.Logf("slow: no job started, lock seen=%v released=%v", seenLockAt >= 0, releasedAt >= 0)
}

// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	stderrors "errors"
	"sync"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// runFailureStore is an in-memory claim.SuccessStore that mirrors the real
// store's outcome rules: a failure supersedes every older success, a later
// success supersedes the failure, and Lookup hides a success no newer than the
// latest failure.
type runFailureStore struct {
	mu             sync.Mutex
	success        map[string]libtime.DateTime
	failure        map[string]libtime.DateTime
	recordFailureN int
	recordFailureE error
}

func newRunFailureStore() *runFailureStore {
	return &runFailureStore{
		success: map[string]libtime.DateTime{},
		failure: map[string]libtime.DateTime{},
	}
}

func (s *runFailureStore) Record(
	_ context.Context,
	taskID string,
	phase string,
	completedAt libtime.DateTime,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.success[taskID+"/"+phase] = completedAt
	if failedAt, ok := s.failure[taskID]; ok && !failedAt.Time().After(completedAt.Time()) {
		delete(s.failure, taskID)
	}
	return nil
}

func (s *runFailureStore) RecordFailure(
	_ context.Context,
	taskID string,
	failedAt libtime.DateTime,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordFailureN++
	if s.recordFailureE != nil {
		return s.recordFailureE
	}
	s.failure[taskID] = failedAt
	for key, at := range s.success {
		if len(key) > len(taskID) && key[:len(taskID)+1] == taskID+"/" &&
			!at.Time().After(failedAt.Time()) {
			delete(s.success, key)
		}
	}
	return nil
}

func (s *runFailureStore) Lookup(
	_ context.Context,
	taskID string,
	phase string,
) (libtime.DateTime, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.success[taskID+"/"+phase]
	if !ok {
		return libtime.DateTime{}, false, nil
	}
	if failedAt, failed := s.failure[taskID]; failed &&
		!at.Time().After(failedAt.Time()) {
		return libtime.DateTime{}, false, nil
	}
	return at, true, nil
}

func (s *runFailureStore) Snapshot(
	context.Context,
) (map[string]map[string]libtime.DateTime, error) {
	return map[string]map[string]libtime.DateTime{}, nil
}

func fencedRunFixture(t *testing.T) (
	*taskEventHandler,
	*parkRecordingPublisher,
	*runFailureStore,
	lib.Task,
	time.Time,
) {
	t.Helper()
	publisher := &parkRecordingPublisher{}
	h, _ := newDecisionHandler(t, 0, nil, publisher)
	now := h.currentDateTime.Now().Time()
	taskID := lib.TaskIdentifier("task-fenced")
	task := lib.Task{
		TaskIdentifier: taskID,
		Frontmatter: lib.TaskFrontmatter{
			"phase":              "execution",
			"status":             "in_progress",
			"assignee":           "claude",
			"current_job":        "job-fenced",
			"job_started_at":     now.Add(-30 * time.Minute).UTC().Format(time.RFC3339),
			"last_result_status": string(lib.AgentStatusDone),
		},
	}
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{taskID: task}}
	store := newRunFailureStore()
	// An older successful run at the same phase, before this run started.
	store.success["task-fenced/execution"] = libtime.DateTime(now.Add(-2 * time.Hour))
	h.successRecordStore = store
	h.taskStore.MarkSucceeded(taskID, "execution", now.Add(-2*time.Hour))
	return h, publisher, store, task, now
}

// TestRecordRunFailureRecordsFailedRunAndDoesNotRepublishOlderSuccess is SC4:
// the fenced run leaves a failed record for that run and the older success is
// not republished as its result.
func TestRecordRunFailureRecordsFailedRunAndDoesNotRepublishOlderSuccess(t *testing.T) {
	h, publisher, store, task, now := fencedRunFixture(t)
	ctx := context.Background()

	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("RecordRunFailure returned %v; want nil", err)
	}

	store.mu.Lock()
	failedAt, failed := store.failure[string(task.TaskIdentifier)]
	store.mu.Unlock()
	if !failed {
		t.Fatal("no failure record was written for the fenced run")
	}
	if failedAt.Time().Before(now.Add(-time.Second)) {
		t.Fatalf("failure record time %v is older than the fence", failedAt.Time())
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf("run failure publishes = %d; want 1", len(publisher.runFailures))
	}
	got := publisher.runFailures[0]
	if got.taskID != task.TaskIdentifier ||
		got.jobName != "job-fenced" ||
		got.reason != claim.RunFailureReasonFenced {
		t.Fatalf("published run failure = %+v; want task/job/reason of the fenced run", got)
	}
	if _, ok := h.taskStore.LastSucceeded(task.TaskIdentifier); ok {
		t.Fatal("in-memory success record still present after the fence")
	}
	if h.parkSucceededWithoutPhaseMove(ctx, task) {
		t.Fatal("parkSucceededWithoutPhaseMove = true; want false after a fenced run")
	}
	if len(publisher.parkedSucceeded) != 0 {
		t.Fatalf(
			"parked_succeeded publishes = %d; want 0 for a run that produced no result",
			len(publisher.parkedSucceeded),
		)
	}
}

func TestRecordRunFailureReturnsErrorWhenStoreWriteFails(t *testing.T) {
	h, publisher, store, task, _ := fencedRunFixture(t)
	store.recordFailureE = stderrors.New("git-rest unavailable")

	err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	)
	if err == nil {
		t.Fatal("RecordRunFailure = nil; want error so the lease manager retries")
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf("run failure publishes = %d; want 1", len(publisher.runFailures))
	}
}

func TestRecordRunFailureReturnsErrorWhenPublishFails(t *testing.T) {
	h, publisher, _, task, _ := fencedRunFixture(t)
	publisher.failRunFailure = true

	err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	)
	if err == nil {
		t.Fatal("RecordRunFailure = nil; want error so the lease manager retries")
	}
}

func TestRecordRunFailureSkipsARunThatAlreadySucceeded(t *testing.T) {
	h, publisher, store, task, now := fencedRunFixture(t)
	// This run's own success landed after it started.
	store.mu.Lock()
	store.success["task-fenced/execution"] = libtime.DateTime(now.Add(-10 * time.Minute))
	store.mu.Unlock()
	task.Frontmatter["job_started_at"] = now.Add(-time.Hour).UTC().Format(time.RFC3339)

	if err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("RecordRunFailure returned %v; want nil", err)
	}
	store.mu.Lock()
	calls := store.recordFailureN
	store.mu.Unlock()
	if calls != 0 {
		t.Fatalf("RecordFailure calls = %d; want 0 for a run that already succeeded", calls)
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf("run failure publishes = %d; want 0", len(publisher.runFailures))
	}
}

func TestRecordRunFailureRecordsFailureWhenTaskMissingFromView(t *testing.T) {
	h, publisher, store, _, _ := fencedRunFixture(t)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{}}

	if err := h.RecordRunFailure(
		context.Background(),
		"task-fenced",
		claim.RunFailureReasonClaimLost,
	); err != nil {
		t.Fatalf("RecordRunFailure returned %v; want nil", err)
	}
	store.mu.Lock()
	_, failed := store.failure["task-fenced"]
	store.mu.Unlock()
	if !failed {
		t.Fatal("no failure record written when the task was missing from the view")
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf("run failure publishes = %d; want 0 without a task page", len(publisher.runFailures))
	}
}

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
	lookupE        error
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
	if s.lookupE != nil {
		return libtime.DateTime{}, false, s.lookupE
	}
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

func (s *runFailureStore) Latest(
	_ context.Context,
	taskID string,
) (string, libtime.DateTime, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lookupE != nil {
		return "", libtime.DateTime{}, false, s.lookupE
	}
	var latestPhase string
	var latest libtime.DateTime
	found := false
	prefix := taskID + "/"
	for key, at := range s.success {
		if len(key) <= len(prefix) || key[:len(prefix)] != prefix {
			continue
		}
		if !found || at.Time().After(latest.Time()) {
			latestPhase = key[len(prefix):]
			latest = at
			found = true
		}
	}
	if !found {
		return "", libtime.DateTime{}, false, nil
	}
	if failedAt, failed := s.failure[taskID]; failed &&
		!latest.Time().After(failedAt.Time()) {
		return "", libtime.DateTime{}, false, nil
	}
	return latestPhase, latest, true, nil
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

// TestRecordRunFailureSkipsSuccessAtSpawnPhaseAfterTaskAdvanced pins the spawn
// phase lookup: a run that succeeded and moved the task to the next phase must
// not be replaced by a failure record. trigger_scope ("phase:ref") still names
// the spawn phase after the task advanced.
func TestRecordRunFailureSkipsSuccessAtSpawnPhaseAfterTaskAdvanced(t *testing.T) {
	h, publisher, store, task, now := fencedRunFixture(t)
	task.Frontmatter["phase"] = "ai_review"
	task.Frontmatter["trigger_scope"] = "execution:"
	task.Frontmatter["job_started_at"] = now.Add(-time.Hour).UTC().Format(time.RFC3339)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{
		task.TaskIdentifier: task,
	}}
	// The success was recorded at the phase the Job was spawned for.
	store.mu.Lock()
	store.success = map[string]libtime.DateTime{
		"task-fenced/execution": libtime.DateTime(now.Add(-10 * time.Minute)),
	}
	store.mu.Unlock()
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-10*time.Minute))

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
		t.Fatalf(
			"RecordFailure calls = %d; want 0 for a run that succeeded at its spawn phase",
			calls,
		)
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf("run failure publishes = %d; want 0", len(publisher.runFailures))
	}
}

// TestRecordRunFailureLookupErrorKeepsRealSuccessAfterRecovery pins the failure
// direction: a failed success lookup is not evidence that the run produced no
// result, so nothing is written and the error is returned for a later retry. On
// retry after the store recovers, a real success still skips the failure.
func TestRecordRunFailureLookupErrorKeepsRealSuccessAfterRecovery(t *testing.T) {
	h, publisher, store, task, now := fencedRunFixture(t)
	task.Frontmatter["trigger_scope"] = "execution:"
	task.Frontmatter["job_started_at"] = now.Add(-time.Hour).UTC().Format(time.RFC3339)
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{
		task.TaskIdentifier: task,
	}}
	store.mu.Lock()
	store.success["task-fenced/execution"] = libtime.DateTime(now.Add(-10 * time.Minute))
	store.lookupE = stderrors.New("git-rest unavailable")
	store.mu.Unlock()
	h.taskStore.MarkSucceeded(task.TaskIdentifier, "execution", now.Add(-10*time.Minute))

	if err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err == nil {
		t.Fatal("RecordRunFailure = nil; want error on a failed success lookup")
	}
	store.mu.Lock()
	calls, failed := store.recordFailureN, store.failure["task-fenced"]
	store.mu.Unlock()
	if calls != 0 || !failed.Time().IsZero() {
		t.Fatalf("failure writes = %d; want 0 when the success lookup failed", calls)
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf("run failure publishes = %d; want 0", len(publisher.runFailures))
	}
	if _, ok := h.taskStore.LastSucceeded(task.TaskIdentifier); !ok {
		t.Fatal("this run's own in-memory success was cleared on a failed lookup")
	}

	store.mu.Lock()
	store.lookupE = nil
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("retry returned %v; want nil", err)
	}
	store.mu.Lock()
	calls = store.recordFailureN
	store.mu.Unlock()
	if calls != 0 {
		t.Fatalf("RecordFailure calls after recovery = %d; want 0 for a real success", calls)
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf("run failure publishes after recovery = %d; want 0", len(publisher.runFailures))
	}
}

// TestRecordRunFailureLookupErrorSupersedesOlderSuccessAfterRecovery pins the
// other half: an older success is still superseded once the lookup recovers,
// and the stale in-memory success is cleared while the lookup fails so the pod
// cannot republish it.
func TestRecordRunFailureLookupErrorSupersedesOlderSuccessAfterRecovery(t *testing.T) {
	h, publisher, store, task, _ := fencedRunFixture(t)
	store.mu.Lock()
	store.lookupE = stderrors.New("git-rest unavailable")
	store.mu.Unlock()

	if err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err == nil {
		t.Fatal("RecordRunFailure = nil; want error on a failed success lookup")
	}
	store.mu.Lock()
	calls := store.recordFailureN
	store.mu.Unlock()
	if calls != 0 {
		t.Fatalf("failure writes = %d; want 0 when the success lookup failed", calls)
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf("run failure publishes = %d; want 0", len(publisher.runFailures))
	}
	if _, ok := h.taskStore.LastSucceeded(task.TaskIdentifier); ok {
		t.Fatal("stale in-memory success kept while the shared lookup failed")
	}

	store.mu.Lock()
	store.lookupE = nil
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		context.Background(),
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("retry returned %v; want nil", err)
	}
	store.mu.Lock()
	calls, failed := store.recordFailureN, store.failure["task-fenced"]
	store.mu.Unlock()
	if calls != 1 || failed.Time().IsZero() {
		t.Fatalf("failure writes after recovery = %d; want 1", calls)
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf("run failure publishes after recovery = %d; want 1", len(publisher.runFailures))
	}
}

// TestRecordRunFailurePublishesThePageOnceWhileTheStoreFails pins the retry
// shape: the lease manager retries while the record has not landed, and each
// retry must not republish the task page. Once the record lands, a later
// failure of the same task publishes its own page.
func TestRecordRunFailurePublishesThePageOnceWhileTheStoreFails(t *testing.T) {
	h, publisher, store, task, _ := fencedRunFixture(t)
	store.recordFailureE = stderrors.New("git-rest unavailable")
	ctx := context.Background()

	for attempt := 1; attempt <= 3; attempt++ {
		if err := h.RecordRunFailure(
			ctx,
			string(task.TaskIdentifier),
			claim.RunFailureReasonFenced,
		); err == nil {
			t.Fatalf(
				"attempt %d: RecordRunFailure = nil; want error so the lease manager retries",
				attempt,
			)
		}
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf(
			"run failure publishes while the store fails = %d; want 1 (published once, not per retry)",
			len(publisher.runFailures),
		)
	}

	store.mu.Lock()
	store.recordFailureE = nil
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("retry after recovery returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf(
			"run failure publishes after the record landed = %d; want still 1",
			len(publisher.runFailures),
		)
	}
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("later failure returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 2 {
		t.Fatalf(
			"run failure publishes for a later failure = %d; want 2",
			len(publisher.runFailures),
		)
	}
}

// TestRecordRunFailureClearsThePublishMarkerOnTheSkipPath pins the marker
// cleanup: a failure whose page was published but whose record did not land
// must not suppress a later failure of the same task and reason when the retry
// takes the skip path because the run recorded a success meanwhile.
func TestRecordRunFailureClearsThePublishMarkerOnTheSkipPath(t *testing.T) {
	h, publisher, store, task, now := fencedRunFixture(t)
	store.recordFailureE = stderrors.New("git-rest unavailable")
	ctx := context.Background()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err == nil {
		t.Fatal("RecordRunFailure = nil; want error so the lease manager retries")
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf("run failure publishes = %d; want 1", len(publisher.runFailures))
	}
	// This run's success lands; the retry takes the skip path.
	store.mu.Lock()
	store.success["task-fenced/execution"] = libtime.DateTime(now.Add(time.Minute))
	store.recordFailureE = nil
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("retry returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf(
			"run failure publishes after the skip path = %d; want 1",
			len(publisher.runFailures),
		)
	}
	// A later failure of the same task and reason publishes its own page.
	store.mu.Lock()
	store.success = map[string]libtime.DateTime{}
	store.failure = map[string]libtime.DateTime{}
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("later failure returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 2 {
		t.Fatalf(
			"run failure publishes for a later failure = %d; want 2",
			len(publisher.runFailures),
		)
	}
}

// TestRecordRunFailureClearsThePublishMarkerWhenTheTaskLeavesTheView pins the
// other early return: the retry finds the task gone from the view, the record
// lands with no page to publish, and the marker must not suppress a later
// failure of the same task and reason.
func TestRecordRunFailureClearsThePublishMarkerWhenTheTaskLeavesTheView(t *testing.T) {
	h, publisher, store, task, _ := fencedRunFixture(t)
	store.recordFailureE = stderrors.New("git-rest unavailable")
	ctx := context.Background()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err == nil {
		t.Fatal("RecordRunFailure = nil; want error so the lease manager retries")
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf("run failure publishes = %d; want 1", len(publisher.runFailures))
	}
	// The task leaves the view before the retry.
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{}}
	store.mu.Lock()
	store.recordFailureE = nil
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("retry returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf(
			"run failure publishes after the missing-task retry = %d; want 1",
			len(publisher.runFailures),
		)
	}
	// A later failure of the same task and reason publishes its own page.
	h.view = &fakeTaskView{tasks: map[lib.TaskIdentifier]lib.Task{
		task.TaskIdentifier: task,
	}}
	store.mu.Lock()
	store.success = map[string]libtime.DateTime{}
	store.failure = map[string]libtime.DateTime{}
	store.mu.Unlock()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("later failure returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 2 {
		t.Fatalf(
			"run failure publishes for a later failure = %d; want 2",
			len(publisher.runFailures),
		)
	}
}

// TestRecordRunFailureRetriesAPublishThatFailed pins the publish retry: a
// failed page write is retried on the next call, published once when it lands,
// and a later failure of the same task publishes its own page.
func TestRecordRunFailureRetriesAPublishThatFailed(t *testing.T) {
	h, publisher, _, task, _ := fencedRunFixture(t)
	publisher.failRunFailure = true
	ctx := context.Background()
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err == nil {
		t.Fatal("RecordRunFailure = nil; want error on a failed publish")
	}
	if len(publisher.runFailures) != 0 {
		t.Fatalf(
			"run failure publishes = %d; want 0 when the publish failed",
			len(publisher.runFailures),
		)
	}
	publisher.failRunFailure = false
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("retry returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 1 {
		t.Fatalf("run failure publishes after the retry = %d; want 1", len(publisher.runFailures))
	}
	if err := h.RecordRunFailure(
		ctx,
		string(task.TaskIdentifier),
		claim.RunFailureReasonFenced,
	); err != nil {
		t.Fatalf("later failure returned %v; want nil", err)
	}
	if len(publisher.runFailures) != 2 {
		t.Fatalf(
			"run failure publishes for a later failure = %d; want 2",
			len(publisher.runFailures),
		)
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
		t.Fatalf(
			"run failure publishes = %d; want 0 without a task page",
			len(publisher.runFailures),
		)
	}
}

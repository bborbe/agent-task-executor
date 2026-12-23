// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func testJob(namespace, name, marker string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			Labels:    map[string]string{"marker": marker},
		},
	}
}

func TestJobEndQueueMergesRepeatedEventsForAWaitingKey(t *testing.T) {
	q := newJobEndQueue()
	key := JobEndKey{Namespace: "ns", Name: "job-1"}
	q.enqueue(testJob("ns", "job-1", "first"))
	q.enqueue(testJob("ns", "job-1", "second"))

	if got := q.length(); got != 1 {
		t.Fatalf("queue length = %d, want 1 after two events for one waiting key", got)
	}
	gotKey, job, ok := q.next(context.Background())
	if !ok {
		t.Fatal("next returned no key")
	}
	if gotKey != key {
		t.Fatalf("next key = %v, want %v", gotKey, key)
	}
	if job.Labels["marker"] != "second" {
		t.Fatalf("next job marker = %q, want the newest event %q", job.Labels["marker"], "second")
	}
}

func TestJobEndQueueNeverHandsOneKeyToTwoWorkersAtOnce(t *testing.T) {
	q := newJobEndQueue()
	key := JobEndKey{Namespace: "ns", Name: "job-1"}
	q.enqueue(testJob("ns", "job-1", "first"))
	if _, _, ok := q.next(context.Background()); !ok {
		t.Fatal("first next returned no key")
	}

	// The same key arrives again while in flight: it must not be handed out
	// until the in-flight pass completes.
	q.enqueue(testJob("ns", "job-1", "second"))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, _, ok := q.next(ctx); ok {
		t.Fatal("next handed out a key that was already in flight")
	}

	q.complete(key, testJob("ns", "job-1", "first"), nil, time.Time{})
	gotKey, job, ok := q.next(context.Background())
	if !ok || gotKey != key {
		t.Fatalf("next after complete = (%v, %v), want %v", gotKey, ok, key)
	}
	if job.Labels["marker"] != "second" {
		t.Fatalf("re-queued job marker = %q, want %q", job.Labels["marker"], "second")
	}
}

func TestJobEndQueueRetriesAFailedPassWithGrowingDelayUntilTheDeadline(t *testing.T) {
	oldBase, oldMax := jobEndRetryBaseDelay, jobEndRetryMaxDelay
	jobEndRetryBaseDelay = 1 * time.Second
	jobEndRetryMaxDelay = 10 * time.Second
	defer func() {
		jobEndRetryBaseDelay, jobEndRetryMaxDelay = oldBase, oldMax
	}()

	clock := &endTestClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	q := newJobEndQueue()
	q.now = clock.NowTime
	key := JobEndKey{Namespace: "ns", Name: "job-1"}
	q.enqueue(testJob("ns", "job-1", "x"))
	deadline := clock.now.Add(jobEndRetryWindow)

	attempts := 0
	exhausted := false
	for !exhausted && attempts < 10000 {
		gotKey, job, ok := q.next(context.Background())
		if !ok {
			t.Fatal("next returned no key while retries were due")
		}
		if gotKey != key {
			t.Fatalf("next key = %v, want %v", gotKey, key)
		}
		attempts++
		exhausted = q.complete(key, job, errors.New("boom"), deadline)
		if !exhausted {
			// Advance the clock past the next due time so the retry is due now.
			q.mu.Lock()
			due := q.due[key]
			q.mu.Unlock()
			if due.After(clock.now) {
				clock.advance(due.Sub(clock.now))
			}
		}
	}
	if !exhausted {
		t.Fatalf("queue never dropped the key at the retry window (attempts=%d)", attempts)
	}
	if attempts < 2 {
		t.Fatalf("attempts = %d, want retries before the window ended", attempts)
	}
	if q.pending(key) {
		t.Fatal("key still pending after the retry window")
	}
}

// endTestClock is a manually advanced clock implementing
// libtime.CurrentDateTimeGetter.
type endTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *endTestClock) Now() libtime.DateTime {
	c.mu.Lock()
	defer c.mu.Unlock()
	return libtime.DateTime(c.now)
}

func (c *endTestClock) NowTime() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *endTestClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// endFlakyReleaser fails the success record while failing is set and records
// each successful write.
type endFlakyReleaser struct {
	mu       sync.Mutex
	failing  bool
	attempts int
	recorded []lib.TaskIdentifier
}

func (r *endFlakyReleaser) ReleaseTaskClaim(context.Context, lib.TaskIdentifier) {}

func (r *endFlakyReleaser) ReleaseTaskClaimAfterSuccess(
	_ context.Context,
	taskID lib.TaskIdentifier,
	_ string,
	_ time.Time,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts++
	if r.failing {
		return errors.New("record success: store down")
	}
	r.recorded = append(r.recorded, taskID)
	return nil
}

func (r *endFlakyReleaser) setFailing(v bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failing = v
}

func (r *endFlakyReleaser) counts() (attempts int, recorded int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts, len(r.recorded)
}

func TestJobEndRetriesAFailedSuccessRecordUntilTheStoreRecovers(t *testing.T) {
	oldBase, oldMax := jobEndRetryBaseDelay, jobEndRetryMaxDelay
	jobEndRetryBaseDelay = time.Millisecond
	jobEndRetryMaxDelay = 2 * time.Millisecond
	defer func() {
		jobEndRetryBaseDelay, jobEndRetryMaxDelay = oldBase, oldMax
	}()

	clock := &endTestClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	releaser := &endFlakyReleaser{failing: true}
	watcher, ok := NewJobWatcher(
		fake.NewClientset(),
		"test-ns",
		NewEventHandlerConfig(),
		NewTaskStore(),
		nil,
		releaser,
		clock,
	).(*jobWatcher)
	if !ok {
		t.Fatal("NewJobWatcher did not return a *jobWatcher")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go watcher.runJobEndWorker(ctx)

	completedAt := clock.now.Add(-10 * time.Second)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-flaky",
			Namespace: "test-ns",
			Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": "task-flaky"},
		},
		Status: batchv1.JobStatus{
			CompletionTime: &metav1.Time{Time: completedAt},
			Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	watcher.EnqueueJobEnd(job)

	// The store fails for 10 minutes (20 steps of 30 s), then recovers.
	for i := 0; i < 20; i++ {
		time.Sleep(10 * time.Millisecond)
		clock.advance(30 * time.Second)
	}
	attempts, recorded := releaser.counts()
	if attempts < 2 {
		t.Fatalf("attempts = %d, want repeated retries while the store failed", attempts)
	}
	if recorded != 0 {
		t.Fatalf("recorded = %d while the store was failing, want 0", recorded)
	}

	releaser.setFailing(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, recorded = releaser.counts(); recorded >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if _, recorded = releaser.counts(); recorded != 1 {
		t.Fatalf("record written %d times after the store recovered, want 1", recorded)
	}
}

func TestJobEndQueueDeliversDifferentKeysInParallel(t *testing.T) {
	q := newJobEndQueue()
	for i := 0; i < 4; i++ {
		q.enqueue(testJob("ns", "job-"+string(rune('a'+i)), "x"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	seen := map[JobEndKey]bool{}
	var mu sync.Mutex
	for i := 0; i < 4; i++ {
		key, _, ok := q.next(ctx)
		if !ok {
			t.Fatalf("next %d returned no key", i)
		}
		mu.Lock()
		seen[key] = true
		mu.Unlock()
	}
	if len(seen) != 4 {
		t.Fatalf("distinct keys handed out = %d, want 4", len(seen))
	}
}

func TestJobEndQueueForgetDropsAKey(t *testing.T) {
	q := newJobEndQueue()
	key := JobEndKey{Namespace: "ns", Name: "job-1"}
	q.enqueue(testJob("ns", "job-1", "x"))
	q.forget(key)
	if q.pending(key) {
		t.Fatal("key still pending after forget")
	}
	if q.length() != 0 {
		t.Fatalf("queue length = %d after forget, want 0", q.length())
	}
}

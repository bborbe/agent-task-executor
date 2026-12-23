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

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	q.complete(key, testJob("ns", "job-1", "first"), nil)
	gotKey, job, ok := q.next(context.Background())
	if !ok || gotKey != key {
		t.Fatalf("next after complete = (%v, %v), want %v", gotKey, ok, key)
	}
	if job.Labels["marker"] != "second" {
		t.Fatalf("re-queued job marker = %q, want %q", job.Labels["marker"], "second")
	}
}

func TestJobEndQueueRetriesAFailedPassWithGrowingDelayAndALimit(t *testing.T) {
	oldBase, oldMax := jobEndRetryBaseDelay, jobEndRetryMaxDelay
	jobEndRetryBaseDelay = 5 * time.Millisecond
	jobEndRetryMaxDelay = 20 * time.Millisecond
	defer func() {
		jobEndRetryBaseDelay, jobEndRetryMaxDelay = oldBase, oldMax
	}()

	q := newJobEndQueue()
	key := JobEndKey{Namespace: "ns", Name: "job-1"}
	q.enqueue(testJob("ns", "job-1", "x"))

	attempts := 0
	deadline := time.Now().Add(2 * time.Second)
	for attempts < jobEndMaxAttempts && time.Now().Before(deadline) {
		gotKey, job, ok := q.next(context.Background())
		if !ok {
			t.Fatal("next returned no key while retries were due")
		}
		if gotKey != key {
			t.Fatalf("next key = %v, want %v", gotKey, key)
		}
		attempts++
		exhausted := q.complete(key, job, errors.New("boom"))
		if exhausted && attempts < jobEndMaxAttempts {
			t.Fatalf(
				"queue dropped the key after %d attempts, want %d",
				attempts,
				jobEndMaxAttempts,
			)
		}
	}
	if attempts != jobEndMaxAttempts {
		t.Fatalf("attempts = %d, want %d", attempts, jobEndMaxAttempts)
	}
	if q.pending(key) {
		t.Fatal("key still pending after the retry limit")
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

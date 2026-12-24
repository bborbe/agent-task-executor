// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"errors"
	"sync"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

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

func (r *endFlakyReleaser) ReleaseTaskLock(
	context.Context,
	lib.TaskIdentifier,
	string,
	time.Time,
	string,
	string,
	bool,
	time.Time,
) error {
	return nil
}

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

var _ = Describe("jobEndQueue", func() {
	testJob := func(namespace, name, marker string) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       namespace,
				Name:            name,
				ResourceVersion: marker,
				Labels:          map[string]string{"marker": marker},
			},
		}
	}
	keyOf := func(name string) JobEndKey {
		return JobEndKey{Namespace: "ns", Name: name}
	}

	It("merges repeated events for a waiting key into the newest Job", func() {
		q := newJobEndQueue()
		key := keyOf("job-1")
		q.enqueue(testJob("ns", "job-1", "first"))
		q.enqueue(testJob("ns", "job-1", "second"))

		Expect(q.length()).To(Equal(1))
		gotKey, job, ok := q.next(context.Background())
		Expect(ok).To(BeTrue())
		Expect(gotKey).To(Equal(key))
		Expect(job.Labels["marker"]).To(Equal("second"))
	})

	It("never hands one key to two workers at once and re-queues a different state", func() {
		q := newJobEndQueue()
		key := keyOf("job-1")
		q.enqueue(testJob("ns", "job-1", "first"))
		_, _, ok := q.next(context.Background())
		Expect(ok).To(BeTrue())

		// The same key arrives again while in flight: it must not be handed out
		// until the in-flight pass completes.
		q.enqueue(testJob("ns", "job-1", "second"))
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, _, ok = q.next(ctx)
		Expect(ok).To(BeFalse())

		Expect(q.complete(key, testJob("ns", "job-1", "first"), nil, time.Time{})).
			To(Equal(jobEndCompleted))
		gotKey, job, ok := q.next(context.Background())
		Expect(ok).To(BeTrue())
		Expect(gotKey).To(Equal(key))
		Expect(job.Labels["marker"]).To(Equal("second"))
	})

	It("ignores a re-delivery of the same Job while the key is in flight", func() {
		q := newJobEndQueue()
		key := keyOf("job-1")
		succeeded := func(resourceVersion string) *batchv1.Job {
			job := testJob("ns", "job-1", resourceVersion)
			job.Status.Conditions = []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}}
			return job
		}
		q.enqueue(succeeded("42"))
		_, _, ok := q.next(context.Background())
		Expect(ok).To(BeTrue())

		q.enqueue(succeeded("42"))
		Expect(q.complete(key, succeeded("42"), nil, time.Time{})).
			To(Equal(jobEndCompleted))
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, _, ok = q.next(ctx)
		Expect(ok).To(BeFalse(), "a same-state re-delivery must not be handled a second time")
	})

	It("does not resurrect a Job deleted while its pass was in flight", func() {
		q := newJobEndQueue()
		key := keyOf("job-1")
		job := testJob("ns", "job-1", "first")
		q.enqueue(job)
		_, _, ok := q.next(context.Background())
		Expect(ok).To(BeTrue())

		q.forget(key)
		Expect(q.complete(key, job, errors.New("boom"), time.Time{})).
			To(Equal(jobEndForgotten))
		Expect(q.pending(key)).To(BeFalse())
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, _, ok = q.next(ctx)
		Expect(ok).To(BeFalse())
	})

	It("retries a failed pass with growing delay until the deadline, then drops it", func() {
		oldBase, oldMax := jobEndRetryBaseDelay, jobEndRetryMaxDelay
		jobEndRetryBaseDelay = 1 * time.Second
		jobEndRetryMaxDelay = 10 * time.Second
		defer func() {
			jobEndRetryBaseDelay, jobEndRetryMaxDelay = oldBase, oldMax
		}()

		clock := &endTestClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
		q := newJobEndQueue()
		q.now = clock.NowTime
		key := keyOf("job-1")
		q.enqueue(testJob("ns", "job-1", "x"))
		deadline := clock.now.Add(jobEndRetryWindow)

		attempts := 0
		outcome := jobEndRetrying
		for outcome == jobEndRetrying && attempts < 10000 {
			gotKey, job, ok := q.next(context.Background())
			Expect(ok).To(BeTrue())
			Expect(gotKey).To(Equal(key))
			attempts++
			outcome = q.complete(key, job, errors.New("boom"), deadline)
			if outcome == jobEndRetrying {
				// Advance the clock past the next due time so the retry is due now.
				q.mu.Lock()
				due := q.due[key]
				q.mu.Unlock()
				if due.After(clock.now) {
					clock.advance(due.Sub(clock.now))
				}
			}
		}
		Expect(outcome).To(Equal(jobEndDropped))
		Expect(attempts).To(BeNumerically(">=", 2))
		Expect(q.pending(key)).To(BeFalse())
	})

	It("retries a failed success record until the store recovers, then writes it once", func() {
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
		Expect(ok).To(BeTrue())

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		workerDone := make(chan struct{})
		go func() {
			defer close(workerDone)
			_ = watcher.runJobEndWorker(ctx)
		}()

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
		Expect(attempts).To(BeNumerically(">=", 2))
		Expect(recorded).To(Equal(0))

		releaser.setFailing(false)
		Eventually(func() int {
			_, n := releaser.counts()
			return n
		}, 2*time.Second, 5*time.Millisecond).Should(Equal(1))
		time.Sleep(20 * time.Millisecond)
		_, recorded = releaser.counts()
		Expect(recorded).To(Equal(1))
	})

	It("delivers different keys in parallel", func() {
		q := newJobEndQueue()
		for i := 0; i < 4; i++ {
			q.enqueue(testJob("ns", "job-"+string(rune('a'+i)), "x"))
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		seen := map[JobEndKey]bool{}
		for i := 0; i < 4; i++ {
			key, _, ok := q.next(ctx)
			Expect(ok).To(BeTrue())
			seen[key] = true
		}
		Expect(seen).To(HaveLen(4))
	})

	It("forget drops a key", func() {
		q := newJobEndQueue()
		key := keyOf("job-1")
		q.enqueue(testJob("ns", "job-1", "x"))
		q.forget(key)
		Expect(q.pending(key)).To(BeFalse())
		Expect(q.length()).To(Equal(0))
	})
})

// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// DefaultJobEndWorkers is the default number of workers that handle finished
// Jobs off the informer callback goroutine.
const DefaultJobEndWorkers = 4

// Package-level variables rather than constants so tests can shorten the
// retry schedule without waiting minutes.
var (
	jobEndRetryBaseDelay = 2 * time.Second
	jobEndRetryMaxDelay  = 30 * time.Second
)

// jobEndRetryWindow is how long a failed job-end pass is retried: as long as
// the success hold on the claim protects the task (claim.SuccessGracePeriod,
// 900 s). Past it the claim hold has expired and the task is no longer
// protected, so the key is dropped with an error log and the dropped metric.
const jobEndRetryWindow = claim.SuccessGracePeriod

// JobEndKey identifies one Job in the job-end work queue.
type JobEndKey struct {
	Namespace string
	Name      string
}

// JobEndKeyOf returns the queue key of job.
func JobEndKeyOf(job *batchv1.Job) JobEndKey {
	return JobEndKey{Namespace: job.Namespace, Name: job.Name}
}

// jobEndOutcome is the result of one handling pass reported back to the queue.
type jobEndOutcome int

const (
	// jobEndCompleted: the pass succeeded; the key is done.
	jobEndCompleted jobEndOutcome = iota
	// jobEndRetrying: the pass failed and the key was re-queued after a delay.
	jobEndRetrying
	// jobEndDropped: the pass failed and the retry window is spent; the key is
	// gone.
	jobEndDropped
	// jobEndForgotten: the Job was deleted while the pass was in flight; the
	// key is gone and must not be re-queued.
	jobEndForgotten
)

// jobEndQueue is a coalescing, per-key work queue for finished Jobs.
//
// The informer callback only enqueues a Job's key and returns at once; workers
// take one key each and handle different Jobs in parallel. A key is never
// handed to two workers at once, repeated events for a waiting key are merged
// into one entry (the newest Job object wins), a re-delivery of the same
// terminal state while the key is in flight is ignored, and an event that
// arrives while the key is in flight with a different state is queued again for
// one more pass once the worker finishes. A failed pass is retried after a
// growing delay (2 s doubling to 30 s) until the deadline (completion +
// jobEndRetryWindow), without holding a worker for the delay; a Job deleted
// while its pass is in flight is forgotten and never re-queued.
type jobEndQueue struct {
	mu        sync.Mutex
	waiting   map[JobEndKey]*batchv1.Job
	order     []JobEndKey
	inflight  map[JobEndKey]*batchv1.Job
	again     map[JobEndKey]*batchv1.Job
	forgotten map[JobEndKey]bool
	due       map[JobEndKey]time.Time
	attempts  map[JobEndKey]int
	// wake is closed and replaced on every signal, so a burst wakes every idle
	// worker instead of at most one.
	wake chan struct{}
	now  func() time.Time
}

func newJobEndQueue() *jobEndQueue {
	return &jobEndQueue{
		waiting:   map[JobEndKey]*batchv1.Job{},
		inflight:  map[JobEndKey]*batchv1.Job{},
		again:     map[JobEndKey]*batchv1.Job{},
		forgotten: map[JobEndKey]bool{},
		due:       map[JobEndKey]time.Time{},
		attempts:  map[JobEndKey]int{},
		wake:      make(chan struct{}),
		now:       time.Now,
	}
}

// signal wakes every worker waiting in next by closing the current wake
// channel and replacing it. The caller must not hold q.mu.
func (q *jobEndQueue) signal() {
	q.mu.Lock()
	close(q.wake)
	q.wake = make(chan struct{})
	q.mu.Unlock()
}

// enqueue adds job's key to the queue, or merges it into the entry already
// waiting. A key in flight ignores a re-delivery of the same terminal state and
// is otherwise remembered for one more pass when the worker finishes.
func (q *jobEndQueue) enqueue(job *batchv1.Job) {
	if job == nil || job.Name == "" {
		return
	}
	key := JobEndKeyOf(job)
	q.mu.Lock()
	if inflight, ok := q.inflight[key]; ok {
		// A re-delivery of the same Job object (same terminal state and same
		// resourceVersion) is ignored; a newer object is queued for one more
		// pass when the worker finishes.
		if jobEndTerminalState(inflight) != jobEndTerminalState(job) ||
			inflight.ResourceVersion != job.ResourceVersion {
			q.again[key] = job
		}
		q.mu.Unlock()
		return
	}
	if _, ok := q.waiting[key]; !ok {
		q.order = append(q.order, key)
	}
	q.waiting[key] = job
	q.mu.Unlock()
	q.signal()
}

// next blocks until a waiting key is due and returns it, marked in flight.
// ok is false when ctx is done.
func (q *jobEndQueue) next(ctx context.Context) (JobEndKey, *batchv1.Job, bool) {
	for {
		if ctx.Err() != nil {
			return JobEndKey{}, nil, false
		}
		now := q.now()
		q.mu.Lock()
		key, job, wait, wake := q.takeReadyLocked(now)
		q.mu.Unlock()
		if job != nil {
			return key, job, true
		}
		var timer *time.Timer
		var timerC <-chan time.Time
		if wait > 0 {
			timer = time.NewTimer(wait)
			timerC = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return JobEndKey{}, nil, false
		case <-wake:
			if timer != nil {
				timer.Stop()
			}
		case <-timerC:
		}
	}
}

// takeReadyLocked returns the first due waiting key, marks it in flight and
// removes it from the waiting set. When none is due it returns the shortest
// time until one becomes due (0 when the queue is empty) and the current wake
// channel to wait on.
func (q *jobEndQueue) takeReadyLocked(
	now time.Time,
) (JobEndKey, *batchv1.Job, time.Duration, chan struct{}) {
	var earliest time.Duration
	for i, key := range q.order {
		job, ok := q.waiting[key]
		if !ok {
			continue
		}
		if due, has := q.due[key]; has && due.After(now) {
			if d := due.Sub(now); earliest == 0 || d < earliest {
				earliest = d
			}
			continue
		}
		q.order = append(q.order[:i], q.order[i+1:]...)
		delete(q.waiting, key)
		delete(q.due, key)
		delete(q.forgotten, key)
		q.inflight[key] = job
		return key, job, 0, nil
	}
	return JobEndKey{}, nil, earliest, q.wake
}

// complete records the outcome of one handling pass for key. A nil error drops
// the key's retry budget and re-queues a newer event that arrived while the key
// was in flight; a non-nil error re-queues the key after a growing delay (2 s
// doubling to 30 s) until deadline (completion + jobEndRetryWindow), after which
// it is dropped. A Job forgotten while the pass was in flight is never
// re-queued.
func (q *jobEndQueue) complete(
	key JobEndKey,
	job *batchv1.Job,
	err error,
	deadline time.Time,
) jobEndOutcome {
	q.mu.Lock()
	delete(q.inflight, key)
	if q.forgotten[key] {
		delete(q.forgotten, key)
		delete(q.attempts, key)
		delete(q.again, key)
		q.mu.Unlock()
		return jobEndForgotten
	}
	if err == nil {
		delete(q.attempts, key)
		if again, ok := q.again[key]; ok {
			delete(q.again, key)
			if _, waiting := q.waiting[key]; !waiting {
				q.order = append(q.order, key)
			}
			q.waiting[key] = again
		}
		q.mu.Unlock()
		q.signal()
		return jobEndCompleted
	}
	now := q.now()
	if !now.Before(deadline) {
		delete(q.attempts, key)
		delete(q.again, key)
		q.mu.Unlock()
		return jobEndDropped
	}
	n := q.attempts[key] + 1
	q.attempts[key] = n
	if again, ok := q.again[key]; ok {
		delete(q.again, key)
		job = again
	}
	if _, waiting := q.waiting[key]; !waiting {
		q.order = append(q.order, key)
	}
	q.waiting[key] = job
	due := now.Add(jobEndRetryDelay(n))
	if due.After(deadline) {
		due = deadline
	}
	q.due[key] = due
	q.mu.Unlock()
	q.signal()
	return jobEndRetrying
}

// jobEndRetryDeadline is the instant a failed pass stops being retried for job:
// the Job's completion (or failure) time plus jobEndRetryWindow, or now plus the
// window when the Job carries no completion time.
func jobEndRetryDeadline(job *batchv1.Job, now time.Time) time.Time {
	if completed := jobEndCompletedAt(job); !completed.IsZero() {
		return completed.Add(jobEndRetryWindow)
	}
	return now.Add(jobEndRetryWindow)
}

// jobEndRetryDelay returns the delay before attempt n+1 after n failed attempts.
func jobEndRetryDelay(attempt int) time.Duration {
	d := jobEndRetryBaseDelay
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= jobEndRetryMaxDelay {
			return jobEndRetryMaxDelay
		}
	}
	return d
}

// pending reports whether key is queued or in flight.
func (q *jobEndQueue) pending(key JobEndKey) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.inflight[key]; ok {
		return true
	}
	_, ok := q.waiting[key]
	return ok
}

// forget drops every trace of key (the Job was deleted). A key whose pass is in
// flight is marked forgotten, so a failed pass does not re-queue the deleted
// Job.
func (q *jobEndQueue) forget(key JobEndKey) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.waiting, key)
	delete(q.again, key)
	delete(q.due, key)
	delete(q.attempts, key)
	if _, inflight := q.inflight[key]; inflight {
		q.forgotten[key] = true
	}
	for i, k := range q.order {
		if k == key {
			q.order = append(q.order[:i], q.order[i+1:]...)
			break
		}
	}
}

// length is the number of keys waiting or in flight.
func (q *jobEndQueue) length() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.waiting) + len(q.inflight)
}

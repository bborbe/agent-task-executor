// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	"fmt"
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

	"github.com/bborbe/agent-task-executor/mocks"
	"github.com/bborbe/agent-task-executor/pkg"
)

// slowClaimReleaser stands in for the deployed ClaimReleaser, whose
// ReleaseTaskClaimAfterSuccess writes the shared success record to vault-api
// (measured up to 30 s per call when the API times out).
type slowClaimReleaser struct {
	mu       sync.Mutex
	delay    time.Duration
	calls    []lib.TaskIdentifier
	failures int
}

func (r *slowClaimReleaser) ReleaseTaskClaim(context.Context, lib.TaskIdentifier) {}

func (r *slowClaimReleaser) ReleaseTaskLock(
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

func (r *slowClaimReleaser) ReleaseTaskClaimAfterSuccess(
	_ context.Context,
	taskID lib.TaskIdentifier,
	_ string,
	_ time.Time,
) error {
	time.Sleep(r.delay)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures > 0 {
		r.failures--
		return fmt.Errorf("record success: simulated failure")
	}
	r.calls = append(r.calls, taskID)
	return nil
}

func (r *slowClaimReleaser) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func finishedJob(name, namespace, taskID string, at time.Time) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": taskID},
			Annotations: map[string]string{
				pkg.TaskPhaseAnnotationKey: "execution",
			},
		},
		Status: batchv1.JobStatus{
			CompletionTime: &metav1.Time{Time: at},
			Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}},
		},
	}
}

var _ = Describe("JobWatcher job-end worker pool", func() {
	It("handles 250 finished Jobs with a slow success-record call in seconds, not minutes", func() {
		const jobCount = 250
		const recordDelay = 30 * time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		fakeKubeClient := fake.NewClientset()
		for i := 0; i < jobCount; i++ {
			_, err := fakeKubeClient.BatchV1().Jobs("test-ns").Create(ctx,
				finishedJob(
					fmt.Sprintf("job-%03d", i),
					"test-ns",
					fmt.Sprintf("task-%03d", i),
					time.Now().Add(-time.Minute),
				),
				metav1.CreateOptions{},
			)
			Expect(err).To(Succeed())
		}

		releaser := &slowClaimReleaser{delay: recordDelay}
		currentDateTime := libtime.NewCurrentDateTime()
		watcher := pkg.NewJobWatcher(
			fakeKubeClient,
			"test-ns",
			pkg.NewEventHandlerConfig(),
			pkg.NewTaskStore(),
			&mocks.FakeResultPublisher{},
			releaser,
			currentDateTime,
		)

		start := time.Now()
		go func() { _ = watcher.Run(ctx) }()

		Eventually(releaser.count, 8*time.Second, 20*time.Millisecond).Should(Equal(jobCount))
		elapsed := time.Since(start)

		// Sequential handling costs 250 * 30 ms = 7.5 s; the worker pool costs
		// about 250/4 * 30 ms = 1.9 s.
		Expect(elapsed).To(BeNumerically("<", 4*time.Second),
			"finished Jobs must be handled in parallel, not one after the other")
		Expect(releaser.count()).To(Equal(jobCount))
	})

	It("handles a finished Job once even when the informer re-delivers it", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		fakeKubeClient := fake.NewClientset()
		job := finishedJob("job-once", "test-ns", "task-once", time.Now().Add(-time.Minute))
		_, err := fakeKubeClient.BatchV1().Jobs("test-ns").Create(ctx, job, metav1.CreateOptions{})
		Expect(err).To(Succeed())

		releaser := &slowClaimReleaser{delay: 5 * time.Millisecond}
		watcher := pkg.NewJobWatcher(
			fakeKubeClient,
			"test-ns",
			pkg.NewEventHandlerConfig(),
			pkg.NewTaskStore(),
			&mocks.FakeResultPublisher{},
			releaser,
			libtime.NewCurrentDateTime(),
		)

		go func() { _ = watcher.Run(ctx) }()
		Eventually(releaser.count, 3*time.Second, 10*time.Millisecond).Should(Equal(1))

		// Re-deliver the same finished Job (the 5-minute resync does this):
		// the handled set skips it, so the network calls are not repeated.
		watcher.EnqueueJobEnd(job)
		watcher.EnqueueJobEnd(job)
		Consistently(releaser.count, 300*time.Millisecond, 10*time.Millisecond).Should(Equal(1))
	})

	It("reports a queued Job as pending until a worker finishes it", func() {
		fakeKubeClient := fake.NewClientset()
		releaser := &slowClaimReleaser{delay: 100 * time.Millisecond}
		watcher := pkg.NewJobWatcher(
			fakeKubeClient,
			"test-ns",
			pkg.NewEventHandlerConfig(),
			pkg.NewTaskStore(),
			&mocks.FakeResultPublisher{},
			releaser,
			libtime.NewCurrentDateTime(),
		)
		job := finishedJob("job-pending", "test-ns", "task-pending", time.Now().Add(-time.Minute))
		Expect(watcher.IsJobEndPending("test-ns", "job-pending")).To(BeFalse())
		watcher.EnqueueJobEnd(job)
		Expect(watcher.IsJobEndPending("test-ns", "job-pending")).To(BeTrue())
	})
})

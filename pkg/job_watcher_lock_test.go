// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	stderrors "errors"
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

var _ = Describe("jobWatcher Lock release from the Job's annotations", func() {
	var (
		ctx             context.Context
		releaser        *recordingClaimReleaser
		publisher       *fakeResultPublisher
		taskStore       *TaskStore
		watcher         *jobWatcher
		completedAt     time.Time
		lockValid       time.Time
		testTaskID      lib.TaskIdentifier
		storedTask      lib.Task
		lockJob         func(name string, condition batchv1.JobCondition) *batchv1.Job
		lockAnnotations map[string]string
	)

	BeforeEach(func() {
		ctx = context.Background()
		releaser = &recordingClaimReleaser{}
		publisher = &fakeResultPublisher{}
		taskStore = NewTaskStore()
		completedAt = time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
		lockValid = completedAt.Add(2 * time.Hour)
		testTaskID = lib.TaskIdentifier("task-lock")
		storedTask = lib.Task{
			TaskIdentifier: testTaskID,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"assignee": "claude",
			},
		}
		clock := libtime.NewCurrentDateTime()
		clock.SetNow(libtime.DateTime(completedAt))
		built, ok := NewJobWatcher(
			fake.NewClientset(),
			"test-ns",
			NewEventHandlerConfig(),
			taskStore,
			publisher,
			releaser,
			clock,
		).(*jobWatcher)
		Expect(ok).To(BeTrue())
		watcher = built
		lockAnnotations = map[string]string{
			LockIDAnnotationKey:         "lock-ann",
			LockValidUntilAnnotationKey: lockValid.UTC().Format(time.RFC3339),
			LockTakeStatusAnnotationKey: "in_progress",
			LockTakePhaseAnnotationKey:  "execution",
		}
		lockJob = func(name string, condition batchv1.JobCondition) *batchv1.Job {
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:        name,
					Namespace:   "test-ns",
					Labels:      map[string]string{jobWatcherTaskIDLabel: string(testTaskID)},
					Annotations: map[string]string{},
				},
				Status: batchv1.JobStatus{
					Conditions: []batchv1.JobCondition{condition},
				},
			}
			for k, v := range lockAnnotations {
				job.Annotations[k] = v
			}
			return job
		}
	})

	It("Lock: a failed Job releases with the annotation values and succeeded=false", func() {
		taskStore.Store(testTaskID, storedTask)
		job := lockJob("job-failed", batchv1.JobCondition{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
			Reason: "BackoffLimitExceeded",
		})

		Expect(watcher.processJob(ctx, job)).To(Succeed())

		calls := releaser.lockReleases()
		Expect(calls).To(HaveLen(1))
		Expect(calls[0].taskID).To(Equal(testTaskID))
		Expect(calls[0].lockID).To(Equal("lock-ann"))
		Expect(calls[0].lockValidUntil).To(Equal(lockValid.UTC()))
		Expect(calls[0].takeStatus).To(Equal("in_progress"))
		Expect(calls[0].takePhase).To(Equal("execution"))
		Expect(calls[0].succeeded).To(BeFalse())
		Expect(calls[0].completedAt.IsZero()).To(BeTrue())
		Expect(releaser.claimReleaseCount()).To(Equal(0))
		Expect(releaser.successRecords()).To(BeEmpty())
	})

	It("Lock: a succeeded Job holds with succeeded=true and the CompletionTime", func() {
		job := lockJob("job-succeeded", batchv1.JobCondition{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		})
		job.Status.CompletionTime = &metav1.Time{Time: completedAt}

		Expect(watcher.processJob(ctx, job)).To(Succeed())

		calls := releaser.lockReleases()
		Expect(calls).To(HaveLen(1))
		Expect(calls[0].lockID).To(Equal("lock-ann"))
		Expect(calls[0].lockValidUntil).To(Equal(lockValid.UTC()))
		Expect(calls[0].takeStatus).To(Equal("in_progress"))
		Expect(calls[0].takePhase).To(Equal("execution"))
		Expect(calls[0].succeeded).To(BeTrue())
		Expect(calls[0].completedAt).To(Equal(completedAt))
		Expect(releaser.successRecords()).To(BeEmpty())
		Expect(releaser.claimReleaseCount()).To(Equal(0))
	})

	It(
		"Lock: a succeeded Job with no taskStore entry releases by annotation without writing",
		func() {
			job := lockJob("job-foreign-succeeded", batchv1.JobCondition{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			})
			job.Status.CompletionTime = &metav1.Time{Time: completedAt}

			Expect(watcher.processJob(ctx, job)).To(Succeed())

			calls := releaser.lockReleases()
			Expect(calls).To(HaveLen(1))
			Expect(calls[0].taskID).To(Equal(testTaskID))
			Expect(calls[0].lockID).To(Equal("lock-ann"))
			Expect(calls[0].lockValidUntil).To(Equal(lockValid.UTC()))
			Expect(calls[0].takeStatus).To(Equal("in_progress"))
			Expect(calls[0].takePhase).To(Equal("execution"))
			Expect(calls[0].succeeded).To(BeTrue())
			Expect(calls[0].completedAt).To(Equal(completedAt))
			Expect(releaser.claimReleaseCount()).To(Equal(0))
			Expect(releaser.successRecords()).To(BeEmpty())
			Expect(publisher.PublishClearCurrentJobCallCount()).To(Equal(0))
		},
	)

	It("Lock: a failed Job with no taskStore entry releases by annotation without writing", func() {
		job := lockJob("job-foreign-failed", batchv1.JobCondition{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
			Reason: "BackoffLimitExceeded",
		})

		Expect(watcher.processJob(ctx, job)).To(Succeed())

		calls := releaser.lockReleases()
		Expect(calls).To(HaveLen(1))
		Expect(calls[0].taskID).To(Equal(testTaskID))
		Expect(calls[0].lockID).To(Equal("lock-ann"))
		Expect(calls[0].succeeded).To(BeFalse())
		Expect(releaser.claimReleaseCount()).To(Equal(0))
		Expect(releaser.successRecords()).To(BeEmpty())
		Expect(publisher.PublishClearCurrentJobCallCount()).To(Equal(0))
	})

	It(
		"Lock: a succeeded Job with no CompletionTime passes a zero completedAt for immediate release",
		func() {
			job := lockJob("job-succeeded-no-time", batchv1.JobCondition{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			})

			Expect(watcher.processJob(ctx, job)).To(Succeed())

			calls := releaser.lockReleases()
			Expect(calls).To(HaveLen(1))
			Expect(calls[0].succeeded).To(BeTrue())
			Expect(calls[0].completedAt.IsZero()).To(BeTrue())
		},
	)

	It("Lock: an unparseable lock-valid-until passes the zero time", func() {
		lockAnnotations[LockValidUntilAnnotationKey] = "not-a-time"
		job := lockJob("job-bad-valid-until", batchv1.JobCondition{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
		})

		Expect(watcher.processJob(ctx, job)).To(Succeed())

		calls := releaser.lockReleases()
		Expect(calls).To(HaveLen(1))
		Expect(calls[0].lockValidUntil.IsZero()).To(BeTrue())
	})

	It("Lock: a lock-off Job keeps the claim release path unchanged", func() {
		taskStore.Store(testTaskID, storedTask)
		failed := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-claim-failed",
				Namespace: "test-ns",
				Labels:    map[string]string{jobWatcherTaskIDLabel: string(testTaskID)},
			},
			Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobFailed,
				Status: corev1.ConditionTrue,
				Reason: "BackoffLimitExceeded",
			}}},
		}

		Expect(watcher.processJob(ctx, failed)).To(Succeed())

		Expect(releaser.lockReleases()).To(BeEmpty())
		Expect(releaser.claimReleaseCount()).To(Equal(1))

		succeeded := succeededJob("job-claim-succeeded", string(testTaskID), "test-ns", completedAt)
		Expect(watcher.processJob(ctx, succeeded)).To(Succeed())

		Expect(releaser.lockReleases()).To(BeEmpty())
		Expect(releaser.successRecords()).To(HaveLen(1))
	})

	It(
		"Lock: a lock-off succeeded Job with no CompletionTime releases the claim immediately",
		func() {
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job-claim-no-time",
					Namespace: "test-ns",
					Labels:    map[string]string{jobWatcherTaskIDLabel: string(testTaskID)},
				},
				Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
					Type:   batchv1.JobComplete,
					Status: corev1.ConditionTrue,
				}}},
			}

			Expect(watcher.processJob(ctx, job)).To(Succeed())

			Expect(releaser.lockReleases()).To(BeEmpty())
			Expect(releaser.claimReleaseCount()).To(Equal(1))
		},
	)

	It("Lock: a stale terminal Job for a superseded Job releases nothing", func() {
		superseded := storedTask
		superseded.Frontmatter["current_job"] = "job-new"
		taskStore.Store(testTaskID, superseded)
		job := lockJob("job-old", batchv1.JobCondition{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
		})

		Expect(watcher.processJob(ctx, job)).To(Succeed())

		Expect(releaser.lockReleases()).To(BeEmpty())
		Expect(releaser.claimReleaseCount()).To(Equal(0))
	})

	It("Lock: a stale succeeded Job for a superseded Job releases nothing", func() {
		superseded := storedTask
		superseded.Frontmatter["current_job"] = "job-new"
		taskStore.Store(testTaskID, superseded)
		job := lockJob("job-old", batchv1.JobCondition{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		})
		job.Status.CompletionTime = &metav1.Time{Time: completedAt}

		Expect(watcher.processJob(ctx, job)).To(Succeed())

		Expect(releaser.lockReleases()).To(BeEmpty())
		Expect(releaser.successRecords()).To(BeEmpty())
	})

	It(
		"Lock: a release error propagates from processJob while the failure is still published",
		func() {
			taskStore.Store(testTaskID, storedTask)
			releaser.setLockErr(stderrors.New("lock store down"))
			job := lockJob("job-failed-err", batchv1.JobCondition{
				Type:   batchv1.JobFailed,
				Status: corev1.ConditionTrue,
				Reason: "BackoffLimitExceeded",
			})

			err := watcher.processJob(ctx, job)

			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("lock store down"))
			Expect(publisher.PublishFailureCallCount()).To(Equal(1),
				"a failed lock release must not suppress the failure publish")
			Expect(releaser.lockReleases()).To(HaveLen(1))
		},
	)
})

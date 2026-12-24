// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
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
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

type boundaryLockRelease struct {
	taskID         lib.TaskIdentifier
	lockID         string
	lockValidUntil time.Time
	takeStatus     string
	takePhase      string
	succeeded      bool
	completedAt    time.Time
}

type boundaryLockReleaser struct {
	mu        sync.Mutex
	lockCalls []boundaryLockRelease
}

func (r *boundaryLockReleaser) ReleaseTaskClaim(context.Context, lib.TaskIdentifier) {}

func (r *boundaryLockReleaser) ReleaseTaskClaimAfterSuccess(
	context.Context,
	lib.TaskIdentifier,
	string,
	time.Time,
) error {
	return nil
}

func (r *boundaryLockReleaser) ReleaseTaskLock(
	_ context.Context,
	taskID lib.TaskIdentifier,
	lockID string,
	lockValidUntil time.Time,
	takeStatus string,
	takePhase string,
	succeeded bool,
	completedAt time.Time,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lockCalls = append(r.lockCalls, boundaryLockRelease{
		taskID:         taskID,
		lockID:         lockID,
		lockValidUntil: lockValidUntil,
		takeStatus:     takeStatus,
		takePhase:      takePhase,
		succeeded:      succeeded,
		completedAt:    completedAt,
	})
	return nil
}

func (r *boundaryLockReleaser) releases() []boundaryLockRelease {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]boundaryLockRelease, len(r.lockCalls))
	copy(out, r.lockCalls)
	return out
}

var _ = Describe("jobWatcher Lock annotations boundary", func() {
	It("Lock: reads the four annotations written by spawner.SpawnJob", func() {
		ctx := context.Background()
		fakeClient := fake.NewClientset()
		now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
		clock := libtime.NewCurrentDateTime()
		clock.SetNow(libtime.DateTime(now))

		jobSpawner := spawner.NewJobSpawner(
			fakeClient,
			"test-ns",
			"broker:9092",
			"prod",
			"prefix",
			clock,
			1800,
			"",
			"",
			0,
		)
		taskID := lib.TaskIdentifier("task-boundary")
		task := lib.Task{
			TaskIdentifier: taskID,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    "execution",
				"assignee": "claude",
			},
			Content: lib.TaskContent("do the work"),
		}
		validUntil := now.Add(2 * time.Hour)
		jobName, err := jobSpawner.SpawnJob(
			ctx,
			task,
			pkg.AgentConfiguration{Assignee: "claude", Image: "img"},
			"session-1",
			&spawner.LockInfo{
				JobName:         "job-lock-boundary",
				ID:              "lock-boundary",
				ValidUntil:      validUntil,
				TakeStatus:      "in_progress",
				TakePhase:       "execution",
				CheckURL:        "http://vault-api/api/v1/tasks/task-boundary/lock",
				DeadlineSeconds: 600,
			},
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(jobName).To(Equal("job-lock-boundary"))

		job, err := fakeClient.BatchV1().Jobs("test-ns").
			Get(ctx, jobName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(job.Annotations).To(HaveKeyWithValue(
			spawner.LockIDAnnotationKey, "lock-boundary"))
		Expect(job.Annotations).To(HaveKeyWithValue(
			spawner.LockValidUntilAnnotationKey, validUntil.UTC().Format(time.RFC3339)))
		Expect(job.Annotations).To(HaveKeyWithValue(
			spawner.LockTakeStatusAnnotationKey, "in_progress"))
		Expect(job.Annotations).To(HaveKeyWithValue(
			spawner.LockTakePhaseAnnotationKey, "execution"))

		completedAt := now.Add(time.Minute)
		job.Status.CompletionTime = &metav1.Time{Time: completedAt}
		job.Status.Conditions = []batchv1.JobCondition{{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		}}

		releaser := &boundaryLockReleaser{}
		watcher := pkg.NewJobWatcher(
			fakeClient,
			"test-ns",
			pkg.NewEventHandlerConfig(),
			pkg.NewTaskStore(),
			&mocks.FakeResultPublisher{},
			releaser,
			clock,
		)

		watcher.HandleJob(ctx, job)

		calls := releaser.releases()
		Expect(calls).To(HaveLen(1))
		Expect(calls[0].taskID).To(Equal(taskID))
		Expect(calls[0].lockID).To(Equal("lock-boundary"))
		Expect(calls[0].lockValidUntil).To(Equal(validUntil.UTC()))
		Expect(calls[0].takeStatus).To(Equal("in_progress"))
		Expect(calls[0].takePhase).To(Equal("execution"))
		Expect(calls[0].succeeded).To(BeTrue())
		Expect(calls[0].completedAt).To(Equal(completedAt))
	})
})

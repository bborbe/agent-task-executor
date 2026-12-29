// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	stderrors "errors"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/bborbe/agent-task-executor/mocks"
	"github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// failingSuccessReleaser makes the succeeded-Job success-record write fail, so
// the job-end worker retries or drops depending on the retry window.
type failingSuccessReleaser struct{}

func (r *failingSuccessReleaser) ReleaseTaskClaim(context.Context, lib.TaskIdentifier) {}

func (r *failingSuccessReleaser) ReleaseTaskLock(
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

func (r *failingSuccessReleaser) ReleaseTaskClaimAfterSuccess(
	context.Context,
	lib.TaskIdentifier,
	string,
	time.Time,
) error {
	return stderrors.New("record success: store down")
}

var _ = Describe("JobWatcher job-end assignee label", func() {
	const assignee = "build-fix-agent"

	runJobEnd := func(
		job *batchv1.Job,
		releaser pkg.ClaimReleaser,
		outcome string,
		wantAssignee string,
	) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		watcher := pkg.NewJobWatcher(
			fake.NewClientset(),
			"test-ns",
			pkg.NewEventHandlerConfig(),
			pkg.NewTaskStore(),
			&mocks.FakeResultPublisher{},
			releaser,
			libtime.NewCurrentDateTime(),
		)
		go func() { _ = watcher.Run(ctx) }()

		before := testutil.ToFloat64(
			metrics.JobEndHandledTotal.WithLabelValues(outcome, wantAssignee),
		)
		watcher.EnqueueJobEnd(job)
		Eventually(func() float64 {
			return testutil.ToFloat64(
				metrics.JobEndHandledTotal.WithLabelValues(outcome, wantAssignee),
			) - before
		}, 5*time.Second, 10*time.Millisecond).Should(BeNumerically(">=", 1))
	}

	withAssignee := func(job *batchv1.Job) *batchv1.Job {
		job.Labels["agent.benjamin-borbe.de/assignee"] = assignee
		return job
	}

	failedJob := func(name, taskID string, at time.Time) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "test-ns",
				Labels: map[string]string{
					"agent.benjamin-borbe.de/task-id":  taskID,
					"agent.benjamin-borbe.de/assignee": assignee,
				},
			},
			Status: batchv1.JobStatus{
				CompletionTime: &metav1.Time{Time: at},
				Conditions: []batchv1.JobCondition{{
					Type:               batchv1.JobFailed,
					Status:             corev1.ConditionTrue,
					Reason:             "BackoffLimitExceeded",
					LastTransitionTime: metav1.Time{Time: at},
				}},
			},
		}
	}

	It("counts a succeeded Job under the Job's assignee label", func() {
		job := withAssignee(finishedJob(
			"job-assignee-succeeded",
			"test-ns",
			"task-assignee-succeeded",
			time.Now().Add(-10*time.Second),
		))
		runJobEnd(job, nil, metrics.JobEndResultSucceeded, assignee)
	})

	It("counts a failed Job under the Job's assignee label", func() {
		job := failedJob(
			"job-assignee-failed",
			"task-assignee-failed",
			time.Now().Add(-10*time.Second),
		)
		runJobEnd(job, nil, metrics.JobEndResultFailed, assignee)
	})

	It("counts a retried finished Job under the Job's assignee label", func() {
		job := withAssignee(finishedJob(
			"job-assignee-retry",
			"test-ns",
			"task-assignee-retry",
			time.Now().Add(-10*time.Second),
		))
		runJobEnd(job, &failingSuccessReleaser{}, metrics.JobEndResultRetry, assignee)
	})

	It("counts a dropped finished Job under the Job's assignee label", func() {
		job := withAssignee(finishedJob(
			"job-assignee-dropped",
			"test-ns",
			"task-assignee-dropped",
			time.Now().Add(-2*time.Hour),
		))
		runJobEnd(job, &failingSuccessReleaser{}, metrics.JobEndResultDropped, assignee)
	})

	It("counts an unlabelled Job under the empty assignee", func() {
		job := finishedJob(
			"job-assignee-unlabelled",
			"test-ns",
			"task-assignee-unlabelled",
			time.Now().Add(-10*time.Second),
		)
		runJobEnd(job, nil, metrics.JobEndResultSucceeded, "")
	})
})

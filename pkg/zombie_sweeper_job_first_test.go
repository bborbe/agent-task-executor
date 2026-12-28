// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	"errors"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sinformers "k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	"github.com/bborbe/agent-task-executor/mocks"
	"github.com/bborbe/agent-task-executor/pkg"
)

func ptrInt32(v int32) *int32 { return &v }

var _ = Describe("ZombieSweeper reads the Job first", func() {
	var (
		ctx                context.Context
		fakePublisher      *mocks.FakeResultPublisher
		taskStore          *pkg.TaskStore
		eventHandlerConfig pkg.EventHandlerConfig
		currentDateTime    libtime.CurrentDateTime
		fakeJobWatcher     *mocks.FakeJobWatcher
		successLookup      *mocks.FakeSuccessLookup
		taskID             lib.TaskIdentifier
		task               lib.Task
	)

	setPodLister := func(pods ...*corev1.Pod) {
		informerFactory := k8sinformers.NewSharedInformerFactoryWithOptions(
			fake.NewSimpleClientset(),
			0,
			k8sinformers.WithNamespace("test-ns"),
		)
		for _, pod := range pods {
			Expect(
				informerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod),
			).To(Succeed())
		}
		fakeJobWatcher.PodListerReturns(informerFactory.Core().V1().Pods().Lister())
	}

	BeforeEach(func() {
		ctx = context.Background()
		fakePublisher = &mocks.FakeResultPublisher{}
		taskStore = pkg.NewTaskStore()
		eventHandlerConfig = pkg.NewEventHandlerConfig()
		currentDateTime = libtime.NewCurrentDateTime()
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-06-01T12:00:00Z"))
		fakeJobWatcher = &mocks.FakeJobWatcher{}
		successLookup = &mocks.FakeSuccessLookup{}
		setPodLister()

		cfg := agentv1.Config{
			ObjectMeta: metav1.ObjectMeta{Name: "cfg-a"},
			Spec: agentv1.ConfigSpec{
				Assignee:                "agent-a",
				ZombieJobTimeoutSeconds: ptrInt32(60),
			},
		}
		Expect(eventHandlerConfig.OnAdd(ctx, cfg)).To(Succeed())

		taskID = lib.TaskIdentifier("task-job-first")
		ts := libtimetest.ParseDateTime("2026-06-01T11:30:00Z")
		task = lib.Task{
			TaskIdentifier: taskID,
			Frontmatter: lib.TaskFrontmatter{
				"status":         "in_progress",
				"assignee":       "agent-a",
				"current_job":    "job-1",
				"job_started_at": ts.Format(time.RFC3339),
			},
			Content: lib.TaskContent("do the work"),
		}
		taskStore.Store(taskID, task)
	})

	newSweeper := func() pkg.ZombieSweeper {
		return pkg.NewZombieSweeper(
			fakeJobWatcher,
			"test-ns",
			taskStore,
			fakePublisher,
			pkg.NewConfigResolver(eventHandlerConfig, "dev", "personal"),
			currentDateTime,
			pkg.WithZombieSweeperSuccessLookup(successLookup),
		)
	}

	notFound := func() error {
		return apierrors.NewNotFound(
			schema.GroupResource{Group: "batch", Resource: "jobs"},
			"job-1",
		)
	}

	jobWith := func(conditions ...batchv1.JobCondition) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-1",
				Namespace: "test-ns",
				Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": string(taskID)},
			},
			Status: batchv1.JobStatus{Conditions: conditions},
		}
	}

	succeededJob := func() *batchv1.Job {
		return jobWith(batchv1.JobCondition{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		})
	}

	failedJob := func() *batchv1.Job {
		return jobWith(batchv1.JobCondition{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
		})
	}

	runningJob := func() *batchv1.Job {
		job := jobWith()
		job.Status.Active = 1
		return job
	}

	It(
		"enqueues a succeeded Job for the normal success path instead of publishing watch_lost",
		func() {
			job := succeededJob()
			fakeJobWatcher.GetJobReturns(job, nil)

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakeJobWatcher.EnqueueJobEndCallCount()).To(Equal(1))
			Expect(fakeJobWatcher.EnqueueJobEndArgsForCall(0)).To(Equal(job))
			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		},
	)

	It("enqueues a failed Job for its own failure reason instead of watch_lost", func() {
		job := failedJob()
		fakeJobWatcher.GetJobReturns(job, nil)

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakeJobWatcher.EnqueueJobEndCallCount()).To(Equal(1))
		Expect(fakeJobWatcher.EnqueueJobEndArgsForCall(0)).To(Equal(job))
		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
	})

	It("leaves a running Job alone", func() {
		fakeJobWatcher.GetJobReturns(runningJob(), nil)

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakeJobWatcher.EnqueueJobEndCallCount()).To(Equal(0))
		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
	})

	It(
		"publishes pod_not_scheduled for a running Job whose pod is unschedulable past the arm window",
		func() {
			job := runningJob()
			fakeJobWatcher.GetJobReturns(job, nil)
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod-1",
					Namespace: "test-ns",
					Labels: map[string]string{
						"agent.benjamin-borbe.de/task-id": string(taskID),
					},
					CreationTimestamp: metav1.Time{
						Time: time.Date(2026, 6, 1, 11, 40, 0, 0, time.UTC),
					},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodPending,
					Conditions: []corev1.PodCondition{{
						Type:   corev1.PodScheduled,
						Status: corev1.ConditionFalse,
					}},
				},
			}
			setPodLister(pod)

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			_, _, _, reason, _ := fakePublisher.PublishFailureArgsForCall(0)
			Expect(reason).To(Equal("pod_not_scheduled"))
		},
	)

	It("publishes watch_lost for a Job that is really gone and has no result", func() {
		fakeJobWatcher.GetJobReturns(nil, notFound())

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
		_, _, _, reason, _ := fakePublisher.PublishFailureArgsForCall(0)
		Expect(reason).To(Equal("executor_watch_lost"))
	})

	It(
		"does not call a gone Job lost when the shared success record exists, and converges the record",
		func() {
			fakeJobWatcher.GetJobReturns(nil, notFound())
			successLookup.LastSuccessReturns(pkg.SucceededJob{
				Phase:       "planning",
				CompletedAt: time.Date(2026, 6, 1, 11, 45, 0, 0, time.UTC),
			}, true, nil)

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
			Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(1))
		},
	)

	It("does not call a gone Job lost when the in-memory success record is from this run", func() {
		fakeJobWatcher.GetJobReturns(nil, notFound())
		taskStore.MarkSucceeded(taskID, "planning", time.Date(2026, 6, 1, 11, 45, 0, 0, time.UTC))

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(1))
	})

	It("still calls a gone Job lost when the in-memory success predates this Job", func() {
		fakeJobWatcher.GetJobReturns(nil, notFound())
		taskStore.MarkSucceeded(taskID, "planning", time.Date(2026, 6, 1, 11, 20, 0, 0, time.UTC))

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
		_, _, _, reason, _ := fakePublisher.PublishFailureArgsForCall(0)
		Expect(reason).To(Equal("executor_watch_lost"))
	})

	It(
		"does not call a gone Job lost when the task advanced past the spawned phase with a result",
		func() {
			successLookup.SpawnPhaseReturns("planning")
			task.Frontmatter["ref"] = "abc12345deadbeef000000000000000000000000"
			task.Frontmatter["trigger_scope"] = "planning:abc12345"
			task.Frontmatter["phase"] = "done"
			task.Frontmatter["last_result_status"] = "done"
			taskStore.Store(taskID, task)
			fakeJobWatcher.GetJobReturns(nil, notFound())

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
			Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(1))
		},
	)

	It(
		"still calls a gone Job lost when last_result_status comes with a scope from another ref",
		func() {
			successLookup.SpawnPhaseReturns("")
			task.Frontmatter["ref"] = "ffffffffdeadbeef000000000000000000000000"
			task.Frontmatter["trigger_scope"] = "planning:abc12345"
			task.Frontmatter["phase"] = "done"
			task.Frontmatter["last_result_status"] = "done"
			taskStore.Store(taskID, task)
			fakeJobWatcher.GetJobReturns(nil, notFound())

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(0))
		},
	)

	It(
		"still calls a gone Job lost when last_result_status is left over from an earlier run",
		func() {
			// Same phase as the spawn (trigger_scope): the status belongs to an
			// earlier run, not to this Job.
			successLookup.SpawnPhaseReturns("planning")
			task.Frontmatter["ref"] = "abc12345deadbeef000000000000000000000000"
			task.Frontmatter["trigger_scope"] = "planning:abc12345"
			task.Frontmatter["phase"] = "planning"
			task.Frontmatter["last_result_status"] = "done"
			taskStore.Store(taskID, task)
			fakeJobWatcher.GetJobReturns(nil, notFound())

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(0))
		},
	)

	It("does not call a gone Job lost when the task is already terminal", func() {
		task.Frontmatter["status"] = "completed"
		taskStore.Store(taskID, task)
		fakeJobWatcher.GetJobReturns(nil, notFound())

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
	})

	It("does not publish a failure when the success record exists but the clear fails", func() {
		fakeJobWatcher.GetJobReturns(nil, notFound())
		successLookup.LastSuccessReturns(pkg.SucceededJob{
			Phase:       "planning",
			CompletedAt: time.Date(2026, 6, 1, 11, 45, 0, 0, time.UTC),
		}, true, nil)
		fakePublisher.PublishClearCurrentJobReturns(errors.New("publish failed"))

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(1))
	})

	It("never calls a Job lost when the shared success record read fails", func() {
		fakeJobWatcher.GetJobReturns(nil, notFound())
		successLookup.LastSuccessReturns(
			pkg.SucceededJob{},
			false,
			errors.New("success store down"),
		)

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(0))
	})

	It("never calls a Job lost when the API read fails", func() {
		fakeJobWatcher.GetJobReturns(nil, errors.New("apiserver unavailable"))

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		Expect(fakeJobWatcher.EnqueueJobEndCallCount()).To(Equal(0))
	})

	It("leaves a Job that is already waiting in the job-end queue alone", func() {
		fakeJobWatcher.IsJobEndPendingReturns(true)

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		Expect(fakeJobWatcher.GetJobCallCount()).To(Equal(0))
	})
})

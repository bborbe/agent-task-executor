// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	"errors"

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

var _ = Describe("ZombieSweeper resolves the Job's namespace like the spawn path", func() {
	var (
		ctx                context.Context
		fakePublisher      *mocks.FakeResultPublisher
		taskStore          *pkg.TaskStore
		eventHandlerConfig pkg.EventHandlerConfig
		resolver           pkg.ConfigResolver
		currentDateTime    libtime.CurrentDateTime
		fakeJobWatcher     *mocks.FakeJobWatcher
		successLookup      *mocks.FakeSuccessLookup
		taskID             lib.TaskIdentifier
	)

	// setPodLister seeds a pod lister whose pods all live in namespace.
	setPodLister := func(namespace string, pods ...*corev1.Pod) {
		informerFactory := k8sinformers.NewSharedInformerFactoryWithOptions(
			fake.NewSimpleClientset(),
			0,
			k8sinformers.WithNamespace(namespace),
		)
		for _, pod := range pods {
			Expect(
				informerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod),
			).To(Succeed())
		}
		fakeJobWatcher.PodListerReturns(informerFactory.Core().V1().Pods().Lister())
	}

	podIn := func(namespace string, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-1",
				Namespace: namespace,
				Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": string(taskID)},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
	}

	jobIn := func(namespace string, running bool) *batchv1.Job {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "job-1", Namespace: namespace},
		}
		if running {
			job.Status.Active = 1
		}
		return job
	}

	notFound := func() error {
		return apierrors.NewNotFound(
			schema.GroupResource{Group: "batch", Resource: "jobs"},
			"job-1",
		)
	}

	newSweeper := func() pkg.ZombieSweeper {
		return pkg.NewZombieSweeper(
			fakeJobWatcher,
			"test-ns",
			taskStore,
			fakePublisher,
			resolver,
			currentDateTime,
			pkg.WithZombieSweeperSuccessLookup(successLookup),
		)
	}

	storeTask := func(assignee, taskType, jobName, startedAt string) {
		taskStore.Store(taskID, lib.Task{
			TaskIdentifier: taskID,
			Frontmatter: lib.TaskFrontmatter{
				"status":         "in_progress",
				"assignee":       assignee,
				"task_type":      taskType,
				"current_job":    jobName,
				"job_started_at": startedAt,
			},
			Content: lib.TaskContent("do the work"),
		})
	}

	addDarkFactoryConfig := func(timeout int32) {
		Expect(eventHandlerConfig.OnAdd(ctx, agentv1.Config{
			ObjectMeta: metav1.ObjectMeta{Name: "cfg-dark-factory"},
			Spec: agentv1.ConfigSpec{
				Assignee:                "github-dark-factory-agent",
				TaskTypes:               []string{"dark-factory-implement"},
				JobNamespace:            "development-sandbox",
				ZombieJobTimeoutSeconds: ptrInt32(timeout),
			},
		})).To(Succeed())
	}

	addAgentAConfig := func() {
		Expect(eventHandlerConfig.OnAdd(ctx, agentv1.Config{
			ObjectMeta: metav1.ObjectMeta{Name: "cfg-a"},
			Spec: agentv1.ConfigSpec{
				Assignee:                "agent-a",
				ZombieJobTimeoutSeconds: ptrInt32(60),
			},
		})).To(Succeed())
	}

	BeforeEach(func() {
		ctx = context.Background()
		fakePublisher = &mocks.FakeResultPublisher{}
		taskStore = pkg.NewTaskStore()
		eventHandlerConfig = pkg.NewEventHandlerConfig()
		resolver = pkg.NewConfigResolver(eventHandlerConfig, "dev", "personal")
		currentDateTime = libtime.NewCurrentDateTime()
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-06-01T12:00:00Z"))
		fakeJobWatcher = &mocks.FakeJobWatcher{}
		successLookup = &mocks.FakeSuccessLookup{}
		taskID = lib.TaskIdentifier("task-namespace")
		setPodLister("test-ns")
	})

	It(
		"resolves the namespace by task_type when the assignee is empty and leaves a running Job alone",
		func() {
			addDarkFactoryConfig(60)
			// 30 minutes in: past the 60 s deadline and past the default 1800 s
			// deadline, so the old assignee-only resolution published watch_lost.
			storeTask("", "dark-factory-implement", "job-1", "2026-06-01T11:30:00Z")
			setPodLister("development-sandbox", podIn("development-sandbox", corev1.PodRunning))
			fakeJobWatcher.GetJobReturns(jobIn("development-sandbox", true), nil)

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakeJobWatcher.GetJobCallCount()).To(Equal(1))
			_, namespace, name := fakeJobWatcher.GetJobArgsForCall(0)
			Expect(string(namespace)).To(Equal("development-sandbox"))
			Expect(name).To(Equal("job-1"))
			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
			Expect(fakeJobWatcher.EnqueueJobEndCallCount()).To(Equal(0))
		},
	)

	It("classifies a gone Job in the namespace resolved by task_type", func() {
		addDarkFactoryConfig(60)
		storeTask("", "dark-factory-implement", "job-1", "2026-06-01T11:30:00Z")
		setPodLister("development-sandbox")
		fakeJobWatcher.GetJobReturns(nil, notFound())

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		_, namespace, _ := fakeJobWatcher.GetJobArgsForCall(0)
		Expect(string(namespace)).To(Equal("development-sandbox"))
		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
		_, _, _, reason, _ := fakePublisher.PublishFailureArgsForCall(0)
		Expect(reason).To(Equal("executor_watch_lost"))
	})

	It("leaves the Job alone when no Config matches the task", func() {
		Expect(eventHandlerConfig.OnAdd(ctx, agentv1.Config{
			ObjectMeta: metav1.ObjectMeta{Name: "cfg-a"},
			Spec:       agentv1.ConfigSpec{Assignee: "agent-a"},
		})).To(Succeed())
		storeTask("", "unknown-type", "job-1", "2026-06-01T11:30:00Z")
		fakeJobWatcher.GetJobReturns(nil, notFound())

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakeJobWatcher.GetJobCallCount()).To(Equal(0))
		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
	})

	It("does not fall back to task_type when a non-empty assignee matches no Config", func() {
		addDarkFactoryConfig(60)
		storeTask("human-reviewer", "dark-factory-implement", "job-1", "2026-06-01T11:30:00Z")
		fakeJobWatcher.GetJobReturns(nil, notFound())

		Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

		Expect(fakeJobWatcher.GetJobCallCount()).To(Equal(0))
		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
	})

	It("publishes one failure per Job across repeated sweeps", func() {
		addAgentAConfig()
		storeTask("agent-a", "", "job-1", "2026-06-01T11:30:00Z")
		fakeJobWatcher.GetJobReturns(nil, notFound())

		sweeper := newSweeper()
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
	})

	It("publishes again when the task moved to a new Job", func() {
		addAgentAConfig()
		storeTask("agent-a", "", "job-1", "2026-06-01T11:30:00Z")
		fakeJobWatcher.GetJobReturns(nil, notFound())

		sweeper := newSweeper()
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())
		storeTask("agent-a", "", "job-2", "2026-06-01T11:35:00Z")
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(2))
		_, _, secondJob, _, _ := fakePublisher.PublishFailureArgsForCall(1)
		Expect(secondJob).To(Equal("job-2"))
	})

	It("retries a failed publish on the next sweep", func() {
		addAgentAConfig()
		storeTask("agent-a", "", "job-1", "2026-06-01T11:30:00Z")
		fakeJobWatcher.GetJobReturns(nil, notFound())
		fakePublisher.PublishFailureReturns(errors.New("write failed"))

		sweeper := newSweeper()
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())
		Expect(sweeper.SweepOnce(ctx)).To(Succeed())

		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(2))
	})

	It(
		"uses the resolved Config's deadline instead of the default when the assignee is empty",
		func() {
			addDarkFactoryConfig(7200)
			// 30 minutes in: past the 1800 s default, inside the Config's 7200 s.
			storeTask("", "dark-factory-implement", "job-1", "2026-06-01T11:30:00Z")
			setPodLister("development-sandbox")
			fakeJobWatcher.GetJobReturns(nil, notFound())

			Expect(newSweeper().SweepOnce(ctx)).To(Succeed())

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
		},
	)
})

var _ = Describe("ResolveConfigForTask", func() {
	var (
		ctx                context.Context
		eventHandlerConfig pkg.EventHandlerConfig
		resolver           pkg.ConfigResolver
		taskID             lib.TaskIdentifier
	)

	BeforeEach(func() {
		ctx = context.Background()
		eventHandlerConfig = pkg.NewEventHandlerConfig()
		resolver = pkg.NewConfigResolver(eventHandlerConfig, "dev", "personal")
		taskID = lib.TaskIdentifier("task-resolve")
	})

	It("returns the Config declaring the task_type when the assignee is empty", func() {
		Expect(eventHandlerConfig.OnAdd(ctx, agentv1.Config{
			ObjectMeta: metav1.ObjectMeta{Name: "cfg-dark-factory"},
			Spec: agentv1.ConfigSpec{
				Assignee:     "github-dark-factory-agent",
				TaskTypes:    []string{"dark-factory-implement"},
				JobNamespace: "development-sandbox",
			},
		})).To(Succeed())
		task := lib.Task{
			TaskIdentifier: taskID,
			Frontmatter: lib.TaskFrontmatter{
				"assignee":  "",
				"task_type": "dark-factory-implement",
			},
		}

		cfg, ok, err := pkg.ResolveConfigForTask(ctx, resolver, task)

		Expect(err).To(BeNil())
		Expect(ok).To(BeTrue())
		Expect(cfg.Assignee).To(Equal("github-dark-factory-agent"))
		Expect(cfg.JobNamespace).To(Equal("development-sandbox"))
	})

	It(
		"returns ok=false for a non-empty assignee matching no Config even when task_type matches",
		func() {
			Expect(eventHandlerConfig.OnAdd(ctx, agentv1.Config{
				ObjectMeta: metav1.ObjectMeta{Name: "cfg-dark-factory"},
				Spec: agentv1.ConfigSpec{
					Assignee:  "github-dark-factory-agent",
					TaskTypes: []string{"dark-factory-implement"},
				},
			})).To(Succeed())
			task := lib.Task{
				TaskIdentifier: taskID,
				Frontmatter: lib.TaskFrontmatter{
					"assignee":  "human-reviewer",
					"task_type": "dark-factory-implement",
				},
			}

			_, ok, err := pkg.ResolveConfigForTask(ctx, resolver, task)

			Expect(err).To(BeNil())
			Expect(ok).To(BeFalse())
		},
	)
})

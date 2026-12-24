// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	libtime "github.com/bborbe/time"
	"github.com/bborbe/vault-cli/pkg/domain"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

var _ = Describe("start queue", func() {
	var (
		ctx                 context.Context
		fakeSpawner         *mocks.FakeJobSpawner
		fakeResolver        *mocks.FakeConfigResolver
		fakeResultPublisher *mocks.FakeResultPublisher
		fakeView            *mocks.FakeTaskView
		taskStore           *pkg.TaskStore
		currentDateTime     libtime.CurrentDateTime
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakeSpawner = new(mocks.FakeJobSpawner)
		fakeSpawner.IsJobActiveReturns(false, nil)
		fakeResolver = &mocks.FakeConfigResolver{}
		fakeResolver.ResolveReturns(
			pkg.AgentConfiguration{Assignee: "claude", Image: "my-image:latest"},
			nil,
		)
		fakeResultPublisher = &mocks.FakeResultPublisher{}
		fakeView = &mocks.FakeTaskView{}
		fakeView.ReadyReturns(true)
		fakeView.SnapshotReturns(nil)
		fakeView.GetReturns(lib.Task{}, false)
		taskStore = pkg.NewTaskStore()
		currentDateTime = libtime.NewCurrentDateTime()
	})

	newHandler := func(opts ...handler.HandlerOption) handler.TaskEventHandler {
		return handler.NewTaskEventHandler(
			fakeSpawner,
			"dev",
			base.Branch("prod"),
			"",
			true,
			true,
			fakeResolver,
			fakeResultPublisher,
			taskStore,
			currentDateTime,
			fakeView,
			testTaskVault,
			handler.DefaultReconcilePassTimeout,
			handler.DefaultReconcileInterval,
			pkg.ClaimModeOff,
			nil,
			opts...,
		)
	}

	buildMsg := func(t lib.Task) *sarama.ConsumerMessage {
		if t.Vault == "" {
			t.Vault = testTaskVault
		}
		value, err := json.Marshal(t)
		Expect(err).To(BeNil())
		return &sarama.ConsumerMessage{Value: value}
	}

	executionTask := func(id string) lib.Task {
		return lib.Task{
			TaskIdentifier: lib.TaskIdentifier(id),
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhaseExecution),
				"assignee": "claude",
				"stage":    "prod",
			},
			Content: lib.TaskContent("do the work"),
		}
	}

	It("keeps consuming events while one start hangs", func() {
		unblock := make(chan struct{})
		fakeSpawner.SpawnJobCalls(func(
			ctx context.Context, task lib.Task, config pkg.AgentConfiguration, sessionID string, _ *spawner.LockInfo,
		) (string, error) {
			<-unblock
			return "job-1", nil
		})
		h := newHandler(handler.WithStartWorkers(1))
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()

		Expect(h.ConsumeMessage(ctx, buildMsg(executionTask("tid-a")))).To(BeNil())
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))

		// The starter is now blocked in SpawnJob; the consumer must still accept
		// the next event without waiting.
		done := make(chan error, 1)
		go func() { done <- h.ConsumeMessage(ctx, buildMsg(executionTask("tid-b"))) }()
		select {
		case err := <-done:
			Expect(err).To(BeNil())
		case <-time.After(2 * time.Second):
			Fail("ConsumeMessage blocked while a start was hanging")
		}

		close(unblock)
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(2))
	})

	It("starts a task once when the same event arrives twice", func() {
		unblock := make(chan struct{})
		fakeSpawner.SpawnJobCalls(func(
			ctx context.Context, task lib.Task, config pkg.AgentConfiguration, sessionID string, _ *spawner.LockInfo,
		) (string, error) {
			<-unblock
			return "job-1", nil
		})
		h := newHandler(handler.WithStartWorkers(2))
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()
		go func() { _ = h.RunStartWorker(workerCtx) }()

		Expect(h.ConsumeMessage(ctx, buildMsg(executionTask("tid-c")))).To(BeNil())
		Expect(h.ConsumeMessage(ctx, buildMsg(executionTask("tid-c")))).To(BeNil())
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))
		Consistently(fakeSpawner.SpawnJobCallCount, 200*time.Millisecond).Should(Equal(1))

		close(unblock)
		Consistently(fakeSpawner.SpawnJobCallCount, 200*time.Millisecond).Should(Equal(1))
	})

	It("keeps a repeated snapshot that arrived during a failed start for the next start", func() {
		unblock := make(chan struct{})
		var calls atomic.Int32
		fakeSpawner.SpawnJobCalls(func(
			ctx context.Context, task lib.Task, config pkg.AgentConfiguration, sessionID string, _ *spawner.LockInfo,
		) (string, error) {
			if calls.Add(1) == 1 {
				<-unblock
				return "", errors.New("spawn failed")
			}
			return "job-1", nil
		})
		h := newHandler(handler.WithStartWorkers(1))
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()

		Expect(h.ConsumeMessage(ctx, buildMsg(executionTask("tid-j")))).To(BeNil())
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))
		// The same snapshot arriving while the first start is in flight is kept
		// pending, so a failed start retries it instead of losing it.
		Expect(h.ConsumeMessage(ctx, buildMsg(executionTask("tid-j")))).To(BeNil())
		close(unblock)
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(2))
	})

	It("runs starts of different assignees in parallel", func() {
		unblock := make(chan struct{})
		fakeSpawner.SpawnJobCalls(func(
			ctx context.Context, task lib.Task, config pkg.AgentConfiguration, sessionID string, _ *spawner.LockInfo,
		) (string, error) {
			<-unblock
			return "job-1", nil
		})
		fakeResolver.ResolveCalls(func(
			ctx context.Context, assignee string,
		) (pkg.AgentConfiguration, error) {
			return pkg.AgentConfiguration{Assignee: assignee, Image: "my-image:latest"}, nil
		})
		h := newHandler(handler.WithStartWorkers(4))
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		for i := 0; i < 4; i++ {
			go func() { _ = h.RunStartWorker(workerCtx) }()
		}
		for _, assignee := range []string{"a1", "a2", "a3", "a4"} {
			task := executionTask("tid-" + assignee)
			task.Frontmatter["assignee"] = assignee
			Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())
		}
		// Four starters each hold their own assignee's lock, so all four starts
		// run concurrently: the per-assignee lock is the only serialiser.
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(4))
		close(unblock)
	})

	It("gives each candidate its own deadline, not the pass deadline", func() {
		deadlines := make(chan time.Time, 1)
		fakeSpawner.SpawnJobCalls(func(
			ctx context.Context, task lib.Task, config pkg.AgentConfiguration, sessionID string, _ *spawner.LockInfo,
		) (string, error) {
			deadline, _ := ctx.Deadline()
			deadlines <- deadline
			return "job-1", nil
		})
		h := newHandler(
			handler.WithStartWorkers(1),
			handler.WithCandidateTimeout(30*time.Second),
		)
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()

		Expect(h.ConsumeMessage(ctx, buildMsg(executionTask("tid-d")))).To(BeNil())
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))
		var deadline time.Time
		Eventually(deadlines).Should(Receive(&deadline))
		Expect(deadline.IsZero()).To(BeFalse())
		Expect(time.Until(deadline)).To(BeNumerically(">", 10*time.Second))
	})

	It("skips a stale in_progress event when the view shows the task finished", func() {
		// Old in_progress event, task finished since (the view is authoritative),
		// vault index unavailable and no success record: only the starter's
		// re-check against the view stops the spawn.
		stale := executionTask("tid-f")
		fresh := lib.Task{
			TaskIdentifier: stale.TaskIdentifier,
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "completed",
				"phase":    string(domain.TaskPhaseDone),
				"assignee": "claude",
				"stage":    "prod",
			},
		}
		fakeView.GetReturns(fresh, true)
		h := newHandler(handler.WithStartWorkers(1))

		Expect(h.ConsumeMessage(ctx, buildMsg(stale))).To(BeNil())
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()

		Consistently(fakeSpawner.SpawnJobCallCount, 300*time.Millisecond).Should(Equal(0))
	})

	It(
		"skips an old planning event without last_result_status when the view shows the task completed",
		func() {
			// The old event is at planning with no
			// last_result_status; the task is completed/done in the view; the vault
			// index is unreadable (no index client here, fail-open). The starter's
			// re-check must skip the start before the spawn path runs.
			stale := lib.Task{
				TaskIdentifier: "03582aa8-50be-5cb8-adf9-50bef8dcd051",
				Vault:          testTaskVault,
				Frontmatter: lib.TaskFrontmatter{
					"status":   "in_progress",
					"phase":    string(domain.TaskPhasePlanning),
					"assignee": "claude",
					"stage":    "prod",
				},
			}
			fresh := lib.Task{
				TaskIdentifier: stale.TaskIdentifier,
				Vault:          testTaskVault,
				Frontmatter: lib.TaskFrontmatter{
					"status":             "completed",
					"phase":              string(domain.TaskPhaseDone),
					"assignee":           "claude",
					"stage":              "prod",
					"last_result_status": "done",
				},
			}
			fakeView.GetReturns(fresh, true)
			h := newHandler(handler.WithStartWorkers(1))

			Expect(h.ConsumeMessage(ctx, buildMsg(stale))).To(BeNil())
			workerCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			go func() { _ = h.RunStartWorker(workerCtx) }()

			Consistently(fakeSpawner.SpawnJobCallCount, 300*time.Millisecond).Should(Equal(0))
		},
	)

	It("does not count a queued reconcile candidate as redriven until it is started", func() {
		task := lib.Task{
			TaskIdentifier: "tid-g",
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhasePlanning),
				"assignee": "claude",
				"stage":    "prod",
			},
		}
		fakeView.SnapshotReturns([]lib.Task{task})
		before := testutil.ToFloat64(metrics.ReconcileRedrivenTotal)
		h := newHandler(handler.WithStartWorkers(1))

		Expect(h.ReconcileOnce(ctx)).To(BeNil())
		Expect(testutil.ToFloat64(metrics.ReconcileRedrivenTotal)).To(Equal(before))

		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))
		Eventually(func() float64 {
			return testutil.ToFloat64(metrics.ReconcileRedrivenTotal)
		}).Should(Equal(before + 1))
	})

	It("drops a queued reconcile candidate whose deferred epoch was bumped", func() {
		task := lib.Task{
			TaskIdentifier: "tid-h",
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhasePlanning),
				"assignee": "claude",
				"stage":    "prod",
			},
		}
		fakeView.SnapshotReturns([]lib.Task{task})
		h := newHandler(handler.WithStartWorkers(1))
		Expect(h.ReconcileOnce(ctx)).To(BeNil())

		// A skipped event for the same task evicts its deferred state and bumps
		// the epoch the queued candidate was pinned to.
		skipped := lib.Task{
			TaskIdentifier: task.TaskIdentifier,
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "todo",
				"phase":    string(domain.TaskPhasePlanning),
				"assignee": "claude",
				"stage":    "prod",
			},
		}
		Expect(h.ConsumeMessage(ctx, buildMsg(skipped))).To(BeNil())

		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()
		Consistently(fakeSpawner.SpawnJobCallCount, 300*time.Millisecond).Should(Equal(0))
	})

	It("reconcile hands its candidate to the queue instead of starting it inline", func() {
		task := lib.Task{
			TaskIdentifier: "tid-e",
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhasePlanning),
				"assignee": "claude",
				"stage":    "prod",
			},
		}
		fakeView.SnapshotReturns([]lib.Task{task})
		h := newHandler(handler.WithStartWorkers(1))

		Expect(h.ReconcileOnce(ctx)).To(BeNil())
		// The reconcile pass only queued the candidate: nothing started yet.
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))

		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))
	})

	It("queues a released task in planning without a job again", func() {
		// The released/fenced shape: planning, assignee set, no current_job.
		task := lib.Task{
			TaskIdentifier: "d70c5307-198f-5801-9dd3-36fde1f4681d",
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhasePlanning),
				"assignee": "claude",
				"stage":    "prod",
			},
		}
		fakeView.SnapshotReturns([]lib.Task{task})
		h := newHandler(handler.WithStartWorkers(1))

		Expect(h.ReconcileOnce(ctx)).To(BeNil())
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))

		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { _ = h.RunStartWorker(workerCtx) }()
		Eventually(fakeSpawner.SpawnJobCallCount).Should(Equal(1))
		_, spawnedTask, _, _, _ := fakeSpawner.SpawnJobArgsForCall(0)
		Expect(string(spawnedTask.TaskIdentifier)).To(Equal("d70c5307-198f-5801-9dd3-36fde1f4681d"))
	})
})

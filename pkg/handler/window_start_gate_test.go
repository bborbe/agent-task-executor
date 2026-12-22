// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler_test

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/IBM/sarama"
	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	"github.com/bborbe/vault-cli/pkg/domain"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

var _ = Describe("run window start gate", func() {
	var (
		ctx                 context.Context
		fakeSpawner         *mocks.FakeJobSpawner
		fakeResolver        *mocks.FakeConfigResolver
		fakeResultPublisher *mocks.FakeResultPublisher
		fakeView            *mocks.FakeTaskView
		taskStore           *pkg.TaskStore
		clock               libtime.CurrentDateTime
		h                   handler.TaskEventHandler
		window              *agentv1.RunWindow
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakeSpawner = new(mocks.FakeJobSpawner)
		fakeSpawner.IsJobActiveReturns(false, nil)
		fakeSpawner.ListActiveJobsReturns(map[lib.TaskIdentifier]bool{}, nil)
		fakeSpawner.CountActiveJobsReturns(0, nil)
		fakeSpawner.SpawnJobReturns("job-window-1", nil)
		fakeResolver = new(mocks.FakeConfigResolver)
		window = &agentv1.RunWindow{
			Timezone:      "Europe/Berlin",
			WeekdayStart:  "20:00",
			WeekdayEnd:    "06:00",
			WeekendAllDay: true,
		}
		fakeResolver.ResolveReturns(
			pkg.AgentConfiguration{
				Assignee:  "claude",
				Image:     "my-image:latest",
				RunWindow: window,
			},
			nil,
		)
		fakeResultPublisher = new(mocks.FakeResultPublisher)
		fakeView = new(mocks.FakeTaskView)
		fakeView.ReadyReturns(true)
		fakeView.SnapshotReturns(nil)
		fakeView.GetReturns(lib.Task{}, false)
		taskStore = pkg.NewTaskStore()
		clock = libtime.NewCurrentDateTime()
		h = handler.NewTaskEventHandler(
			fakeSpawner,
			"dev",
			base.Branch("prod"),
			"",
			true,
			true,
			fakeResolver,
			fakeResultPublisher,
			taskStore,
			clock,
			fakeView,
			testTaskVault,
			handler.DefaultReconcilePassTimeout,
			handler.DefaultReconcileInterval,
			pkg.ClaimModeOff,
			nil,
		)
	})

	buildTask := func(extra lib.TaskFrontmatter) lib.Task {
		fm := lib.TaskFrontmatter{
			"status":   "in_progress",
			"phase":    string(domain.TaskPhaseExecution),
			"assignee": "claude",
		}
		for k, v := range extra {
			fm[k] = v
		}
		return lib.Task{
			TaskIdentifier: "tid-window-start",
			Vault:          testTaskVault,
			Frontmatter:    fm,
		}
	}

	buildMsg := func(task lib.Task) *sarama.ConsumerMessage {
		value, err := json.Marshal(task)
		Expect(err).To(BeNil())
		return &sarama.ConsumerMessage{Value: value}
	}

	windowMetric := func() float64 {
		return testutil.ToFloat64(
			metrics.TaskEventsTotal.WithLabelValues("skipped_window_started"),
		)
	}

	It("suppresses a spawn when job_started_at falls inside the current run window", func() {
		// Tuesday 2026-12-22 21:30 CET (20:30Z) is inside the 20:00–06:00 window.
		clock.SetNow(libtimetest.ParseDateTime("2026-12-22T20:30:00Z"))
		task := buildTask(lib.TaskFrontmatter{"job_started_at": "2026-12-22T20:10:00Z"})

		before := windowMetric()
		out := deferredGateCaptureStderr(func() {
			Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())
		})

		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
		Expect(fakeResultPublisher.Invocations()).To(BeEmpty())
		Expect(windowMetric() - before).To(Equal(float64(1)))
		Expect(out).To(ContainSubstring(
			"event=spawn_suppressed_window_started task=tid-window-start " +
				"job_started_at=2026-12-22T20:10:00Z window_start=2026-12-22T19:00:00Z",
		))
	})

	It("spawns when job_started_at is before the current run window", func() {
		clock.SetNow(libtimetest.ParseDateTime("2026-12-22T20:30:00Z"))
		task := buildTask(lib.TaskFrontmatter{"job_started_at": "2026-12-21T20:00:00Z"})

		before := windowMetric()
		Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())

		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
		Expect(windowMetric() - before).To(Equal(float64(0)))
	})

	It("spawns when the task has never started", func() {
		clock.SetNow(libtimetest.ParseDateTime("2026-12-22T20:30:00Z"))
		task := buildTask(nil)

		before := windowMetric()
		Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())

		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
		Expect(windowMetric() - before).To(Equal(float64(0)))
	})

	It("spawns when the agent has no run window", func() {
		fakeResolver.ResolveReturns(
			pkg.AgentConfiguration{Assignee: "claude", Image: "my-image:latest"},
			nil,
		)
		clock.SetNow(libtimetest.ParseDateTime("2026-12-22T20:30:00Z"))
		task := buildTask(lib.TaskFrontmatter{"job_started_at": "2026-12-22T20:10:00Z"})

		Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())

		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
	})

	It("re-drives the task in the next run window", func() {
		clock.SetNow(libtimetest.ParseDateTime("2026-12-22T20:30:00Z"))
		task := buildTask(lib.TaskFrontmatter{"job_started_at": "2026-12-22T20:10:00Z"})

		Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))

		// Wednesday 2026-12-23 21:30 CET (20:30Z): the next window.
		clock.SetNow(libtimetest.ParseDateTime("2026-12-23T20:30:00Z"))
		Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())

		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
	})

	It("does not log the suppression when the window gate admits", func() {
		clock.SetNow(libtimetest.ParseDateTime("2026-12-22T20:30:00Z"))
		task := buildTask(lib.TaskFrontmatter{"job_started_at": "2026-12-21T20:00:00Z"})

		out := deferredGateCaptureStderr(func() {
			Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(BeNil())
		})

		Expect(strings.Contains(out, "spawn_suppressed_window_started")).To(BeFalse())
	})
})

// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler_test

import (
	"context"
	"encoding/json"

	"github.com/IBM/sarama"
	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/handler"
)

// A task's own run window replaces its agent's window at admission and at the
// Job deadline, and only when the operator set it. These specs drive a real
// event through ConsumeMessage with the factory's night window on the agent.
var _ = Describe("TaskEventHandler task run window", func() {
	var (
		ctx             context.Context
		fakeSpawner     *mocks.FakeJobSpawner
		fakeResolver    *mocks.FakeConfigResolver
		currentDateTime libtime.CurrentDateTime
		h               handler.TaskEventHandler
		running         int
	)

	agentWindow := &agentv1.RunWindow{
		Timezone:      "Europe/Berlin",
		WeekdayStart:  "20:00",
		WeekdayEnd:    "06:00",
		WeekendAllDay: true,
	}
	alwaysOpen := map[string]interface{}{
		"timezone":        "Europe/Berlin",
		"weekday_start":   "00:00",
		"weekday_end":     "00:00",
		"weekend_all_day": true,
	}

	BeforeEach(func() {
		ctx = context.Background()
		fakeSpawner = new(mocks.FakeJobSpawner)
		fakeResolver = &mocks.FakeConfigResolver{}
		fakeResolver.ResolveReturns(
			pkg.AgentConfiguration{
				Assignee:          "claude",
				Image:             "my-image:latest",
				MaxConcurrentJobs: 1,
				RunBudgetSeconds:  7200,
				RunWindow:         agentWindow,
			},
			nil,
		)
		running = 0
		fakeSpawner.ListActiveJobsStub = func(
			context.Context, libk8s.Namespace, string,
		) (map[lib.TaskIdentifier]bool, error) {
			return activeJobs(running), nil
		}
		fakeSpawner.SpawnJobReturns("job-admitted", nil)
		fakeView := &mocks.FakeTaskView{}
		fakeView.ReadyReturns(true)
		fakeView.SnapshotReturns(nil)
		fakeView.GetReturns(lib.Task{}, false)
		currentDateTime = libtime.NewCurrentDateTime()
		// Monday 2026-12-21 15:00 Europe/Berlin: business hours, the agent's window is closed.
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-12-21T14:00:00Z"))
		h = handler.NewTaskEventHandler(
			fakeSpawner,
			"dev",
			base.Branch("prod"),
			"",
			true,
			true,
			fakeResolver,
			&mocks.FakeResultPublisher{},
			pkg.NewTaskStore(),
			currentDateTime,
			fakeView,
			testTaskVault,
			handler.DefaultReconcilePassTimeout,
			handler.DefaultReconcileInterval,
			pkg.ClaimModeOff,
			nil,
		)
	})

	consume := func(task lib.Task) {
		value, err := json.Marshal(task)
		Expect(err).To(BeNil())
		Expect(h.ConsumeMessage(ctx, &sarama.ConsumerMessage{Value: value})).To(Succeed())
	}

	It("spawns a task with an operator-set always-open window outside the agent's window", func() {
		task := buildQueueTask("tid-window", "")
		task.Frontmatter["run_window"] = alwaysOpen
		task.Frontmatter["run_window_set_by"] = "operator"
		consume(task)

		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
		_, _, spawnConfig, _, _ := fakeSpawner.SpawnJobArgsForCall(0)
		// The Job is spawned with the task's window, so its deadline is not cut
		// at the agent's window close.
		Expect(spawnConfig.RunWindow).NotTo(BeNil())
		Expect(spawnConfig.RunWindow.WeekdayStart).To(Equal("00:00"))
		Expect(spawnConfig.RunWindow.WeekendAllDay).To(BeTrue())
		Expect(spawnConfig.RunWindow).NotTo(BeIdenticalTo(agentWindow))
	})

	It("defers a task with no window of its own, exactly as before", func() {
		consume(buildQueueTask("tid-plain", ""))
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
	})

	It("defers a task whose window was set by an agent", func() {
		task := buildQueueTask("tid-agent-set", "")
		task.Frontmatter["run_window"] = alwaysOpen
		task.Frontmatter["run_window_set_by"] = "claude"
		consume(task)
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
	})

	It("defers a task whose operator-set window is malformed", func() {
		task := buildQueueTask("tid-malformed", "")
		task.Frontmatter["run_window"] = map[string]interface{}{
			"weekday_start": "nine", "weekday_end": "18:00",
		}
		task.Frontmatter["run_window_set_by"] = "operator"
		consume(task)
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
	})

	It("still holds the concurrency cap for a task with its own window", func() {
		running = 1
		task := buildQueueTask("tid-window-at-cap", "")
		task.Frontmatter["run_window"] = alwaysOpen
		task.Frontmatter["run_window_set_by"] = "operator"
		consume(task)
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
	})

	It("re-drives a deferred task when its own window opens, before the agent's does", func() {
		task := buildQueueTask("tid-afternoon", "")
		task.Frontmatter["run_window"] = map[string]interface{}{
			"timezone": "Europe/Berlin", "weekday_start": "16:00", "weekday_end": "18:00",
		}
		task.Frontmatter["run_window_set_by"] = "operator"
		consume(task) // 15:00: the task's window is not open yet
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))

		// 16:01 Berlin: the task's window is open, the agent's opens only at 20:00.
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-12-21T15:01:00Z"))
		Expect(h.EvalDeferredRespawns(ctx)).To(Succeed())
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
	})

	It("spawns an unflagged task with the agent's window once that window is open", func() {
		// Monday 2026-12-21 20:05 Europe/Berlin.
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-12-21T19:05:00Z"))
		consume(buildQueueTask("tid-plain-night", ""))
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
		_, _, spawnConfig, _, _ := fakeSpawner.SpawnJobArgsForCall(0)
		Expect(spawnConfig.RunWindow).To(BeIdenticalTo(agentWindow))
	})
})

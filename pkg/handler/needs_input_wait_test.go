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
	libtime "github.com/bborbe/time"
	"github.com/bborbe/vault/pkg/domain"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// A task whose latest saved result is needs_input waits for a person: the
// deliverer clears the assignee so it surfaces in the operator inbox, and the
// executor must not start it again on its own. The spawn funnel is the path
// every event and every floor re-drive passes through, so the gate is asserted
// here on the Kafka path as well as on the reconcile floor
// (task_reconcile_test.go, "needs_input waits for a person").
var _ = Describe("needs_input waits for a person on the spawn path", func() {
	var (
		ctx                 context.Context
		fakeSpawner         *mocks.FakeJobSpawner
		fakeResolver        *mocks.FakeConfigResolver
		fakeResultPublisher *mocks.FakeResultPublisher
		fakeView            *mocks.FakeTaskView
		taskStore           *pkg.TaskStore
		currentDateTime     libtime.CurrentDateTime
		h                   handler.TaskEventHandler
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakeSpawner = new(mocks.FakeJobSpawner)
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
			currentDateTime,
			fakeView,
			testTaskVault,
			handler.DefaultReconcilePassTimeout,
			handler.DefaultReconcileInterval,
			pkg.ClaimModeOff,
			nil,
		)
	})

	buildMsg := func(task lib.Task) *sarama.ConsumerMessage {
		if task.Vault == "" {
			task.Vault = testTaskVault
		}
		value, err := json.Marshal(task)
		Expect(err).To(BeNil())
		return &sarama.ConsumerMessage{Value: value}
	}

	It("does not spawn a needs_input task that is waiting for a person", func() {
		// A needs_input result leaves the task waiting for a person; the spawn
		// funnel must not start it again, even when the agent's result payload
		// still carried the named assignee.
		fakeSpawner.IsJobActiveReturns(false, nil)
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("tid-needs-input"),
			Frontmatter: lib.TaskFrontmatter{
				"status":             "in_progress",
				"phase":              string(domain.TaskPhaseExecution),
				"assignee":           "claude",
				"last_result_status": string(lib.AgentStatusNeedsInput),
				"trigger_count":      2,
			},
			Content: lib.TaskContent("waiting for a person"),
		}

		before := testutil.ToFloat64(
			metrics.TaskEventsTotal.WithLabelValues("skipped_needs_input"),
		)
		err := h.ConsumeMessage(ctx, buildMsg(task))
		Expect(err).To(BeNil())
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
		Expect(testutil.ToFloat64(
			metrics.TaskEventsTotal.WithLabelValues("skipped_needs_input"),
		)).To(Equal(before + 1))
	})

	It("spawns a needs_input task again after an operator re-delegation", func() {
		// The operator re-delegation resets trigger_count to 0 (the controller's
		// empty -> named assignee transition); the task may run.
		fakeSpawner.IsJobActiveReturns(false, nil)
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("tid-redelegated"),
			Frontmatter: lib.TaskFrontmatter{
				"status":             "in_progress",
				"phase":              string(domain.TaskPhaseExecution),
				"assignee":           "claude",
				"last_result_status": string(lib.AgentStatusNeedsInput),
				"trigger_count":      0,
			},
			Content: lib.TaskContent("fixed by a person"),
		}

		err := h.ConsumeMessage(ctx, buildMsg(task))
		Expect(err).To(BeNil())
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(1))
	})
})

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
	"github.com/bborbe/vault-cli/pkg/domain"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// A dev-stage record whose assignee exists only on dev must not raise
// AgentUnknownAssignee on prod. The stage filter therefore sits above Config
// resolution on both paths: a task for another stage is not this executor's to
// resolve, so its assignee is never counted as a skipped_unknown_assignee.
var _ = Describe("Stage filter before Config resolution", func() {
	var (
		ctx                 context.Context
		fakeSpawner         *mocks.FakeJobSpawner
		fakeResolver        *mocks.FakeConfigResolver
		fakeResultPublisher *mocks.FakeResultPublisher
		fakeView            *mocks.FakeTaskView
		taskStore           *pkg.TaskStore
		h                   handler.TaskEventHandler
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakeSpawner = new(mocks.FakeJobSpawner)
		fakeResolver = &mocks.FakeConfigResolver{}
		fakeResolver.ResolveReturns(
			pkg.AgentConfiguration{},
			pkg.ErrConfigNotFound,
		)
		fakeResultPublisher = &mocks.FakeResultPublisher{}
		fakeView = &mocks.FakeTaskView{}
		fakeView.ReadyReturns(true)
		fakeView.SnapshotReturns(nil)
		fakeView.GetReturns(lib.Task{}, false)
		taskStore = pkg.NewTaskStore()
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
			libtime.NewCurrentDateTime(),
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

	devStageUnknownAssignee := func(id string) lib.Task {
		return lib.Task{
			TaskIdentifier: lib.TaskIdentifier(id),
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhaseExecution),
				"assignee": "a2a-worker-8b4067ea18fcf149",
				"stage":    "dev",
			},
		}
	}

	It("does not count a dev-stage unknown assignee on the Kafka path", func() {
		before := testutil.ToFloat64(
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues("a2a-worker-8b4067ea18fcf149"),
		)
		beforeStage := testutil.ToFloat64(
			metrics.TaskEventsTotal.WithLabelValues("skipped_stage"),
		)

		Expect(
			h.ConsumeMessage(ctx, buildMsg(devStageUnknownAssignee("tid-dev-unknown"))),
		).To(Succeed())

		Expect(fakeResolver.ResolveCallCount()).To(Equal(0))
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
		Expect(testutil.ToFloat64(
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues("a2a-worker-8b4067ea18fcf149"),
		)).To(Equal(before))
		Expect(testutil.ToFloat64(
			metrics.TaskEventsTotal.WithLabelValues("skipped_stage"),
		)).To(Equal(beforeStage + 1))
	})

	It("does not count a dev-stage unknown assignee on the reconcile path", func() {
		fakeView.SnapshotReturns([]lib.Task{devStageUnknownAssignee("tid-dev-unknown-reconcile")})

		before := testutil.ToFloat64(
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues("a2a-worker-8b4067ea18fcf149"),
		)
		beforeStage := testutil.ToFloat64(
			metrics.ReconcileRefusedTotal.WithLabelValues(
				metrics.ReconcileRefusedGateStageMismatch,
			),
		)

		Expect(h.ReconcileOnce(ctx)).To(Succeed())

		Expect(fakeResolver.ResolveCallCount()).To(Equal(0))
		Expect(fakeSpawner.SpawnJobCallCount()).To(Equal(0))
		Expect(testutil.ToFloat64(
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues("a2a-worker-8b4067ea18fcf149"),
		)).To(Equal(before))
		Expect(testutil.ToFloat64(
			metrics.ReconcileRefusedTotal.WithLabelValues(
				metrics.ReconcileRefusedGateStageMismatch,
			),
		)).To(Equal(beforeStage + 1))
	})

	It("still counts an unknown assignee on this executor's own stage", func() {
		task := lib.Task{
			TaskIdentifier: "tid-prod-unknown",
			Vault:          testTaskVault,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"phase":    string(domain.TaskPhaseExecution),
				"assignee": "a2a-worker-8b4067ea18fcf149",
				"stage":    "prod",
			},
		}

		before := testutil.ToFloat64(
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues("a2a-worker-8b4067ea18fcf149"),
		)

		Expect(h.ConsumeMessage(ctx, buildMsg(task))).To(Succeed())

		Expect(testutil.ToFloat64(
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues("a2a-worker-8b4067ea18fcf149"),
		)).To(Equal(before + 1))
	})
})

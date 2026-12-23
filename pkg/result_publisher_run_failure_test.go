// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"

	lib "github.com/bborbe/agent"
	taskcmd "github.com/bborbe/agent/command/task"
	"github.com/bborbe/cqrs/base"
	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg"
)

var _ = Describe("ResultPublisher PublishRunFailure", func() {
	var (
		ctx             context.Context
		publisher       pkg.ResultPublisher
		currentDateTime libtime.CurrentDateTime
		producer        *capturingSyncProducer
	)

	BeforeEach(func() {
		ctx = context.Background()
		currentDateTime = libtime.NewCurrentDateTime()
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-04-18T12:00:00Z"))
		producer = &capturingSyncProducer{}
		publisher = pkg.NewResultPublisher(
			producer,
			base.TopicPrefix("develop"),
			currentDateTime,
			nil,
			nil,
		)
	})

	It("writes the failure record without touching trigger_count or max_triggers", func() {
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("test-task-run-failure"),
			Frontmatter: lib.TaskFrontmatter{
				"status":             "in_progress",
				"phase":              "execution",
				"current_job":        "job-fenced",
				"last_result_status": "done",
				"trigger_count":      2,
			},
		}
		err := publisher.PublishRunFailure(ctx, task, "job-fenced", "claim_fenced")
		Expect(err).NotTo(HaveOccurred())

		Expect(producer.messages).To(HaveLen(1))
		operation, cmd := decodeUpdateFrontmatterCommand(producer.messages[0])
		Expect(string(operation)).To(
			Equal(string(taskcmd.UpdateFrontmatterCommandOperation)),
		)
		Expect(cmd.Updates["current_job"]).To(Equal(""))
		Expect(cmd.Updates["last_result_status"]).To(Equal("failed"))
		_, hasTriggerCount := cmd.Updates["trigger_count"]
		Expect(hasTriggerCount).To(BeFalse(), "a fenced run must not count toward the cap")
		_, hasMaxTriggers := cmd.Updates["max_triggers"]
		Expect(hasMaxTriggers).To(BeFalse(), "a fenced run must not arm the crash class")
		_, hasPhase := cmd.Updates["phase"]
		Expect(hasPhase).To(BeFalse())
		Expect(cmd.Body).NotTo(BeNil())
		Expect(cmd.Body.Heading).To(Equal("## Failure"))
		Expect(cmd.Body.Section).To(ContainSubstring("- **Job:** job-fenced"))
		Expect(cmd.Body.Section).To(ContainSubstring("- **Reason:** claim_fenced"))
	})

	It("returns the send error so the lease manager retries", func() {
		failingProducer := &partialFailingSyncProducer{
			successCount: 0,
			err:          errors.New(context.Background(), "kafka: leader not available"),
		}
		failingPublisher := pkg.NewResultPublisher(
			failingProducer,
			base.TopicPrefix("develop"),
			currentDateTime,
			nil,
			nil,
		)
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("test-task-run-failure-fail"),
			Frontmatter:    lib.TaskFrontmatter{"status": "in_progress"},
		}
		Expect(failingPublisher.PublishRunFailure(
			ctx, task, "job-fenced", "claim_lost",
		)).To(HaveOccurred())
	})
})

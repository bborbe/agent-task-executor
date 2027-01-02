// Copyright (c) 2027 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"

	lib "github.com/bborbe/agent"
	taskcmd "github.com/bborbe/agent/command/task"
	"github.com/bborbe/cqrs/base"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg"
)

var _ = Describe("ResultPublisher session host", func() {
	spawn := func(
		cluster string, frontmatter lib.TaskFrontmatter,
	) taskcmd.UpdateFrontmatterCommand {
		ctx := context.Background()
		producer := &capturingSyncProducer{}
		currentDateTime := libtime.NewCurrentDateTime()
		publisher := pkg.NewResultPublisher(
			producer,
			base.TopicPrefix("develop"),
			currentDateTime,
			nil,
			nil,
			pkg.WithResultPublisherCluster(cluster),
		)
		Expect(publisher.PublishSpawnNotification(
			ctx,
			lib.Task{
				TaskIdentifier: lib.TaskIdentifier("test-task-session-host"),
				Frontmatter:    frontmatter,
				Content:        lib.TaskContent("do the work"),
			},
			"claude-20260418120000",
			"11111111-2222-3333-4444-555555555555",
		)).To(Succeed())
		Expect(producer.messages).To(HaveLen(1))
		_, cmd := decodeUpdateFrontmatterCommand(producer.messages[0])
		return cmd
	}

	It("records the cluster as the host of the session it stamps", func() {
		cmd := spawn("nukedev", lib.TaskFrontmatter{"status": "in_progress"})
		Expect(cmd.Updates["claude_session_id"]).
			To(Equal("11111111-2222-3333-4444-555555555555"))
		Expect(cmd.Updates["claude_session_host"]).To(Equal("k8s/nukedev"))
		Expect(cmd.Updates["current_job"]).To(Equal("claude-20260418120000"))
	})

	It("names no host for a session another machine created", func() {
		cmd := spawn("nukedev", lib.TaskFrontmatter{
			"status":            "in_progress",
			"claude_session_id": "99999999-8888-7777-6666-555555555555",
		})
		Expect(cmd.Updates).NotTo(HaveKey("claude_session_id"))
		Expect(cmd.Updates).NotTo(HaveKey("claude_session_host"))
	})

	It("names no host when the executor's cluster is not configured", func() {
		cmd := spawn("", lib.TaskFrontmatter{"status": "in_progress"})
		Expect(cmd.Updates).To(HaveKey("claude_session_id"))
		Expect(cmd.Updates).NotTo(HaveKey("claude_session_host"))
	})
})

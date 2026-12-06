// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	stderrors "errors"

	"github.com/IBM/sarama"
	libkafka "github.com/bborbe/kafka"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
)

var _ = Describe("DeadLetterTopicProvisioner", func() {
	var (
		ctx             context.Context
		admin           *mocks.FakeTopicAdmin
		provisioner     pkg.DeadLetterTopicProvisioner
		sourceTopic     libkafka.Topic
		deadLetterTopic libkafka.Topic
		sourceMeta      *sarama.TopicMetadata
		dlqMeta         *sarama.TopicMetadata
	)

	BeforeEach(func() {
		ctx = context.Background()
		admin = &mocks.FakeTopicAdmin{}
		sourceTopic = libkafka.Topic("develop-agent-task-v1-event")
		deadLetterTopic = libkafka.Topic("develop-agent-task-v1-dead-letter")
		provisioner = pkg.NewDeadLetterTopicProvisioner(admin, sourceTopic, deadLetterTopic)
		sourceMeta = &sarama.TopicMetadata{
			Err:  sarama.ErrNoError,
			Name: "develop-agent-task-v1-event",
			Partitions: []*sarama.PartitionMetadata{
				{ID: 0, Replicas: []int32{1, 2, 3}},
				{ID: 1, Replicas: []int32{1, 2, 3}},
			},
		}
		dlqMeta = &sarama.TopicMetadata{
			Err:  sarama.ErrUnknownTopicOrPartition,
			Name: "develop-agent-task-v1-dead-letter",
		}
	})

	It("creates the topic from the source shape when missing", func() {
		admin.DescribeTopicsReturnsOnCall(0, []*sarama.TopicMetadata{sourceMeta}, nil)
		admin.DescribeTopicsReturnsOnCall(1, []*sarama.TopicMetadata{dlqMeta}, nil)
		admin.DescribeConfigsReturns([]*sarama.ConfigResourceResult{{
			Configs: []sarama.ConfigEntry{{Name: "retention.ms", Value: "604800000"}},
		}}, nil)
		admin.CreateTopicReturns(nil)

		Expect(provisioner.Ensure(ctx)).To(Succeed())

		Expect(admin.CreateTopicCallCount()).To(Equal(1))
		topic, detail, validateOnly := admin.CreateTopicArgsForCall(0)
		Expect(topic).To(Equal("develop-agent-task-v1-dead-letter"))
		Expect(detail.NumPartitions).To(Equal(int32(2)))
		Expect(detail.ReplicationFactor).To(Equal(int16(3)))
		Expect(detail.ConfigEntries).To(HaveKey("retention.ms"))
		Expect(detail.ConfigEntries["retention.ms"]).NotTo(BeNil())
		Expect(*detail.ConfigEntries["retention.ms"]).To(Equal("604800000"))
		Expect(validateOnly).To(BeFalse())
	})

	It("does nothing when the topic already exists", func() {
		existsMeta := &sarama.TopicMetadata{
			Err:  sarama.ErrNoError,
			Name: "develop-agent-task-v1-dead-letter",
		}
		admin.DescribeTopicsReturns([]*sarama.TopicMetadata{existsMeta}, nil)

		Expect(provisioner.Ensure(ctx)).To(Succeed())

		Expect(admin.CreateTopicCallCount()).To(Equal(0))
	})

	It("errors and creates nothing when the source topic is missing", func() {
		unknownMeta := &sarama.TopicMetadata{
			Err:  sarama.ErrUnknownTopicOrPartition,
			Name: "develop-agent-task-v1-event",
		}
		admin.DescribeTopicsReturns([]*sarama.TopicMetadata{unknownMeta}, nil)

		err := provisioner.Ensure(ctx)
		Expect(err).To(HaveOccurred())
		Expect(admin.CreateTopicCallCount()).To(Equal(0))
	})

	It("treats already-exists as success", func() {
		admin.DescribeTopicsReturnsOnCall(0, []*sarama.TopicMetadata{sourceMeta}, nil)
		admin.DescribeTopicsReturnsOnCall(1, []*sarama.TopicMetadata{dlqMeta}, nil)
		admin.DescribeConfigsReturns([]*sarama.ConfigResourceResult{{}}, nil)
		admin.CreateTopicReturns(sarama.ErrTopicAlreadyExists)

		Expect(provisioner.Ensure(ctx)).To(Succeed())
	})

	It("returns the create error", func() {
		admin.DescribeTopicsReturnsOnCall(0, []*sarama.TopicMetadata{sourceMeta}, nil)
		admin.DescribeTopicsReturnsOnCall(1, []*sarama.TopicMetadata{dlqMeta}, nil)
		admin.DescribeConfigsReturns([]*sarama.ConfigResourceResult{{}}, nil)
		admin.CreateTopicReturns(stderrors.New("denied"))

		err := provisioner.Ensure(ctx)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("denied"))
	})

	It("still creates the topic when retention cannot be read", func() {
		admin.DescribeTopicsReturnsOnCall(0, []*sarama.TopicMetadata{sourceMeta}, nil)
		admin.DescribeTopicsReturnsOnCall(1, []*sarama.TopicMetadata{dlqMeta}, nil)
		admin.DescribeConfigsReturns(nil, stderrors.New("denied"))
		admin.CreateTopicReturns(nil)

		Expect(provisioner.Ensure(ctx)).To(Succeed())

		Expect(admin.CreateTopicCallCount()).To(Equal(1))
		_, detail, _ := admin.CreateTopicArgsForCall(0)
		Expect(detail.ConfigEntries).NotTo(HaveKey("retention.ms"))
	})
})

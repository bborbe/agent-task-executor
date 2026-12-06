// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"

	"github.com/IBM/sarama"
	"github.com/bborbe/errors"
	libkafka "github.com/bborbe/kafka"
	"github.com/golang/glog"
)

// deadLetterRetentionConfigKey is the topic config copied from the source
// topic onto the dead-letter topic so the two age out together.
const deadLetterRetentionConfigKey = "retention.ms"

//counterfeiter:generate -o ../mocks/topic_admin.go --fake-name FakeTopicAdmin . TopicAdmin

// TopicAdmin is the subset of sarama.ClusterAdmin the dead-letter topic
// provisioner needs. It is declared narrow so the provisioner can be tested
// without a broker.
type TopicAdmin interface {
	DescribeTopics(topics []string) ([]*sarama.TopicMetadata, error)
	DescribeConfigs(
		resources []*sarama.ConfigResource,
		options sarama.DescribeConfigsOptions,
	) ([]*sarama.ConfigResourceResult, error)
	CreateTopic(topic string, detail *sarama.TopicDetail, validateOnly bool) error
}

// DeadLetterTopicProvisioner ensures the dead-letter topic exists before the
// consumer can reach its first permanent skip. A missing topic must fail the
// deploy at startup, not re-arm the uncommitted offset as a crash loop.
type DeadLetterTopicProvisioner interface {
	// Ensure creates the dead-letter topic from the source topic's shape when it
	// is missing, and returns nil when it already exists.
	Ensure(ctx context.Context) error
}

// NewDeadLetterTopicProvisioner returns a provisioner that sizes the
// dead-letter topic like sourceTopic.
func NewDeadLetterTopicProvisioner(
	admin TopicAdmin,
	sourceTopic libkafka.Topic,
	deadLetterTopic libkafka.Topic,
) DeadLetterTopicProvisioner {
	return &deadLetterTopicProvisioner{
		admin:           admin,
		sourceTopic:     sourceTopic,
		deadLetterTopic: deadLetterTopic,
	}
}

type deadLetterTopicProvisioner struct {
	admin           TopicAdmin
	sourceTopic     libkafka.Topic
	deadLetterTopic libkafka.Topic
}

func (p *deadLetterTopicProvisioner) Ensure(ctx context.Context) error {
	source, err := p.describe(ctx, p.sourceTopic)
	if err != nil {
		return err
	}
	if source == nil {
		return errors.Errorf(ctx, "source topic %s does not exist", p.sourceTopic)
	}
	existing, err := p.describe(ctx, p.deadLetterTopic)
	if err != nil {
		return err
	}
	if existing != nil {
		glog.V(2).Infof("event=dead_letter_topic_ready topic=%s", p.deadLetterTopic)
		return nil
	}
	detail, err := p.topicDetail(ctx, source)
	if err != nil {
		return err
	}
	if err := p.admin.CreateTopic(string(p.deadLetterTopic), detail, false); err != nil {
		if errors.Is(err, sarama.ErrTopicAlreadyExists) {
			glog.V(2).Infof("event=dead_letter_topic_ready topic=%s", p.deadLetterTopic)
			return nil
		}
		return errors.Wrapf(ctx, err, "create dead-letter topic %s", p.deadLetterTopic)
	}
	glog.V(2).Infof(
		"event=dead_letter_topic_created topic=%s partitions=%d replication_factor=%d",
		p.deadLetterTopic,
		detail.NumPartitions,
		detail.ReplicationFactor,
	)
	return nil
}

// describe returns the topic metadata, or nil when the broker reports the
// topic as unknown.
func (p *deadLetterTopicProvisioner) describe(
	ctx context.Context,
	topic libkafka.Topic,
) (*sarama.TopicMetadata, error) {
	metadata, err := p.admin.DescribeTopics([]string{string(topic)})
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "describe topic %s", topic)
	}
	if len(metadata) != 1 || metadata[0] == nil {
		return nil, errors.Errorf(ctx, "describe topic %s: unexpected metadata", topic)
	}
	switch metadata[0].Err {
	case sarama.ErrNoError:
		return metadata[0], nil
	case sarama.ErrUnknownTopicOrPartition:
		return nil, nil
	default:
		return nil, errors.Wrapf(ctx, metadata[0].Err, "describe topic %s", topic)
	}
}

// topicDetail builds the dead-letter topic from the source topic's partition
// count and replication factor. Retention is copied when it can be read and is
// otherwise left to the broker default, so a denied config read does not block
// the topic the skip path needs.
func (p *deadLetterTopicProvisioner) topicDetail(
	ctx context.Context,
	source *sarama.TopicMetadata,
) (*sarama.TopicDetail, error) {
	if len(source.Partitions) == 0 {
		return nil, errors.Errorf(ctx, "source topic %s has no partitions", p.sourceTopic)
	}
	replicationFactor := int16(len(source.Partitions[0].Replicas)) //nolint:gosec // G115: fits
	if replicationFactor == 0 {
		return nil, errors.Errorf(
			ctx,
			"source topic %s partition 0 has no replicas",
			p.sourceTopic,
		)
	}
	detail := &sarama.TopicDetail{
		NumPartitions:     int32(len(source.Partitions)), //nolint:gosec // G115: fits
		ReplicationFactor: replicationFactor,
		ConfigEntries:     map[string]*string{},
	}
	retention, err := p.sourceRetention(ctx)
	if err != nil {
		glog.Warningf(
			"event=dead_letter_topic_retention_unavailable topic=%s err=%v",
			p.sourceTopic,
			err,
		)
		return detail, nil
	}
	if retention != "" {
		detail.ConfigEntries[deadLetterRetentionConfigKey] = &retention
	}
	return detail, nil
}

func (p *deadLetterTopicProvisioner) sourceRetention(
	ctx context.Context,
) (string, error) {
	results, err := p.admin.DescribeConfigs(
		[]*sarama.ConfigResource{{
			Type:        sarama.TopicResource,
			Name:        string(p.sourceTopic),
			ConfigNames: []string{deadLetterRetentionConfigKey},
		}},
		sarama.DescribeConfigsOptions{},
	)
	if err != nil {
		return "", errors.Wrapf(ctx, err, "describe configs for topic %s", p.sourceTopic)
	}
	if len(results) != 1 || results[0] == nil {
		return "", errors.Errorf(
			ctx,
			"describe configs for topic %s: unexpected result",
			p.sourceTopic,
		)
	}
	if results[0].ErrorCode != sarama.ErrNoError {
		return "", errors.Wrapf(
			ctx,
			results[0].ErrorCode,
			"describe configs for topic %s",
			p.sourceTopic,
		)
	}
	for _, entry := range results[0].Configs {
		if entry.Name == deadLetterRetentionConfigKey {
			return entry.Value, nil
		}
	}
	return "", nil
}

---
status: completed
spec: [bug-nuke-prod-dc]
summary: Added a startup dead-letter topic provisioner plus a shared DeadLetterTopic helper and EnsureDeadLetterTopic wiring, with tests and changelog; make precommit passes.
execution_id: 86e11375-64b8-5bf3-95fe-70a9fe68eea8-exec-073-spec-bug-nuke-prod-dc-dead-letter-topic-provisioner
dark-factory-version: dev
created: "2026-12-06T13:15:00Z"
queued: "2026-12-06T13:31:24Z"
started: "2026-12-06T13:31:25Z"
completed: "2026-12-06T13:47:31Z"
task: 86e11375-64b8-5bf3-95fe-70a9fe68eea8
---

# fix: ensure the dead-letter topic exists before the first permanent skip

<!--
OPEN QUESTIONS FOR THE REVIEWER (non-interactive run; resolved best-effort from the spec):

1. Runtime provisioning vs. external Strimzi KafkaTopic CR. This repository does
   not own broker provisioning: `docs/deployment-kafka-brokers.md` says runtime
   config and the Deployment live in `bborbe/trading`, and the `bborbe/cqrs/topic`
   package builds declarative Strimzi `KafkaTopic` resources rather than calling
   the broker. The spec's recommended fix is "provision ... on the broker", and the
   only place this repository can execute that is at startup through the Sarama
   admin API. This prompt therefore creates the topic at startup (and fails startup
   when it cannot). If the platform requires every topic to be a Strimzi CR in
   `bborbe/trading`, move the CREATE half there and keep only the DescribeTopics
   readiness check here. Confirm the chosen approach before approving.
2. Kafka ACLs. The executor's principal needs DESCRIBE on both
   `{TOPIC_PREFIX}-agent-task-v1-event` and `{TOPIC_PREFIX}-agent-task-v1-dead-letter`,
   and CREATE (cluster-level) only when the dead-letter topic is absent. A principal
   that already produces to the topic almost certainly has DESCRIBE; confirm it. If
   the principal lacks DESCRIBE, startup now fails with a clear error instead of
   crash-looping at the first skip — that is the intended fail-fast, but it is a
   startup behaviour change.
3. Empty-prefix naming. `DeadLetterTopic("")` yields `-agent-task-v1-dead-letter`
   (leading dash) while the empty-prefix source topic is `agent-task-v1-event` (no
   dash). This inconsistency predates this fix. The prompt preserves the current
   dead-letter name byte-for-byte and does NOT change the empty-prefix case; only
   `develop-` and `master-` are exercised. Confirm leaving the empty-prefix case
   alone is acceptable.
4. Copied settings. Partition count and replication factor are read from the source
   topic's metadata (replica count of partition 0); `retention.ms` is copied from the
   source topic's config. No other config is copied — the dead-letter topic is a plain
   delete topic, not compacted. Confirm `cleanup.policy` and other configs should stay
   at broker defaults.
-->

<summary>
- The executor gains a startup component that makes sure the dead-letter topic exists on the broker.
- When the topic is missing it is created with the same partition count and replication factor as the source event topic, plus the same retention.
- When the topic already exists nothing is created and startup proceeds normally.
- When the topic cannot be checked or created, startup fails with a clear error so a broken deploy stops instead of crash-looping on the first unprocessable task.
- Creating the topic that already exists (a race) is treated as success.
- A missing source topic is reported as an error instead of being silently tolerated.
- If the source topic's retention cannot be read, the topic is still created and a warning is logged.
- The dead-letter topic name keeps its current spelling for the develop and prod environments.
- The component is covered by unit tests driven through a narrow admin interface, so no broker is needed to run them.
</summary>

<objective>
Add an in-repository component that ensures the task dead-letter topic exists before the consumer can reach its first permanent skip. On prod the topic `master-agent-task-v1-dead-letter` was never provisioned, so the permanent-skip path's `SendMessage` returned `sarama.ErrUnknownTopicOrPartition`, the skip failed, and the uncommitted offset re-armed a consumer crash loop (Sentry `NUKE-PROD-DC`). The component provisions the topic from the source event topic's shape when it is absent and fails startup when it cannot, so the deploy fails fast instead of crash-looping.
</objective>

<context>
Read before editing:

- `pkg/dead_letter_publisher.go` — `NewKafkaDeadLetterPublisher` and the topic it writes to. The dead-letter topic is currently built in `pkg/factory/factory.go`'s `newDeadLetterPublisher` as `fmt.Sprintf("%s-agent-task-v1-dead-letter", topicPrefix)`. This prompt introduces one exported helper for that name and reuses it, so the publisher and the provisioner can never disagree.
- `pkg/factory/factory.go` — `newDeadLetterPublisher` (around line 310), `CreateConsumer` (the `handler.WithDeadLetterPublisher(newDeadLetterPublisher(...))` call around line 296), and the existing imports (`fmt`, `context`, `sarama`, `lib "github.com/bborbe/agent"`, `base`, `errors`, `libkafka`, `pkg`). `lib.TaskV1SchemaID.EventTopic(topicPrefix)` is already used at line 298 to build the source topic.
- `pkg/dead_letter_publisher_test.go` — the Ginkgo style and the hand-written `capturingSyncProducer` / `failingSyncProducer` doubles (package `pkg_test`).
- `pkg/suite_test.go` — the `pkg_test` Ginkgo suite entry point; a new `_test.go` file in `package pkg_test` is discovered by it.
- `pkg/factory/task_view_internal_test.go` and `pkg/factory/claim_lifecycle_internal_test.go` — plain-`testing` internal tests in `package factory` (there is no external Ginkgo suite in `pkg/factory`; internal Ginkgo specs are not discovered, so use plain `testing`).
- `pkg/k8s_connector_test.go` — carries the `//go:generate ... counterfeiter ... -generate` directive that processes `//counterfeiter:generate` comments in the `pkg` package.
- The Sarama admin API (module `github.com/IBM/sarama v1.61.1`; locate the source with `go env GOMODCACHE`, and confirm with `go doc github.com/IBM/sarama.ClusterAdmin`). The types and signatures this prompt relies on are:
  - `ClusterAdmin` (interface) has `DescribeTopics(topics []string) ([]*TopicMetadata, error)`, `DescribeConfigs(resources []*ConfigResource, options DescribeConfigsOptions) ([]*ConfigResourceResult, error)`, and `CreateTopic(topic string, detail *TopicDetail, validateOnly bool) error`. `NewClusterAdminFromClient(client Client) (ClusterAdmin, error)` builds it from an existing `sarama.Client`.
  - `TopicMetadata{Err KError, Name string, Partitions []*PartitionMetadata}`; `PartitionMetadata{ID int32, Replicas []int32}`.
  - `TopicDetail{NumPartitions int32, ReplicationFactor int16, ReplicaAssignment map[int32][]int32, ConfigEntries map[string]*string}`.
  - `ConfigResource{Type ConfigResourceType, Name string, ConfigNames []string}`; `TopicResource` is the topic `ConfigResourceType`.
  - `ConfigResourceResult{Type, Name string, ErrorCode KError, ErrorMsg string, Configs []ConfigEntry}`; `ConfigEntry{Name, Value string, ...}`.
  - `KError` constants `ErrNoError`, `ErrUnknownTopicOrPartition`, `ErrTopicAlreadyExists` are the values this prompt compares against.
- `docs/deployment-kafka-brokers.md` — how Kafka is configured today and the external ownership of the Deployment.

Reference guides (in-container paths):

- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md`
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-mocking-guide.md`
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md`
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md`
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-factory-pattern.md`
</context>

<requirements>
1. Create `pkg/dead_letter_topic.go` in `package pkg` with exactly this content (adjust the copyright year only if the repo convention differs; keep every signature, comment, and constant as written):

   ```go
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
   	replicationFactor := int16(len(source.Partitions[0].Replicas))
   	if replicationFactor == 0 {
   		return nil, errors.Errorf(
   			ctx,
   			"source topic %s partition 0 has no replicas",
   			p.sourceTopic,
   		)
   	}
   	detail := &sarama.TopicDetail{
   		NumPartitions:     int32(len(source.Partitions)),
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
   ```

   The `//counterfeiter:generate` line must be present verbatim: `make generate` (inside `make precommit`) removes `mocks/` and regenerates every fake from these directives, so a missing directive means a missing `mocks/topic_admin.go` and a failing test build.

2. In `pkg/factory/factory.go`, add the exported topic-name helper and make the existing publisher use it. Replace the body of `newDeadLetterPublisher` so it calls the helper, and add the helper next to it:

   ```go
   // DeadLetterTopic returns the topic a provably unprocessable task event is
   // recorded in for the given topic prefix.
   func DeadLetterTopic(topicPrefix base.TopicPrefix) libkafka.Topic {
   	return libkafka.Topic(fmt.Sprintf("%s-agent-task-v1-dead-letter", topicPrefix))
   }

   func newDeadLetterPublisher(
   	syncProducer libkafka.SyncProducer,
   	topicPrefix base.TopicPrefix,
   ) pkg.DeadLetterPublisher {
   	return pkg.NewKafkaDeadLetterPublisher(syncProducer, DeadLetterTopic(topicPrefix))
   }
   ```

   Keep `newDeadLetterPublisher` unexported and keep its doc comment. Do not change the topic string: `DeadLetterTopic` must reproduce the current `fmt.Sprintf("%s-agent-task-v1-dead-letter", topicPrefix)` byte-for-byte (including the leading dash for an empty prefix).

3. In `pkg/factory/factory.go`, add the startup entry point that builds the admin from the existing client and runs the provisioner. Do not close the admin: `ClusterAdmin.Close()` closes its underlying client, and this admin wraps the shared client the consumer and producer use.

   ```go
   // EnsureDeadLetterTopic ensures the dead-letter topic exists before the
   // consumer can reach its first permanent skip. A missing topic fails startup,
   // so the deploy fails instead of crash-looping on an uncommitted offset.
   func EnsureDeadLetterTopic(
   	ctx context.Context,
   	saramaClient sarama.Client,
   	topicPrefix base.TopicPrefix,
   ) error {
   	admin, err := sarama.NewClusterAdminFromClient(saramaClient)
   	if err != nil {
   		return errors.Wrapf(ctx, err, "create kafka cluster admin")
   	}
   	// Do NOT close admin here: ClusterAdmin.Close() closes its underlying client
   	// (sarama's clusterAdmin.Close calls ca.client.Close()), and this admin wraps
   	// the shared client the consumer, producer and task view all use. main.go
   	// closes that client when the process shuts down.
   	provisioner := pkg.NewDeadLetterTopicProvisioner(
   		admin,
   		lib.TaskV1SchemaID.EventTopic(topicPrefix),
   		DeadLetterTopic(topicPrefix),
   	)
   	if err := provisioner.Ensure(ctx); err != nil {
   		return errors.Wrapf(ctx, err, "ensure dead-letter topic")
   	}
   	return nil
   }
   ```

   All imports it needs (`context`, `sarama`, `base`, `errors`, `lib`, `pkg`) are already imported in `pkg/factory/factory.go`; do not add an import unless the compiler asks for one. This function is wired into `main.go` by the follow-up prompt; it may be unused here and that is fine (it is exported, so the unused-code linter does not fire).

4. Create `pkg/dead_letter_topic_test.go` in `package pkg_test` (Ginkgo, discovered by `pkg/suite_test.go`). Use `mocks "github.com/bborbe/agent-task-executor/mocks"` and the generated `mocks.FakeTopicAdmin`. Cover at least these cases, each with a fresh fake:

   - **Creates from the source shape when missing.** Source metadata: `Err: sarama.ErrNoError`, two partitions each with `Replicas: []int32{1, 2, 3}`. Dead-letter metadata: `Err: sarama.ErrUnknownTopicOrPartition`. `DescribeTopicsReturnsOnCall(0, []*sarama.TopicMetadata{sourceMeta}, nil)`, `DescribeTopicsReturnsOnCall(1, []*sarama.TopicMetadata{dlqMeta}, nil)`, where `sourceMeta` and `dlqMeta` are the `*sarama.TopicMetadata` values described above. `DescribeConfigsReturns([]*sarama.ConfigResourceResult{{Configs: []sarama.ConfigEntry{{Name: "retention.ms", Value: "604800000"}}}}, nil)`. `CreateTopicReturns(nil)`. Assert `CreateTopicCallCount() == 1`; from `CreateTopicArgsForCall(0)` assert the topic equals `"develop-agent-task-v1-dead-letter"`, `detail.NumPartitions == 2`, `detail.ReplicationFactor == 3`, `detail.ConfigEntries["retention.ms"]` is non-nil and `*value == "604800000"`, and `validateOnly == false`.
   - **Does nothing when the topic exists.** Both describe calls return `Err: sarama.ErrNoError` (e.g. `DescribeTopicsReturns([]*sarama.TopicMetadata{existsMeta}, nil)`). Assert `CreateTopicCallCount() == 0`.
   - **Errors and creates nothing when the source topic is missing.** First describe returns `Err: sarama.ErrUnknownTopicOrPartition` (e.g. `DescribeTopicsReturns([]*sarama.TopicMetadata{unknownMeta}, nil)`). Assert `Ensure` returns an error and `CreateTopicCallCount() == 0`.
   - **Treats already-exists as success.** Topic missing on describe; `CreateTopicReturns(sarama.ErrTopicAlreadyExists)`. Assert `Ensure` returns nil.
   - **Returns the create error.** Topic missing; `CreateTopicReturns(stderrors.New("denied"))`. Assert `Ensure` returns an error whose text contains `denied`.
   - **Still creates when retention cannot be read.** Topic missing; `DescribeConfigsReturns(nil, stderrors.New("denied"))`. Assert `Ensure` returns nil, `CreateTopicCallCount() == 1`, and the created `detail.ConfigEntries` has no `retention.ms` key.

   Build the `*sarama.TopicMetadata` values inline (e.g. `&sarama.TopicMetadata{Name: "develop-agent-task-v1-event", Partitions: []*sarama.PartitionMetadata{{ID: 0, Replicas: []int32{1, 2, 3}}}}`). Name the source and dead-letter topics in the test as the develop pair (`develop-agent-task-v1-event` / `develop-agent-task-v1-dead-letter`) to match the existing publisher test.

5. Create `pkg/factory/dead_letter_topic_internal_test.go` in `package factory`, plain `testing` (not Ginkgo). Add `TestDeadLetterTopic` that asserts `DeadLetterTopic(base.TopicPrefix("develop")).String() == "develop-agent-task-v1-dead-letter"` and `DeadLetterTopic(base.TopicPrefix("master")).String() == "master-agent-task-v1-dead-letter"`. This pins the prod name the bug is about. Do not assert the empty-prefix case.

6. Run `make precommit`. It runs `generate` before `test`, so `mocks/topic_admin.go` is regenerated from the new directive; never hand-edit files under `mocks/`.
</requirements>

<constraints>
- Do NOT change the dead-letter topic name for any prefix. `DeadLetterTopic` must equal the current `fmt.Sprintf("%s-agent-task-v1-dead-letter", topicPrefix)` exactly.
- Do NOT add a config field, feature flag, opt-out, metric, or env var. The spec asks for a startup provisioning/readiness step, nothing configurable.
- Do NOT change `pkg/dead_letter_publisher.go` behaviour or its tests. It keeps publishing to the topic it is given.
- Do NOT change the empty-prefix topic-name case (see open question 3). Only `develop`/`master` are asserted.
- Do NOT copy `cleanup.policy` or any config other than `retention.ms` onto the created topic.
- Do NOT call `admin.Close()` in `EnsureDeadLetterTopic`. `sarama.ClusterAdmin.Close()` closes its underlying `sarama.Client`, and that client is the shared one used by the consumer, producer and task view; closing it would break the running executor. The admin built by `NewClusterAdminFromClient` is a thin wrapper, so leaving it unclosed leaks nothing — `main.go` closes the shared client on shutdown.
- Do NOT hand-edit `mocks/topic_admin.go`; it is generated. Never run `go mod vendor`.
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass.
</constraints>

<verification>
Run from the repository root:

```bash
make precommit
test -f pkg/dead_letter_topic.go
grep -q 'counterfeiter:generate -o ../mocks/topic_admin.go' pkg/dead_letter_topic.go
test -f mocks/topic_admin.go
grep -q 'func DeadLetterTopic' pkg/factory/factory.go
grep -q 'func EnsureDeadLetterTopic' pkg/factory/factory.go
grep -q 'DeadLetterTopic(topicPrefix)' pkg/factory/factory.go
go test ./pkg/... ./pkg/factory/...
```

`make precommit` must pass. Each `grep -q` must succeed (exit 0). The final `go test` re-runs the `pkg` and `pkg/factory` suites after `generate` has produced the mock.
</verification>

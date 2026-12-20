---
status: completed
spec: [bug-nuke-dev-hz]
summary: Upgraded github.com/bborbe/kafka to v1.30.8, opted the task event consumer into out-of-range offset self-heal, added deterministic highwater boundary and option-wiring tests, and recorded the change under CHANGELOG Unreleased.
execution_id: 08d1b9d3-f19f-5509-a60c-45bfdfbfa156-exec-075-spec-bug-nuke-dev-hz-kafka-highwater-upgrade
dark-factory-version: dev
created: "2026-12-20T11:36:49Z"
queued: "2026-12-20T11:58:10Z"
started: "2026-12-20T11:58:12Z"
completed: "2026-12-20T12:04:02Z"
task: 08d1b9d3-f19f-5509-a60c-45bfdfbfa156
---

<!--
OPEN QUESTIONS FOR THE REVIEWER (non-interactive run; resolved best-effort from the spec):

1. The spec's Reproduction names `pkg/factory/factory.go:93` in this repository as the
   implicated source location. That line is a doc comment on `CreateClaimLifecycleRunFuncs`
   about run funcs blocking until ctx is done — it has nothing to do with Kafka offsets.
   The bug described (`combineConsumerGroupAndHighwaterMark` setting a trigger offset at
   `highwater-1` when the stored offset is ahead of the new cluster's highwater) lives in
   the external module `github.com/bborbe/kafka`, fixed in v1.30.8. This repository pinned
   v1.30.0, which has the bug, and its task event consumer uses the same
   `NewOffsetConsumerHighwaterMarks` path, so the in-repo deliverable is the dependency
   upgrade plus a regression pin.
2. The first half of the Recommended Fix — confirming the `SHARED_HISTORY_VERSION := v0.2.2`
   pin is deployed to the nuke-dev namespace for `core-account-history` and
   `core-strategy-history`, then resolving Sentry issue `NUKE-DEV-HZ` as fixed-in-release —
   is operator-side and lives in `bborbe/trading`, not this repository. It is excluded
   here and belongs on the spec's operator verification ladder.
3. The second half — "add offset/highwater diagnostics to the error message" — refers to
   the error text produced inside `github.com/bborbe/kafka`'s `createTriggerOffsets`. This
   repository cannot edit an external module's source and there is no honest in-repo
   equivalent, so it is excluded here and flagged for the reviewer (it needs a change in
   bborbe/kafka). The low-side hardening ("harden the low-side out-of-range stored-offset
   path") is done here by opting the task event consumer into the library's existing
   `WithAutoResetOffsetOutOfRange(true)` option (requirement 2).
-->

# Upgrade the Kafka library for the highwater trigger fix and pin the boundary

<summary>
- The executor's Kafka client library is upgraded to the release that treats a stored offset at or beyond the high-water mark as caught up.
- After a Kafka cutover or topic reset, the task event consumer's start-up trigger now fires instead of waiting for a message that never arrives.
- A consumer whose stored offset falls below the broker's retained oldest offset now resets to the oldest retained offset and keeps consuming, instead of failing the consumer run and taking the whole executor down.
- Regression tests pin both sides of the boundary: the start-up trigger fires when the stored offset is at or beyond the high-water mark, and still waits when the stored offset is behind it.
- A second test pins that the out-of-range self-heal option is actually applied to the task event consumer.
- The change is recorded in the changelog.
- The deployment confirmation and Sentry resolution from the spec stay operator-side and are not part of this change.
- No live broker, cluster, or network service is needed to run the new tests.
</summary>

<objective>
Bring this executor's Kafka consumer onto `github.com/bborbe/kafka` v1.30.8, which fixes the highwater trigger for a stored offset at or beyond the highwater mark, pin that fixed behaviour with deterministic tests through the real library consumer path, and enable the library's out-of-range offset self-heal on the task event consumer so a stored offset below the broker's retained oldest offset resets and resumes instead of failing the run.
</objective>

<context>
Read `README.md` for project conventions.

Read these files before changing anything:

- `go.mod` — the `github.com/bborbe/kafka` require line is `v1.30.0`; `github.com/IBM/sarama` is `v1.61.1`. The repo runs Go 1.27.5, which satisfies kafka v1.30.8's `go 1.27.5` directive.
- `pkg/factory/factory.go`:
  - `CreateConsumer` builds the task event consumer with `libkafka.NewOffsetConsumerHighwaterMarks(saramaClient, topic, offsetManager, taskEventHandler, run.NewTrigger(), logSamplerFactory)` (currently with no options) and `newTaskOffsetManager`, which constructs `libkafka.NewSaramaOffsetManager(saramaClient, libkafka.Group(consumerGroup), libkafka.OffsetOldest, libkafka.OffsetOldest)` — the fallback offset is `libkafka.OffsetOldest`.
  - `CreateTaskView` / `taskViewConsumerOptions` is the existing pattern for a named function returning `[]func(*libkafka.ConsumerOptions)` so a test can assert options reach `libkafka.ConsumerOptions` without a live broker. Follow that pattern, do not invent another.
  - Line 93 is a doc comment on `CreateClaimLifecycleRunFuncs` about run funcs blocking until ctx is done. Do NOT touch it; the spec's implicated location is a mis-attribution (see the open questions comment above).
- `pkg/factory/task_view_internal_test.go` — the existing plain-`testing` test for a `*ConsumerOptions` helper in package `factory`.
- `pkg/factory/claim_lifecycle_internal_test.go` — its header comment explains why `pkg/factory` uses plain `testing` instead of Ginkgo: `pkg/factory` has no Ginkgo suite entry point, so Ginkgo specs declared in an internal test package never run. Write the new tests in package `factory` with plain `testing`.
- `pkg/kafkatest/two_groups_test.go` — the existing live-broker consumer test; it skips when `KAFKA_BROKERS` is unset. Do not add a live-broker test; the new tests must run without a broker.
- `CHANGELOG.md` — top version heading is `## v0.72.8`; there is no `## Unreleased` section today.

Library facts to rely on (verified against the module sources):
- In `github.com/bborbe/kafka` v1.30.0, `combineConsumerGroupAndHighwaterMark` skips a partition only when `consumerGroupOffset == highwaterMarkOffset`; otherwise it sets `triggerOffsets[partition] = highwaterMarkOffset - 1`. A stored offset ahead of the highwater mark therefore arms a trigger at `highwater-1` that never fires, because the consumer falls back to newest.
- In `github.com/bborbe/kafka` v1.30.8, that check is `consumerGroupOffset >= highwaterMarkOffset`, so a stored offset at or beyond the highwater mark is skipped and the trigger fires immediately at startup (`NewOffsetTriggerMessageHandler` starts a goroutine that fires once all trigger offsets are reached; an empty map fires immediately).
- `libkafka.WithAutoResetOffsetOutOfRange(true)` exists in both v1.30.0 and v1.30.8 and sets `ConsumerOptions.AutoResetOffsetOutOfRange`. With it on, a partition consumer receiving an out-of-range error resets the stored offset to `OffsetManager.FallbackOffset()` and recreates the partition consumer at that fallback offset instead of returning the error.

Reference guides (in-container paths):

- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md` — conventional prefixes, `## Unreleased` placement directly above the highest version heading, flat list.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo/Gomega conventions (note: `pkg/factory` has no suite, so the plain-`testing` precedent in that package applies here).
</context>

<requirements>
1. Upgrade the Kafka library dependency from the repository root:

   ```bash
   GOFLAGS=-mod=mod go get github.com/bborbe/kafka@v1.30.8
   GOFLAGS=-mod=mod go mod tidy
   ```

   Expected result: `go.mod` carries `github.com/bborbe/kafka v1.30.8`, and the transitive upgrades that kafka v1.30.8's `go.mod` requires are accepted (`github.com/IBM/sarama` v1.62.0, `github.com/bborbe/collection` v1.21.10, `github.com/bborbe/errors` v1.7.2, `github.com/bborbe/http` v1.29.0, `github.com/bborbe/kv` v1.21.32, `github.com/bborbe/log` v1.7.11, `github.com/bborbe/math` v1.4.22, `github.com/bborbe/parse` v1.12.10, `github.com/bborbe/run` v1.13.1, `github.com/bborbe/sentry` v1.11.2, `github.com/bborbe/time` v1.27.31, `github.com/bborbe/validation` v1.5.13, `github.com/onsi/ginkgo/v2` v2.36.0, `github.com/onsi/gomega` v1.45.0). Do not hand-edit `go.mod` or `go.sum` beyond what `go get` and `go mod tidy` produce. Do not pin any transitive module lower than kafka v1.30.8 requires. Do not run `go mod vendor`.

   Failure path: if `go get` cannot reach the module proxy or the module cache, return the error — do not hand-edit `go.sum`. If `go build ./...` fails after the upgrade, report the failing symbol instead of reverting to v1.30.0.

2. Enable out-of-range self-heal on the task event consumer in `pkg/factory/factory.go`:

   a. In `CreateConsumer`, pass `taskConsumerOptions()...` as the final argument to `libkafka.NewOffsetConsumerHighwaterMarks`, after `logSamplerFactory`. Do not change `CreateConsumer`'s signature.

   b. Add this named helper directly after `CreateConsumer` (before `newDeadLetterPublisher`):

   ```go
   // taskConsumerOptions is the option set the task event consumer is built with.
   // Auto-reset is on so a stored offset below the broker's retained oldest offset
   // resets to the fallback offset and resumes instead of failing the consumer run.
   // It is a named function so a test can assert the option reaches
   // ConsumerOptions without a live broker.
   func taskConsumerOptions() []func(*libkafka.ConsumerOptions) {
   	return []func(*libkafka.ConsumerOptions){
   		libkafka.WithAutoResetOffsetOutOfRange(true),
   	}
   }
   ```

   Do not enable auto-reset on the task-view reader in `CreateTaskView` (it is a non-group simple consumer with no `OffsetManager`). Do not change `newTaskOffsetManager`'s offsets. If the upgraded library no longer exposes `WithAutoResetOffsetOutOfRange` or `ConsumerOptions.AutoResetOffsetOutOfRange`, stop and report instead of implementing a local reset.

3. Create `pkg/factory/consumer_options_internal_test.go` (package `factory`, plain `testing`, license header with year 2026) with exactly:

   ```go
   // Copyright (c) 2026 Benjamin Borbe All rights reserved.
   // Use of this source code is governed by a BSD-style
   // license that can be found in the LICENSE file.

   package factory

   import (
   	"testing"

   	libkafka "github.com/bborbe/kafka"
   )

   // TestTaskConsumerOptions pins that the task event consumer opts into the
   // library's out-of-range self-heal: a stored offset below the broker's retained
   // oldest offset resets to the fallback offset and resumes instead of failing
   // the consumer run.
   func TestTaskConsumerOptions(t *testing.T) {
   	options := libkafka.ConsumerOptions{}
   	for _, option := range taskConsumerOptions() {
   		option(&options)
   	}
   	if !options.AutoResetOffsetOutOfRange {
   		t.Fatal("taskConsumerOptions did not enable AutoResetOffsetOutOfRange")
   	}
   }
   ```

4. Create `pkg/factory/consumer_highwater_internal_test.go` (package `factory`, plain `testing`, license header with year 2026). This drives the real `libkafka.NewOffsetConsumerHighwaterMarks` consumer with a fake `sarama.Client` and a fake `libkafka.OffsetManager`, so it traverses the same `createTriggerOffsets` / `combineConsumerGroupAndHighwaterMark` path the executor's consumer uses. Use exactly:

   ```go
   // Copyright (c) 2026 Benjamin Borbe All rights reserved.
   // Use of this source code is governed by a BSD-style
   // license that can be found in the LICENSE file.

   package factory

   import (
   	"context"
   	stderrors "errors"
   	"testing"
   	"time"

   	"github.com/IBM/sarama"
   	libkafka "github.com/bborbe/kafka"
   	"github.com/bborbe/log"
   	"github.com/bborbe/run"
   )

   // fakeSaramaClient satisfies the parts of sarama.Client the highwater consumer
   // touches before it starts reading messages. The embedded nil sarama.Client
   // makes any method the test did not override panic, so a test fails loudly if
   // the consumer starts calling more of the client.
   type fakeSaramaClient struct {
   	sarama.Client
   	highwater int64
   }

   func (f *fakeSaramaClient) Config() *sarama.Config { return sarama.NewConfig() }

   func (f *fakeSaramaClient) Closed() bool { return false }

   func (f *fakeSaramaClient) Close() error { return nil }

   func (f *fakeSaramaClient) Partitions(string) ([]int32, error) {
   	return []int32{0}, nil
   }

   func (f *fakeSaramaClient) GetOffset(string, int32, int64) (int64, error) {
   	return f.highwater, nil
   }

   func (f *fakeSaramaClient) LeaderAndEpoch(string, int32) (*sarama.Broker, int32, error) {
   	return nil, 0, stderrors.New("no leader in fake")
   }

   type fakeOffsetManager struct {
   	stored libkafka.Offset
   }

   func (f *fakeOffsetManager) InitialOffset() libkafka.Offset { return libkafka.OffsetOldest }

   func (f *fakeOffsetManager) FallbackOffset() libkafka.Offset { return libkafka.OffsetOldest }

   func (f *fakeOffsetManager) NextOffset(
   	context.Context,
   	libkafka.Topic,
   	libkafka.Partition,
   ) (libkafka.Offset, error) {
   	return f.stored, nil
   }

   func (f *fakeOffsetManager) MarkOffset(
   	context.Context,
   	libkafka.Topic,
   	libkafka.Partition,
   	libkafka.Offset,
   ) error {
   	return nil
   }

   func (f *fakeOffsetManager) ResetOffset(
   	context.Context,
   	libkafka.Topic,
   	libkafka.Partition,
   	libkafka.Offset,
   ) error {
   	return nil
   }

   func (f *fakeOffsetManager) Close() error { return nil }

   type noopMessageHandler struct{}

   func (noopMessageHandler) ConsumeMessage(context.Context, *sarama.ConsumerMessage) error {
   	return nil
   }

   // assertTriggerFires runs the highwater consumer with the given stored offset
   // against a fake broker whose highwater mark is 5 and asserts the trigger
   // fires without any message being delivered. The consumer returns an error
   // because the fake client has no partition leader; only the trigger timing is
   // under test.
   func assertTriggerFires(t *testing.T, stored libkafka.Offset) {
   	t.Helper()
   	trigger := run.NewTrigger()
   	done := trigger.Done()
   	consumer := libkafka.NewOffsetConsumerHighwaterMarks(
   		&fakeSaramaClient{highwater: 5},
   		libkafka.Topic("test-topic"),
   		&fakeOffsetManager{stored: stored},
   		noopMessageHandler{},
   		trigger,
   		log.DefaultSamplerFactory,
   	)
   	ctx, cancel := context.WithCancel(context.Background())
   	defer cancel()
   	consumeErr := make(chan error, 1)
   	go func() { consumeErr <- consumer.Consume(ctx) }()
   	select {
   	case <-done:
   	case <-time.After(2 * time.Second):
   		t.Fatalf("trigger did not fire for stored offset %d with highwater 5", stored)
   	}
   	cancel()
   	select {
   	case <-consumeErr:
   	case <-time.After(2 * time.Second):
   		t.Fatalf("consumer did not return for stored offset %d", stored)
   	}
   }

   // TestHighwaterConsumerTriggerFiresWhenStoredOffsetAtOrBeyondHighwater pins
   // the kafka v1.30.8 fix: a stored offset at or beyond the highwater mark is
   // caught up, so the trigger fires at startup instead of waiting for a message
   // that never arrives. On v1.30.0 the stored offset 7 case waits forever.
   func TestHighwaterConsumerTriggerFiresWhenStoredOffsetAtOrBeyondHighwater(t *testing.T) {
   	assertTriggerFires(t, 5)
   	assertTriggerFires(t, 7)
   }

   // TestHighwaterConsumerTriggerWaitsWhenStoredOffsetBelowHighwater pins that
   // the fix only skips caught-up partitions: a stored offset behind the highwater
   // mark still arms the trigger and waits for a message.
   func TestHighwaterConsumerTriggerWaitsWhenStoredOffsetBelowHighwater(t *testing.T) {
   	trigger := run.NewTrigger()
   	done := trigger.Done()
   	consumer := libkafka.NewOffsetConsumerHighwaterMarks(
   		&fakeSaramaClient{highwater: 5},
   		libkafka.Topic("test-topic"),
   		&fakeOffsetManager{stored: 3},
   		noopMessageHandler{},
   		trigger,
   		log.DefaultSamplerFactory,
   	)
   	ctx, cancel := context.WithCancel(context.Background())
   	defer cancel()
   	consumeErr := make(chan error, 1)
   	go func() { consumeErr <- consumer.Consume(ctx) }()
   	select {
   	case <-consumeErr:
   	case <-time.After(2 * time.Second):
   		t.Fatal("consumer did not return after the fake leader lookup failed")
   	}
   	select {
   	case <-done:
   		t.Fatal("trigger fired although the stored offset is below the highwater mark")
   	case <-time.After(100 * time.Millisecond):
   	}
   }
   ```

5. Add a `## Unreleased` section to `CHANGELOG.md` directly above `## v0.72.8` (the file currently has no `## Unreleased`; do not move or edit the preamble or any released heading). Put exactly these two bullets in it:

   ```markdown
   ## Unreleased

   - fix: **upgrade `github.com/bborbe/kafka` from v1.30.0 to v1.30.8 and opt the task event consumer into out-of-range offset self-heal.** v1.30.8 treats a stored consumer offset at or beyond the highwater mark as caught up, so the offset trigger fires at startup instead of waiting for a message that never arrives after a Kafka cutover; the consumer also now resets to the oldest retained offset and resumes when a stored offset falls below the broker's retained range, instead of failing the consumer run.
   - test: **pin the highwater trigger boundary and the out-of-range self-heal wiring.** Regression tests drive the library consumer with a fake broker client and offset manager: a stored offset equal to or beyond the highwater fires the trigger at startup, one below the highwater still waits, and the task event consumer's option set enables out-of-range auto-reset.
   ```

6. Before finishing, re-run `<verification>` and confirm every command passes; walk each numbered requirement above against the diff.
</requirements>

<constraints>
- Scope is this repository only. Do NOT attempt deployment, cluster access, or resolving Sentry issue `NUKE-DEV-HZ`; confirming the `SHARED_HISTORY_VERSION := v0.2.2` pin in `bborbe/trading` is operator-side and outside this repository.
- Do NOT touch `pkg/factory/factory.go:93` or `CreateClaimLifecycleRunFuncs`; that line is an unrelated doc comment, not the bug location.
- Do NOT modify the source of `github.com/bborbe/kafka` (external module). Do not add a `replace` directive, a local copy, or vendored source.
- Do NOT add a metrics family, a config flag, an environment variable, or a tunable threshold for the self-heal option — it is a fixed `true` for the task event consumer.
- Do NOT enable auto-reset on the task-view simple consumer in `CreateTaskView`.
- Do NOT change `CreateConsumer`'s signature, `newTaskOffsetManager`'s `OffsetOldest` offsets, or the task event topic name.
- Do NOT add a live-broker test; the new tests must pass without `KAFKA_BROKERS` set.
- Do NOT run `go mod vendor`; never use `-mod=vendor`.
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass.
</constraints>

<verification>
Run from the repository root:

```bash
grep -q 'github.com/bborbe/kafka v1.30.8' go.mod
grep -q 'WithAutoResetOffsetOutOfRange(true)' pkg/factory/factory.go
test -f pkg/factory/consumer_options_internal_test.go
test -f pkg/factory/consumer_highwater_internal_test.go
go test -mod=mod -count=1 ./pkg/factory/
go build -mod=mod ./...
make precommit
grep -c '^## Unreleased$' CHANGELOG.md
awk '/^## /{sec=$0} /upgrade `github.com\/bborbe\/kafka` from v1.30.0 to v1.30.8/{print sec}' CHANGELOG.md
```

Every `grep -q` / `test -f` must exit 0. `go test -mod=mod -count=1 ./pkg/factory/` must pass with `KAFKA_BROKERS` unset. `make precommit` must pass. `grep -c '^## Unreleased$' CHANGELOG.md` must print `1`, and the `awk` line must print `## Unreleased` — together they prove the bullet landed in the unreleased section rather than under a released version.
</verification>

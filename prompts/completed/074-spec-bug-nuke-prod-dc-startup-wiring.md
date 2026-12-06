---
status: completed
spec: [bug-nuke-prod-dc]
summary: Wired factory.EnsureDeadLetterTopic into application.Run after the sync producer and before the consumer, documented the dead-letter topic and its ACLs in the Kafka runbook, and added the Unreleased changelog bullet (extracting the claim-client block to keep the maintidx gate green).
execution_id: 86e11375-64b8-5bf3-95fe-70a9fe68eea8-exec-074-spec-bug-nuke-prod-dc-startup-wiring
dark-factory-version: dev
created: "2026-12-06T13:16:00Z"
queued: "2026-12-06T13:37:57Z"
started: "2026-12-06T13:47:32Z"
completed: "2026-12-06T13:55:09Z"
task: 86e11375-64b8-5bf3-95fe-70a9fe68eea8
---

# fix: wire the dead-letter topic check into startup and document it

<!--
OPEN QUESTIONS FOR THE REVIEWER (non-interactive run; resolved best-effort from the spec):

1. Startup placement. The check runs after the Kafka sync producer is built and
   before any long-lived loop starts (consumer, task view, reconcile). That makes a
   missing dead-letter topic fail the deploy before the consumer can re-arm an
   offset. Confirm this is the intended fail-fast point.
2. Provisioning approach. This prompt documents runtime provisioning at startup.
   If the reviewer chooses the external-Strimzi-`KafkaTopic` path instead (open
   question 1 in the sibling provisioner prompt), rewrite the doc section to say the
   topic is declared in `bborbe/trading` and that startup only verifies it. The code
   this prompt wires already both creates and verifies, so the doc must match
   whichever approach is approved.
3. CHANGELOG has no `## Unreleased` section today; the top released heading is
   `## v0.72.4`. The new section is inserted directly above it.
-->

<summary>
- The executor now verifies and, if needed, creates the dead-letter topic during startup.
- A missing or unusable dead-letter topic stops the process at boot instead of crash-looping later.
- The check runs before the consumer starts, so no offset is consumed against a broken skip path.
- The deployment runbook documents the dead-letter topic, its prod and dev names, and the ACLs it needs.
- The runbook also records that the topic can be declared externally as a Strimzi resource if the platform prefers that.
- A changelog entry records the fix.
- No behaviour of the existing dead-letter publisher changes.
</summary>

<objective>
Wire the startup dead-letter topic check into the executor so a missing `{TOPIC_PREFIX}-agent-task-v1-dead-letter` topic fails the deploy at boot rather than crash-looping the consumer at the first permanent skip, and record the topic contract and its ACLs in the deployment runbook.
</objective>

<context>
Read before editing:

- `main.go` — `application.Run` (around line 254). The `saramaClient` is created at line ~306, `syncProducer` at ~315 with `defer syncProducer.Close()` at ~319, and the long-lived loops are assembled into `runFuncs` and started by `service.Run(ctx, runFuncs...)` at ~499. `a.TopicPrefix` is a `base.TopicPrefix`. `main.go` does not import `github.com/IBM/sarama` and does not need to.
- `pkg/factory/factory.go` — `EnsureDeadLetterTopic(ctx context.Context, saramaClient sarama.Client, topicPrefix base.TopicPrefix) error` and `DeadLetterTopic`, added by the sibling prompt (`1-spec-bug-nuke-prod-dc-dead-letter-topic-provisioner.md`). That prompt must be executed first.
- `pkg/dead_letter_publisher.go` — the permanent-skip publisher whose `SendMessage` returned `sarama.ErrUnknownTopicOrPartition` on prod (Sentry `NUKE-PROD-DC`).
- `docs/deployment-kafka-brokers.md` — the existing runbook. It has sections `# Deployment: Kafka brokers for the executor`, `## KAFKA_BROKERS`, `## Failure mode: an unreachable broker set crash-loops the pod`, `## nuke-dev`, `## Remediation`, `## Related`. Add the new section between `## Failure mode: an unreachable broker set crash-loops the pod` and `## nuke-dev`.
- `CHANGELOG.md` — the top is `# Changelog`, a blank line, the `All notable changes ...` line, then `## v0.72.4`. There is no `## Unreleased` section.

Reference guides (in-container paths):

- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md`
- `/home/node/.claude/plugins/marketplaces/coding/docs/documentation-guide.md`
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md`
</context>

<requirements>
1. In `main.go`'s `application.Run`, immediately after `defer syncProducer.Close()` (around line 319) and before the claim-transport block that follows it, add:

   ```go
   if err := factory.EnsureDeadLetterTopic(ctx, saramaClient, a.TopicPrefix); err != nil {
   	return err
   }
   ```

   Do not wrap the error again — `EnsureDeadLetterTopic` already returns a contextual error. Do not add a `sarama` import to `main.go`; `saramaClient` is passed straight through.

2. In `docs/deployment-kafka-brokers.md`, insert a new section between `## Failure mode: an unreachable broker set crash-loops the pod` and `## nuke-dev`, separated by blank lines:

   ```markdown
   ## Dead-letter topic

   The executor's permanent-skip path publishes a task event it can never process
   to `{TOPIC_PREFIX}-agent-task-v1-dead-letter` — `master-agent-task-v1-dead-letter`
   on prod and `develop-agent-task-v1-dead-letter` on dev. That topic must exist on
   the broker. When it does not, `SendMessage` returns
   `sarama.ErrUnknownTopicOrPartition`, the skip fails, and the uncommitted offset
   re-arms the consumer as a crash loop (this is Sentry issue `NUKE-PROD-DC`).

   At startup the executor ensures the topic exists. It describes the source topic
   `{TOPIC_PREFIX}-agent-task-v1-event` and, if the dead-letter topic is missing,
   creates it with the source topic's partition count, replication factor and
   `retention.ms`. If the topic cannot be described or created, startup fails, so a
   missing dead-letter topic fails the deploy instead of crash-looping the consumer.

   The Kafka principal therefore needs `DESCRIBE` on both topics, and `CREATE`
   (cluster-level) only when the dead-letter topic does not yet exist. If the
   platform provisions topics declaratively as Strimzi `KafkaTopic` resources (the
   `bborbe/cqrs` `topic` package pattern), declare the same topic there; the startup
   check then finds it and creates nothing.
   ```

3. In `CHANGELOG.md`, insert a new `## Unreleased` heading directly above `## v0.72.4` (one blank line between sections; do not move or edit the preamble or any released heading) with exactly this bullet:

   ```markdown
   - fix: **the executor's permanent-skip path no longer crash-loops when the dead-letter topic is missing, because startup now provisions it from the source topic's shape.** `pkg/dead_letter_publisher.go` publishes a provably unprocessable task event to `{TOPIC_PREFIX}-agent-task-v1-dead-letter`, but on the prod broker that topic was never provisioned, so `SendMessage` returned `sarama.ErrUnknownTopicOrPartition`, the skip failed, and the uncommitted offset re-armed the consumer crash loop (Sentry `NUKE-PROD-DC`). A new `pkg.DeadLetterTopicProvisioner` describes `{TOPIC_PREFIX}-agent-task-v1-event` and, when the dead-letter topic is absent, creates it with the source topic's partition count, replication factor and `retention.ms`; a topic that cannot be ensured fails startup, so the deploy fails instead of crash-looping. `main.go` runs the check after the Kafka client is built and before the consumer starts. Change set: `pkg/dead_letter_topic.go`, `pkg/dead_letter_topic_test.go`, `pkg/factory/factory.go`, `pkg/factory/dead_letter_topic_internal_test.go`, `main.go`, `docs/deployment-kafka-brokers.md`, `CHANGELOG.md`.
   ```

4. Before finishing, re-run `<verification>` and confirm every check passes.
</requirements>

<constraints>
- Do NOT add a config field, feature flag, opt-out, metric, or env var for this check.
- Do NOT modify `pkg/dead_letter_topic.go`, `pkg/factory/factory.go`, or their tests — the sibling prompt owns them. If `factory.EnsureDeadLetterTopic` does not exist, the sibling prompt has not been applied; stop and report rather than re-implementing it here.
- Do NOT change the dead-letter topic name or the publisher's behaviour.
- Do NOT add a Deployment manifest or a Strimzi `KafkaTopic` resource in this repository; the doc records the option, it does not apply it.
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass.
</constraints>

<verification>
Run from the repository root:

```bash
make precommit
grep -q 'factory.EnsureDeadLetterTopic(ctx, saramaClient, a.TopicPrefix)' main.go
grep -q '^## Dead-letter topic$' docs/deployment-kafka-brokers.md
grep -q 'master-agent-task-v1-dead-letter' docs/deployment-kafka-brokers.md
grep -q 'develop-agent-task-v1-dead-letter' docs/deployment-kafka-brokers.md
grep -q 'ErrUnknownTopicOrPartition' docs/deployment-kafka-brokers.md
grep -c '^## Unreleased$' CHANGELOG.md
awk '/^## /{sec=$0} /dead-letter topic is missing/{print sec}' CHANGELOG.md
```

`make precommit` must pass. Each `grep -q` must succeed (exit 0). `grep -c '^## Unreleased$' CHANGELOG.md` must print `1`, and the `awk` line must print `## Unreleased` — together they prove the bullet landed in the unreleased section rather than under a released version.
</verification>

---
status: approved
approved: 2026-12-20T16:03:45.735344285Z
kind: bug
---

## Summary

Sentry issue `NUKE-PROD-DC` is a real bug in `bborbe/agent-task-executor` at `pkg/dead_letter_publisher.go:64`, filed automatically by the sentry-fix-agent from the High/High real bug deep verdict — that verdict is the approval gate, so this spec is approved rather than drafted.

## Problem

bborbe/agent-task-executor classifies a task event as permanently unprocessable and publishes it to master-agent-task-v1-dead-letter, but that topic is absent on the prod Kafka broker, so SendMessage fails with sarama ErrUnknownTopicOrPartition and the uncommitted consumer offset redelivers the same poison event in a crash-loop.

## Reproduction

The implicated source location from the deep verdict is `pkg/dead_letter_publisher.go:64` in `bborbe/agent-task-executor` (resolution rule: `candidate position 3 (bborbe/agent-task-executor)`), Sentry issue `NUKE-PROD-DC`.

## Recommended Fix

Provision the master-agent-task-v1-dead-letter topic (and the per-stage {TOPIC_PREFIX}-agent-task-v1-dead-letter topics) on the prod Kafka broker via external topic management, and add a startup topic-existence check in agent-task-executor so a missing dead-letter topic fails fast.

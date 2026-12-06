---
status: completed
approved: "2026-12-06T13:04:44.064082492Z"
generating: "2026-12-06T13:07:40Z"
prompted: "2026-12-06T13:23:11Z"
verifying: "2026-12-06T13:55:09Z"
completed: "2026-12-06T13:55:15Z"
task: 86e11375-64b8-5bf3-95fe-70a9fe68eea8
---

## Summary

Sentry issue `NUKE-PROD-DC` is a real bug in `bborbe/agent-task-executor` at `pkg/dead_letter_publisher.go:64`, filed automatically by the sentry-fix-agent from the High/High real bug deep verdict — that verdict is the approval gate, so this spec is approved rather than drafted.

## Problem

The agent-task-executor's permanent-skip path publishes to master-agent-task-v1-dead-letter, a topic never provisioned on the prod broker; SendMessage returns sarama.ErrUnknownTopicOrPartition, so the skip fails and the uncommitted offset re-arms a consumer crash loop.

## Reproduction

The implicated source location from the deep verdict is `pkg/dead_letter_publisher.go:64` in `bborbe/agent-task-executor` (resolution rule: `candidate position 3 (bborbe/agent-task-executor)`), Sentry issue `NUKE-PROD-DC`.

## Recommended Fix

Provision master-agent-task-v1-dead-letter (and the develop equivalent) on the broker with the source topic's partition count, replication factor and retention, and optionally add a startup DescribeTopics readiness check so a missing DLQ topic fails the deploy instead of crash-looping.

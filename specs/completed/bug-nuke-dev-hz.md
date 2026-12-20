---
status: completed
approved: "2026-12-20T11:19:16.483232945Z"
generating: "2026-12-20T11:27:11Z"
prompted: "2026-12-20T11:51:48Z"
verifying: "2026-12-20T12:04:02Z"
completed: "2026-12-20T12:04:08Z"
task: 08d1b9d3-f19f-5509-a60c-45bfdfbfa156
---

## Summary

Sentry issue `NUKE-DEV-HZ` is a real bug in `bborbe/agent-task-executor` at `pkg/factory/factory.go:93`, filed automatically by the sentry-fix-agent from the High/High real bug deep verdict — that verdict is the approval gate, so this spec is approved rather than drafted.

## Problem

Pre-v1.30.8 bborbe/kafka combineConsumerGroupAndHighwaterMark set a trigger offset at highwater-1 even when the stored BoltDB offset was ahead of the new dev cluster's highwater after the Kafka cutover, so the consumer fell back to OffsetNewest and never fired the trigger before the Job's 1800s activeDeadlineSeconds cancelled it and runOnceUntilTrigger reported the error.

## Reproduction

The implicated source location from the deep verdict is `pkg/factory/factory.go:93` in `bborbe/agent-task-executor` (resolution rule: `candidate position 3 (bborbe/agent-task-executor)`), Sentry issue `NUKE-DEV-HZ`.

## Recommended Fix

Confirm the already-merged SHARED_HISTORY_VERSION := v0.2.2 pin (carrying bborbe/kafka v1.30.8) is deployed to the nuke-dev namespace for core-account-history and core-strategy-history, then resolve the Sentry issue as fixed-in-release; separately harden the low-side out-of-range stored-offset path and add offset/highwater diagnostics to the error message.

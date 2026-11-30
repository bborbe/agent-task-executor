---
status: verifying
approved: "2026-11-30T16:09:52Z"
generating: "2026-11-30T17:00:13Z"
prompted: "2026-11-30T17:00:13Z"
verifying: "2026-11-30T17:31:03Z"
branch: dark-factory/bug-capture-run-once-log-before-container-termination
---

## Summary

- A failed run-once Job's failure record is supposed to carry the pod's log tail, but it never does: the tail is read only after the container has terminated, and the log API refuses to serve a terminated container.
- The read failure is logged at low verbosity and swallowed, and the record is published with no `- **Log tail:**` block — so the failure reads as "no output" when it only means "log unreadable".
- Measured on the `go-version-check` lane: five failure records across 2026-11-26 → 2026-11-30 (four deadline kills, one crash), none carrying a tail; the matching executor log names the exact cause — the container is terminated when the read happens.
- The pod object still exists at read time. The pod is not deleted first; the deadline has terminated the **container**, and that is what makes the log unreadable.
- The fix captures the log **while the container runs** and keeps a bounded tail for the failure record, instead of racing the deadline to a pod that can no longer be read.

## Problem

Every run-once conversion in the executor's batch lane depends on the executor reporting *why* a Job failed. Today it cannot. `logTailBlock` calls `podLogReader.Tail` at publish time — after the Job has reached a terminal condition — and by then the container is terminated, so the API refuses the read. The error is logged at V(1) and swallowed, and the failure record is written with no tail.

The consequence is not cosmetic: a hang and a silent crash are indistinguishable in the record, so every "the Job printed nothing" inference built on these records is ungrounded. The 32-watcher batch conversion still ahead of this lane will hit the identical wall on every Job it ships.

## Reproduction

Environment: `bborbe/agent-task-executor` at `v0.71.2` (`431cb12`), prod cluster `kubectlnukeprod`, namespace `agent`.

1. Let the `go-version-check` recurring lane run to its deadline (the lane hangs on an unreachable endpoint). The deadline is `EffectiveRunDeadlineSeconds()` = min(`ZombieJobTimeoutSeconds` 1800 s, `RunBudgetSeconds` when set), stamped as `Job.Spec.ActiveDeadlineSeconds`.
2. (Operator-only — the vault is not mounted in the YOLO container.) Read the failure record the executor wrote — `/Users/bborbe/Documents/Obsidian/private-personal/25 Tasks/Check for a New Go Release - 2026-11-30.md`, `## Failure`:

```
- **Timestamp:** 2026-11-30T00:53:59Z
- **Job:** go-version-check-agent-cddb73cf-20261130002357
- **Reason:** deadline_exceeded
```

No `- **Log tail:**` block follows.

3. Read the executor log for the same Job:

```
kubectlnukeprod -n agent logs deploy/agent-task-executor-personal --since=72h | grep log_tail_unavailable
```

```
I1130 00:53:58.484172 1 result_publisher.go:778] event=log_tail_unavailable task=cddb73cf-7884-569e-8e17-e23399b2e13d job=go-version-check-agent-cddb73cf-20261130002357 pod=agent/go-version-check-agent-cddb73cf-20261130002357-rlghl error=stream log for pod agent/go-version-check-agent-cddb73cf-20261130002357-rlghl: container "agent" in pod "go-version-check-agent-cddb73cf-20261130002357-rlghl" is terminated
```

The error is a container-state refusal, not `pods "…" not found` — the pod object still exists when the read happens.

4. Repeat across the lane's other records: `25 Tasks/Check for a New Go Release - 2026-11-26 … 2026-11-30` — four `deadline_exceeded` and one `pod_crash_no_stdout`, none with a tail.

## Expected vs Actual

**Expected:** the failure record carries a `- **Log tail:**` block containing the failed container's last output (bounded and redacted), as `specs/completed/021-capture-failed-job-log-in-failure-section.md` specifies. That spec's contract is "the failed pod's log tail is captured in the failure section"; the read failing is meant to be the rare path (pod already garbage-collected), not the normal one.

**Actual:** the read fails on every deadline-class failure because it happens after the container terminates, and the record is published without a tail. The V(1) line names `container "agent" in pod "…" is terminated`.

## Why this is a bug

The behavior contradicts a completed spec's stated contract (021) and the reason vocabulary's own promise: `deadline_exceeded` is documented as a deadline kill, not as "no output", yet a reader cannot tell the two apart from the record. The swallow is correct as a safety property (a failure must never be lost to a logging error) but wrong as a capture strategy: it makes the *normal* case the silent one.

## Goal

A failed run-once Job's failure record carries the failed container's log tail — bounded and redacted — for every failure class where the container produced output, including the deadline class. The tail is captured while the container runs, so it survives the deadline that terminates it. A healthy Job's success record is unchanged.

## Acceptance Criteria

- [ ] The buffered tail is used when present, and the existing API read is the fallback when it is absent — evidence: with a capture holding `blocked on https://example.invalid/x`, the published body contains `- **Log tail:**` and that line; with no capture, the body contains the fake reader's text; `go test ./pkg/...` exits 0
- [ ] The buffer is bounded — evidence: feeding a capture more than `logTailMaxLines` (200) lines and more than `logTailMaxBytes` (64 KiB) composes a body whose tail keeps the last 200 lines / 64 KiB and not the first; `go test ./pkg/...` exits 0
- [ ] The buffered tail is redacted before composition — evidence: a captured tail containing a secret-shaped value composes a body in which `grep` for that value returns 0 matches, while the surrounding text remains; `go test ./pkg/...` exits 0
- [ ] The failure publish reads the buffer before the capture is released — evidence: a deadline-class failure publish composes the buffered text while the Job's registry entry still exists, the entry is gone once the publish returns, and an erroring publish also releases it; a successful Job leaves no entry and no goroutine (count returns to the pre-capture baseline); `go test ./pkg/...` exits 0
- [ ] The ran-then-crashed failure class carries a tail too — evidence: a failure publish whose class is a non-zero container exit (not a deadline kill) composes the buffered tail; `go test ./pkg/...` exits 0
- [ ] The success path is unchanged — evidence: a healthy Job's success publish composes a body with no `- **Log tail:**` block; `go test ./pkg/...` exits 0
- [ ] `make precommit` exits 0
- [ ] CHANGELOG carries the fix — evidence: `grep -A3 '## Unreleased' CHANGELOG.md | grep -i 'log tail'` returns ≥1 line; `git diff --stat` shows `CHANGELOG.md` modified
- [ ] **Post-Deploy (Rung-2):** a deadline-boundary failure on dev carries a log tail. Drive a run-once lane at an unreachable endpoint to `EffectiveRunDeadlineSeconds()`, then read its failure record — evidence: the record carries a `- **Log tail:**` block containing the blocked call's error line, and `kubectlnukedev -n agent logs deploy/agent-task-executor-personal --since=3h | grep -c 'event=log_tail_unavailable'` returns 0 for that Job.
  - `deploy_check:` `kubectlnukedev -n agent get deploy agent-task-executor-personal -o jsonpath='{.spec.template.spec.containers[0].image}' | awk -F: '{print $NF}'`
  - `deploy_target:` `$(git describe --tags --abbrev=0 origin/master)`
- [ ] **Post-Deploy (Rung-3):** a real prod failure carries a log tail — evidence: the next `go-version-check` failure record carries a `- **Log tail:**` block, and `kubectlnukeprod -n agent logs deploy/agent-task-executor-personal --since=24h | grep -c 'event=log_tail_unavailable'` returns 0.
  - `deploy_check:` `kubectlnukeprod -n agent get deploy agent-task-executor-personal -o jsonpath='{.spec.template.spec.containers[0].image}' | awk -F: '{print $NF}'`
  - `deploy_target:` `$(git describe --tags --abbrev=0 origin/master)`

## Verification

### Container-executable (runs inside the YOLO container at prompt time)

- `make precommit` — exits 0
- `go test ./pkg/...` — exits 0; the new capture, bound, redaction and release specs are green
- `grep -n '## Unreleased' CHANGELOG.md` — returns line ≥1

### Operator-executable (runs on the host after release and deploy, spec verification ladder)

- `kubectlnukedev -n agent get deploy agent-task-executor-personal -o jsonpath='{.spec.template.spec.containers[0].image}'` — prints the tag carrying this fix
- `kubectlnukedev -n agent logs deploy/agent-task-executor-personal --since=3h | grep log_tail_unavailable` — prints nothing for the replayed deadline Job
- `kubectlnukeprod -n agent logs deploy/agent-task-executor-personal --since=24h | grep log_tail_unavailable` — prints nothing for the next real failure

## Desired Behavior

1. While a Job's pod is `Running`, the executor streams that pod's log into a bounded per-Job buffer holding the most recent output.
2. On a failure publish, the composed body uses the buffered tail when one exists for the Job's pod, and the publish reads that buffer before the capture is released. When no buffer exists — the executor restarted mid-run, or the pod never reached `Running` — the existing `PodLogReader.Tail` read is used exactly as today.
3. The buffered tail passes through the same redaction and fence logic as the API-read tail, because it is fed through the same `logTailBlock` composition point. No second composition path is introduced.
4. After the failure publish returns, or on Job success, the capture stops and its buffer is dropped, so a completed Job retains no goroutine and no memory.
5. The capture window follows the pod's lifecycle, never a timer of its own. It therefore stays correct when the effective deadline changes: the deadline is `EffectiveRunDeadlineSeconds()` = min(`ZombieJobTimeoutSeconds`, `RunBudgetSeconds` when set), stamped on the Job as `ActiveDeadlineSeconds`, and `ZombieJobTimeoutSeconds` is *also* the sweeper's threshold — one config value with two consumers, not two independent knobs.
6. A healthy Job's success publish is unchanged: no tail block, no new log line, no new state.

## Constraints

- `PublishFailure` keeps its current signature (`pkg/result_publisher.go`, five parameters including `pod *corev1.Pod`); the capture adds no parameter and no new call site. `logTailBlock` consults a per-Job capture registry before the unchanged `PodLogReader.Tail` fallback.
- The capture stream uses `PodLogOptions{Follow: true}` with the same line/byte bounds as the API read (`logTailMaxLines` / `logTailMaxBytes`).
- `logTailBlock` remains the single composition point; redaction happens there, before the section string is built.
- No new RBAC: `pods/log` is already granted to the executor.
- No new CRD field and no change to `ZombieJobTimeoutSeconds` / `RunBudgetSeconds` semantics.
- Per-Job capture memory is bounded by `logTailMaxBytes` (64 KiB); the number of concurrent captures is bounded by the number of running Jobs the executor tracks.
- The success path and the `log_tail_unavailable` log line (when the fallback read fails) are unchanged in behavior.
- The zombie sweeper is untouched. It publishes with a nil pod and never deletes a pod; the fix does not race it.

## Assumptions

- The pod informer delivers the pod's `Running` state before the deadline terminates the container. For a Job that never runs, no capture is started and behavior is as today.
- `EffectiveRunDeadlineSeconds()` is the only deadline the fix must respect; the capture is driven by pod lifecycle, so a change to the deadline needs no capture change.
- The existing `redactLog` rules cover the captured content, as they do the API-read content.

## Failure Modes

| Trigger | Detection | Expected behavior | Recovery | Concurrency |
|---|---|---|---|---|
| Stream cannot open (RBAC, API error, pod already gone) | `event=log_capture_unavailable` at V(1) | Capture marks itself absent; the failure publish falls back to the API read, exactly as today | No operator action; the fallback path is the pre-fix behavior | The registry entry is removed, so a retry starts a fresh stream |
| Executor restarts mid-Job | No `event=log_capture_started` line for that Job in the new process | No buffer exists after restart; the failure publish uses the API read fallback | No operator action; behavior is pre-fix for that one Job | The old process's goroutine died with the process; no cross-process state |
| Stream hangs or is slow | The Job's terminal state arrives before the stream ends | The stream is bounded by the Job's context and cancelled at terminal state; the buffer keeps whatever arrived | No operator action; the failure record still publishes | Cancellation is per-Job; one slow stream cannot block another |
| Many concurrent Jobs | Process RSS / goroutine count | One bounded buffer (≤ 64 KiB) and one goroutine per running Job; released at terminal state | If memory grows, the per-Job bound is the lever, not the capture count | The registry is keyed per Job; no shared mutable buffer |
| Log volume exceeds the bound | Buffer length caps at 200 lines / 64 KiB | The buffer keeps the last 200 lines / 64 KiB, matching the API read's own bound | No operator action | The ring buffer overwrites oldest first; concurrent readers see a consistent snapshot |
| Terminal state missed (informer gap) | `kubectlnukedev -n agent logs deploy/agent-task-executor-personal --since=1h \| grep -c 'event=log_capture_started'` exceeds `grep -c 'event=log_capture_released'` by more than the running-Job count | Capture is also released on Job deletion/cleanup; a missed release must not leak the stream | Operator compares the two counters and restarts the deployment if the gap persists | Release is idempotent; a second release for the same Job is a no-op |

## Security / Abuse

The captured log is untrusted container output written into a task body that an agent later reads. It is redacted before composition (the same `redactLog` path as today) and fenced with a fence longer than any backtick run in the tail, so a log line cannot close the block and inject markdown into the record. The capture reads through the same `pods/log` grant the existing read uses; no new privilege.

## Suggested Decomposition

Prompts should be generated in this order — each row is a single prompt with a clear scope.

| # | Prompt focus | Covers DBs | Covers ACs | Depends on |
|---|---|---|---|---|
| 1 | Bounded per-Job log capture behind the `PodLogReader` seam (stream, buffer, bound, release) + unit specs | 1, 4, 5 | 2, 4 | — |
| 2 | Wire the capture into the watcher lifecycle (start on Running, release on terminal) and the publisher's fallback path + specs | 2, 3, 6 | 1, 3, 5 | prompt 1 |
| 3 | CHANGELOG + a new `docs/log-capture.md` (container-termination semantics, capture lifecycle, `EffectiveRunDeadlineSeconds` relationship) | — | 7 | prompts 1, 2 |

Rationale: prompt 1 builds and proves the buffer in isolation; prompt 2 adds the lifecycle wiring and the composition fallback; prompt 3 records the change. The post-deploy ACs are verified by `spec-verifier`, not by a prompt.

Size note: 6 Desired Behaviors × 10 Acceptance Criteria is over the 50-point budget. Accepted knowingly rather than split, because the decomposition divides the work into three single-layer prompts and splitting the spec would separate the capture from the publish path whose read-before-release ordering is the whole fix.

---
status: completed
spec: [026-bug-capture-run-once-log-before-container-termination]
summary: Added an Unreleased fix bullet for the run-once log-capture fix and created docs/log-capture.md; ROOTDIR=/workspace make precommit exited 0.
execution_id: agent-task-executor-log-capture-exec-072-spec-026-changelog-and-log-capture-doc
dark-factory-version: v0.198.17
created: "2026-11-30T17:30:00Z"
queued: "2026-11-30T17:01:38Z"
started: "2026-11-30T17:22:51Z"
completed: "2026-11-30T17:31:03Z"
---

# Record the fix: changelog entry and the log-capture document

<summary>
- The changelog records the defect and the fix as an unreleased change, in the file's existing voice and with the measured evidence.
- A new document explains why a pod log cannot be read after the deadline, how the capture works, and what it costs.
- The document states the capture's lifecycle and its relationship to the effective run deadline, so a future deadline change does not silently break the capture.
- The document records the fallback path, the redaction and fence guarantees, the bounds, and the four log events.
- No released changelog section is touched, and no Go code changes.
</summary>

<objective>
Record what shipped: one `## Unreleased` changelog bullet for the run-once log-capture fix, and a new `docs/log-capture.md` that pins the container-termination semantics, the capture lifecycle, the release paths, the fallback, the bounds, and the relationship to the effective run deadline.
</objective>

<context>
Read these files before writing:

- `CHANGELOG.md` — the file opens with the `# Changelog` title and the "All notable changes" line, then `## v0.71.2`; there is **no** `## Unreleased` section today, so one is added. Follow the existing voice: `- fix: **bold summary.** prose`, one bullet per logical change, naming the measured evidence and ending with `Change set: ` and the list of touched files.
- `docs/claim-lease-protocol.md` and `docs/vault-api-task-index.md` — the doc voice and structure this repository uses: an `# H1` title, a short framing paragraph that says whether the contents are invariants or configuration, then `##` sections.
- `docs/executor-metrics-contract.md` — the metric contract. **Do not edit it**: this change adds no metric. Read it only to confirm that no metric name must be added.
- `pkg/log_capture.go` — the capture: `LogCapture`, `logTailBuffer`, `Start` / `Tail` / `Release`, `newClientLogStreamer`, the four event names and their V-levels.
- `pkg/result_publisher.go` — `logTailBlock` (buffer first, API read as fallback, redaction and `logFence` at that single point) and the deferred release in `publishFailure`.
- `pkg/job_watcher.go` — where the capture starts (`HandlePod`, on `corev1.PodRunning`) and where it is released (`HandleJob` terminal branches, the pod informer's `DeleteFunc`).
- `pkg/agent_configuration.go` — `EffectiveRunDeadlineSeconds()` and `EffectiveZombieJobTimeoutSeconds()`; `pkg/spawner/job_spawner.go` — `applyActiveDeadlineSeconds`, which stamps the value onto `Job.Spec.ActiveDeadlineSeconds`.
- `specs/completed/021-capture-failed-job-log-in-failure-section.md` — the earlier contract this fixes the normal-case failure of. The new document supersedes nothing; it explains why that spec's fallback had become the normal path.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md` — entry format, verb style, `## Unreleased` rules
- `/home/node/.claude/plugins/marketplaces/coding/docs/documentation-guide.md` — doc voice and structure

Verified facts (do not re-derive):
- The measured evidence from the spec: five failure records across 2026-11-26 → 2026-11-30 on the `go-version-check` lane (four `deadline_exceeded`, one `pod_crash_no_stdout`), none carrying a `- **Log tail:**` block; the executor log line names `container "agent" in pod "<pod>" is terminated` for job `go-version-check-agent-cddb73cf-20261130002357`, pod `go-version-check-agent-cddb73cf-20261130002357-rlghl`.
- The four events the capture emits: `event=log_capture_started`, `event=log_capture_released`, `event=log_capture_unavailable` (all V(1)) and `event=log_capture_stream_error` (V(1), only when the scanner fails while the context is still live).
- `EffectiveRunDeadlineSeconds()` returns `RunBudgetSeconds` when it is set and smaller than the zombie timeout, otherwise the effective zombie timeout; `ZombieJobTimeoutSeconds` is also the zombie sweeper's threshold — one config value with two consumers.
- The capture's bounds are the existing package constants `logTailMaxLines` (200) and `logTailMaxBytes` (64 * 1024) from `pkg/pod_log_reader.go`; per-Job memory is bounded by `logTailMaxBytes`.
- The follow request sets `Follow` and `TailLines` and deliberately not `LimitBytes`, because the kubelet ends a follow stream at that cap (keeping the first bytes rather than the last).
</context>

<requirements>
This prompt is the third of three for spec 026: prompts 1 and 2 create `pkg/log_capture.go` and rewrite `logTailBlock`, so run it only after both are complete.

1. **Add `## Unreleased` to `CHANGELOG.md`**, immediately above `## v0.71.2`, separated by a blank line. One bullet starting with `fix: `, in the file's existing voice, that:
   - states the defect: a failed run-once Job's failure record never carried a log tail, because the tail was read only after the container had terminated, and the log API refuses a terminated container; the read failure was logged at V(1) and swallowed, so the record was published without a `- **Log tail:**` block;
   - names the measured evidence: five failure records across 2026-11-26 → 2026-11-30 on the `go-version-check` lane (four deadline kills, one crash), none with a tail, and the executor line naming `container "agent" in pod "<pod>" is terminated` for that Job — a container-state refusal, not a missing pod;
   - states the fix: the executor now streams a running Job pod's log into a bounded per-Job buffer (the last 200 lines / 64 KiB), the failure publish composes that buffer in preference to the API read, and the API read remains the fallback for a capture that never started (an executor restart, a pod that never reached Running);
   - states the release ordering: the publish reads the buffer before releasing it, the release runs on every return path including a failed publish, and a Job's capture is released at terminal state, on success, and on pod deletion;
   - states what did not change: the single composition point (redaction and fence), the frozen `PublishFailure` signature, the success path, the `log_tail_unavailable` line, the zombie sweeper, and the RBAC (no new grant);
   - states the bounds and the cost: `logTailMaxBytes` per Job, one goroutine per running Job;
   - ends with `Change set: ` and the list: `pkg/log_capture.go`, `pkg/log_capture_internal_test.go`, `pkg/log_capture_test.go`, `pkg/log_capture_wiring_test.go`, `pkg/log_capture_wiring_internal_test.go`, `pkg/result_publisher.go`, `pkg/job_watcher.go`, `pkg/factory/factory.go`, `main.go`, `mocks/log_capture.go`, `docs/log-capture.md`, `CHANGELOG.md`.
   Do not rename an existing version heading and do not modify any released section.

2. **Create `docs/log-capture.md`** with an `# H1` title and these `##` sections. It must state, accurately, that the contents are invariants and that there is no knob, flag or opt-out for any of them:

   - **Why the read at publish time fails.** A failed Job's failure record composes its tail at publish time, which is after the Job reached a terminal condition. By then the deadline has terminated the **container**, and the log API refuses to serve a terminated container (`container "<name>" in pod "<pod>" is terminated`). The pod object still exists at that moment; the failure is a container-state refusal, not a missing pod. The earlier read-at-publish-time path was designed to fail only in the rare case where the pod had already been garbage-collected; instead it failed in the normal case, because the deadline terminates the container before the publish reads the log.
   - **What is captured, and when.** While the pod is `Running` the executor opens a follow stream (`PodLogOptions{Follow: true, TailLines: 200}`) and appends every line to a ring buffer holding the most recent `logTailMaxLines` lines and `logTailMaxBytes` bytes. The buffer keeps the newest output; a server-side byte cap is deliberately not used because the kubelet ends a follow stream at that cap, which would keep the first bytes instead of the last. The stream starts ahead of the pod informer's cache-sync barrier, because a pod already Running during the initial list is the one the deadline will terminate first.
   - **The capture lifecycle and its release paths.** One entry per Job name; starting twice opens one stream; the entry is inserted before the stream goroutine so a concurrent read sees it. Release stops the stream and drops the buffer, and is idempotent. It happens on every failure-publish return path (including a failed publish, after the buffer was read), on a succeeded Job, on a failed Job, and on pod deletion. A completed Job retains no goroutine and no buffer.
   - **The fallback, and when it is used.** The publish composes the buffer when an entry exists. When none exists — the executor restarted mid-run, the pod never reached `Running`, or the stream could not be opened — the existing API read is used exactly as before. A capture that exists but holds no output yields no block and does not fall back. The store-miss path carries no pod and therefore no tail, as before.
   - **Redaction and fencing.** The captured text is untrusted container output. It is redacted and fenced at the single composition point (`logTailBlock`), with a fence longer than any backtick run in the tail, so a log line cannot close the block and inject markdown into the record. Redaction happens before the section string is built; an unredacted value never exists as part of a composed section.
   - **The relationship to the effective run deadline.** The deadline is `EffectiveRunDeadlineSeconds()` = min(`ZombieJobTimeoutSeconds`, `RunBudgetSeconds` when set), stamped on the Job as `ActiveDeadlineSeconds`. `ZombieJobTimeoutSeconds` is also the zombie sweeper's threshold: one config value with two consumers, not two independent knobs. The capture follows the pod's lifecycle and reads no deadline, so a change to the deadline needs no capture change.
   - **Cost and bounds.** Per-Job memory is bounded by `logTailMaxBytes`; the number of concurrent captures is bounded by the number of running Jobs the executor tracks; one goroutine per running Job.
   - **Observability.** The four log events and their V-levels: `event=log_capture_started task=<id> job=<name> pod=<ns>/<pod>`, `event=log_capture_released job=<name>`, `event=log_capture_unavailable task=<id> job=<name> pod=<ns>/<pod> error=<err>` (the capture marks itself absent and the publish falls back), and `event=log_capture_stream_error task=<id> job=<name> pod=<ns>/<pod> error=<err>` (only when the scanner fails while the context is still live). State that the fix adds **no metric**, and that a missed release is detected by comparing the started and released counts for a window.
   - **No new privilege.** The capture reads through the `pods/log` grant the executor already holds; there is no new RBAC.

   The document must not describe a config knob, a flag, an opt-out, a metric, a second composition path, a deadline read, or a log-shipping pipeline — none of those shipped.

3. **Do not change any Go file, test, mock, Makefile or metric name in this prompt.**

4. Before finishing, re-run `<verification>` and walk each requirement above against the change.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- `ROOTDIR=/workspace make precommit` must still exit 0; this prompt changes no Go code, so it must pass unchanged.
- The changelog entry goes in `## Unreleased`, above `## v0.71.2`; released sections stay byte-identical, and no existing heading is renamed.
- The `# Changelog` preamble above `## Unreleased` stays byte-identical: insert the new section and nothing else. Do not add the SemVer block `changelog-guide.md` shows — this repo's preamble is intentionally short.
- The doc describes only what shipped: no config knob, no flag, no opt-out, no Prometheus metric, no second composition path, no deadline read, no log-shipping pipeline.
- The doc must not restate the earlier spec's contract as broken; it explains why that spec's fallback became the normal path, and what now makes it the rare path again.
- No metric is added, so `docs/executor-metrics-contract.md` is not edited.
- ISO dates (`2026-11-30`) everywhere a date appears.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — exits 0.
- `test -f docs/log-capture.md` — the document exists.
- `grep -n '^## Unreleased' CHANGELOG.md` — returns line ≥ 1.
- `grep -A3 '## Unreleased' CHANGELOG.md | grep -i 'log tail'` — returns ≥ 1 line (the fix is named).
- `test "$(grep -n '^## Unreleased' CHANGELOG.md | cut -d: -f1)" -lt "$(grep -n '^## v0.71.2' CHANGELOG.md | cut -d: -f1)"` — the unreleased section sits above the released one.
- `test "$(grep -c 'event=log_capture_started' docs/log-capture.md)" -ge 1` — the started event is documented.
- `test "$(grep -c 'event=log_capture_released' docs/log-capture.md)" -ge 1` — the released event is documented.
- `test "$(grep -c 'event=log_capture_unavailable' docs/log-capture.md)" -ge 1` — the unavailable event is documented.
- `test "$(grep -c 'EffectiveRunDeadlineSeconds' docs/log-capture.md)" -ge 1` — the deadline relationship is documented.
- `test "$(grep -c 'Follow: true' docs/log-capture.md)" -ge 1` — the follow stream is documented.
- `test "$(grep -c 'logTailMaxBytes' docs/log-capture.md)" -ge 1` — the bound is documented.
- `test "$(grep -c 'pods/log' docs/log-capture.md)" -ge 1` — the unchanged privilege is documented.
- `! grep -qE 'log_capture_[a-z_]*_(total|bytes|count)' docs/log-capture.md` — no log-capture metric is invented.
- `test -s CHANGELOG.md && test -s docs/log-capture.md` — both deliverables are non-empty. (No `git` command: `.git` is masked in the container, and an untracked `docs/log-capture.md` would not appear in `git diff` even if it ran.)
</verification>

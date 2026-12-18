---
status: completed
summary: Set JobName on the failure path's trigger_count increment, bumped github.com/bborbe/agent to v0.154.0, added tests for the JobName/omitempty contract, and recorded the fix in CHANGELOG.md
execution_id: agent-task-executor-increment-job-exec-074-publish-failure-increment-job-name
dark-factory-version: v0.201.4
created: "2026-12-18T09:35:00Z"
queued: "2026-12-18T10:18:23Z"
started: "2026-12-18T10:31:51Z"
completed: "2026-12-18T10:42:46Z"
---

# Name the Job on the failure trigger-count increment

<summary>
- A failure's trigger-count bump now carries the Job name it is for.
- The controller can use that name to ignore a repeat bump for the same task and Job.
- The spawn-time trigger-count bump stays unnamed and unconditional.
- No other command the executor publishes changes.
- Tests assert the Job name is on the failure increment and absent from the spawn increment.

</summary>

<objective>
Set the optional `JobName` field on the `trigger_count` increment command the failure path publishes, so the task controller can make a repeated synthetic-failure publish for the same Job idempotent per `(job, task)`.
</objective>

<context>
Read `README.md` for project conventions (this repo has no `CLAUDE.md`).

Read `pkg/result_publisher.go` — `publishFailure` builds `incrementCmd := taskcmd.IncrementFrontmatterCommand{...}` right after the `UpdateFrontmatterCommand`, and `PublishIncrementTriggerCount` builds a second `IncrementFrontmatterCommand` for the spawn-time charge. `taskcmd` is `github.com/bborbe/agent/command/task`.

Read `pkg/result_publisher_test.go` — the `Describe("PublishFailure", ...)` case (message[0] decoded via `decodeUpdateFrontmatterCommand`, message[1] via `decodeIncrementFrontmatterCommand`), and the `Describe("PublishIncrementTriggerCount", ...)` case. Follow their existing Ginkgo v2 / Gomega style.

Read `go.mod` — the module depends on `github.com/bborbe/agent` (currently `v0.141.1`). Release **`v0.154.0`** of `github.com/bborbe/agent` carries the optional `JobName string` field (`json:"jobName,omitempty"`) on `IncrementFrontmatterCommand`.

Why: when a Job fails with its task already gone from an executor's in-memory store, every executor watching the namespace publishes a synthetic failure for the same Job, and each sends its own `trigger_count` increment — two executors took a prototype vehicle from 1 to 3 against a cap of 3. The controller will skip a repeat increment for the same task and Job once the command names the Job.
</context>

<requirements>
1. In `pkg/result_publisher.go` `publishFailure`, set `JobName: jobName` on the `incrementCmd` `taskcmd.IncrementFrontmatterCommand` (the command published right after the `UpdateFrontmatterCommand` in that function). Leave the other fields unchanged.
2. Leave `PublishIncrementTriggerCount`'s `IncrementFrontmatterCommand` without a `JobName` (empty): the spawn-time charge is unconditional and has no Job yet.
3. Bump `github.com/bborbe/agent` in `go.mod` to `v0.154.0`: run `go get github.com/bborbe/agent@v0.154.0` then `go mod tidy` AFTER the code referencing `incrementCmd.JobName` is written, not before. Confirm `go doc github.com/bborbe/agent/command/task.IncrementFrontmatterCommand` shows the `JobName` field.
4. In `pkg/result_publisher_test.go`:
   - in the existing `Describe("PublishFailure", ...)` case, assert `incCmd.JobName` equals the Job name passed to `PublishFailure`, assert `incCmd.Validate(ctx)` succeeds, and assert the encoded message JSON contains `"jobName":"claude-20260418120000"`;
   - in the existing `Describe("PublishIncrementTriggerCount", ...)` `It("sends IncrementFrontmatterCommand with trigger_count and delta 1", ...)` case, assert `cmd.JobName` is empty and the encoded message JSON contains no `"jobName"` key (the `omitempty` contract).
5. Add a `## Unreleased` section to `CHANGELOG.md` (directly below the preamble, above the newest `## vX.Y.Z` header; create it only if absent — never rename or edit a released section) with exactly one bullet prefixed `fix:` that names the `JobName` carried on the failure `trigger_count` increment and why.
6. Before finishing, re-run `<verification>` and confirm every command passes; walk each requirement above against the change.
</requirements>

<constraints>
- Do NOT commit, push, tag or release. Leave the working tree for the caller.
- Do NOT set `JobName` on the spawn-time `PublishIncrementTriggerCount` command.
- Do NOT change any other command, dedupe logic or log line.
- Tests use Ginkgo v2 / Gomega, matching the existing test files.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — must pass.
</verification>

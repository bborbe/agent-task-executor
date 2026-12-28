---
status: completed
summary: parkSucceededWithoutPhaseMove now accepts the executor's in-memory spawn record as prior-run evidence when the vault lost the spawn marker, with regression tests and a changelog entry.
execution_id: agent-task-executor-park-spawn-marker-exec-080-fix-park-on-lost-spawn-marker
dark-factory-version: v0.201.8
created: "2026-12-28T11:55:00Z"
queued: "2026-12-28T10:51:55Z"
started: "2026-12-28T10:59:10Z"
completed: "2026-12-28T11:05:17Z"
---

# fix: park a succeeded task when the vault lost its spawn marker

<summary>
- A task whose job succeeded but whose phase never moved is parked instead of re-spawned, even when the vault lost the spawn marker
- The park decision now also accepts the executor's own in-memory record of the spawn as evidence the job ran here
- A task with no evidence of a run, in the vault or in memory, still never parks
- The lost-claim park door and every other spawn gate are unchanged
- A regression test reproduces the lost-marker case and proves the park now publishes
- The change is recorded in the changelog
</summary>

<objective>
A succeeded task whose vault record carries neither `current_job` nor `job_started_at` — because the spawn-notification write was lost during a vault outage — currently skips the succeeded-job park and is re-spawned on every pass, bounded only by the trigger cap when the task has a ref or max_triggers and unbounded otherwise. Make `parkSucceededWithoutPhaseMove` accept the executor's own in-memory spawn record as the prior-run evidence when the vault copy has none, so the park publishes `human_review` as designed.
</objective>

<context>
Read `README.md` and any `CLAUDE.md` for project conventions.

Read these files in full before changing anything:
- `pkg/handler/park_succeeded.go` — `parkSucceededWithoutPhaseMove` and its `if !taskShowsPriorRun(current) { return false }` guard (the guard to widen). Read the long comment above the guard; it explains why the guard exists and what a park may never do.
- `pkg/handler/claim_wiring.go` — `taskShowsPriorRun` (the shared predicate: a non-empty `current_job` or `job_started_at`). Do NOT change it; the lost-claim park door uses it too.
- `pkg/handler/task_event_handler.go` — `storeSpawnedJob`: it clones the task and stamps `current_job` and `job_started_at`, then `h.taskStore.Store(task.TaskIdentifier, stored)`.
- `pkg/task_store.go` — `Load(id) (lib.Task, bool)` returns the in-memory entry `storeSpawnedJob` wrote.
- `pkg/handler/park_succeeded_internal_test.go` — the existing plain-`testing` suite for `parkSucceededWithoutPhaseMove`, including its `parkFixture` handler helper. (The `taskShowsPriorRun` cases live in `pkg/handler/claim_prior_run_internal_test.go` via `attributablePriorRun`.)
- `pkg/handler/task_event_handler.go` — `NewTaskEventHandler`, to confirm `h.taskStore` is always constructed with the handler.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2/Gomega and Counterfeiter conventions.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `github.com/bborbe/errors`, never `fmt.Errorf`.
- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md` — the `## Unreleased` bullet format.

Verified facts (do not re-derive):
- `taskShowsPriorRun(task lib.Task) bool` returns true when the task's frontmatter has a non-empty `current_job` or `job_started_at` (`pkg/handler/claim_wiring.go`).
- `storeSpawnedJob` runs at every spawn (`finish_spawn.go`), before the spawn notification is published, and writes `current_job` and `job_started_at` into the in-memory `taskStore` entry for the task identifier.
- The vault write for the spawn notification is asynchronous; a vault outage can drop it, leaving the vault record with neither key while the in-memory entry still carries them (measured 2026-12-28, task `a5fd457d-aafe-59f1-9d5b-e3217fcf91a5`: `git-rest write file … context deadline exceeded` for six minutes, then the delivery write landed alone).
- `h.view` is the fresh vault view; `parkSucceededWithoutPhaseMove` returns false when `h.view == nil` or `h.view.Get` misses.
</context>

<requirements>
1. **Widen the prior-run guard in `parkSucceededWithoutPhaseMove` (`pkg/handler/park_succeeded.go`).** Replace:
   ```go
   if !taskShowsPriorRun(current) {
       return false
   }
   ```
   with a call to a new helper:
   ```go
   if !h.priorRunRecorded(current) {
       return false
   }
   ```
   Add the helper on `*taskEventHandler` in the same file:
   ```go
   // priorRunRecorded reports whether some Job ran this task. The fresh view is
   // the first source: the spawn notification writes current_job and
   // job_started_at to the vault. The in-memory task store is the second:
   // storeSpawnedJob stamps the same two keys at spawn, so a spawn-notification
   // write the vault lost during an outage does not make a run this executor
   // started invisible. Without it the park is skipped, the task is re-spawned,
   // and the re-run repeats (bounded only by the trigger cap, if any) — measured 2026-12-28
   // on task a5fd457d-aafe-59f1-9d5b-e3217fcf91a5.
   func (h *taskEventHandler) priorRunRecorded(current lib.Task) bool {
       if taskShowsPriorRun(current) {
           return true
       }
       stored, ok := h.taskStore.Load(current.TaskIdentifier)
       if !ok {
           return false
       }
       return taskShowsPriorRun(stored)
   }
   ```
   Guard for a nil `h.taskStore` the same way `h.view` is guarded, so a bare test handler still returns false rather than panicking; add a test case for this in requirement 3. (The guard only covers the view-missing case — a view that does carry prior-run evidence still reaches `publishPark`, which dereferences `h.taskStore`.)

2. **Update the comment above the guard** so it names both evidence sources and keeps the reason the guard exists (a shared success record alone is not evidence this cluster ran the task; a task with neither on-disk nor in-memory evidence still never parks).

3. **Add regression specs** in `pkg/handler/park_succeeded_internal_test.go` (plain `testing`, matching that file's style):
   - A task whose fresh view has neither `current_job` nor `job_started_at`, but whose in-memory `taskStore` entry carries `current_job` (stamped the way `storeSpawnedJob` does), and whose success record is older than the grace and `last_result_status: done`, now parks (`parkSucceededWithoutPhaseMove` returns true and the publisher records the park).
   - A task with neither on-disk nor in-memory evidence still returns false and publishes nothing.
   - An in-memory entry that carries only `job_started_at` also counts.

4. **Update the changelog**: `CHANGELOG.md` has no `## Unreleased` section — add one directly above the newest `## v` heading (below the preamble block) with one `- fix:` bullet describing the fix in the repo's existing bullet style.

5. Before finishing, re-run `<verification>` and confirm it passes; walk each requirement above against the change.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git
- Existing tests must still pass
- Do NOT change `taskShowsPriorRun` itself or the lost-claim park path
- Use `github.com/bborbe/errors` for wrapping; no `fmt.Errorf`
- Keep new code within the repo's lint budgets (funlen 80, gocognit 20, nestif 4)
</constraints>

<verification>
Run `make precommit` — must pass.
</verification>

---
status: completed
summary: Added a TaskStore spawn record that survives the job watcher's success eviction and wired it into storeSpawnedJob, pruning, and the park guard, with regression tests and changelog.
execution_id: agent-task-executor-park-spawn-marker-exec-081-fix-park-on-local-spawn-record
dark-factory-version: v0.201.8
created: "2026-12-28T12:35:00Z"
queued: "2026-12-28T11:33:41Z"
started: "2026-12-28T11:42:09Z"
completed: "2026-12-28T11:51:49Z"
---

# fix: park a succeeded task from a local spawn record that survives the success eviction

<summary>
- The succeeded-job park keeps its evidence after the job watcher evicts the task entry
- The executor remembers each task it spawned for, separately from the task entry
- The spawn record is pruned with the same retention as the success record
- A task with no vault marker and no local spawn record still never parks
- Regression tests cover the post-eviction park path and the new store methods
- The change is recorded in the changelog
</summary>

<objective>
The previous fix made `parkSucceededWithoutPhaseMove` accept the in-memory `taskStore` task entry as prior-run evidence, but `handleSucceeded` (`pkg/job_watcher.go`) deletes that entry on Job success — seconds after completion — while the park only runs after the 900 s write-back grace. Record the spawn in a `TaskStore` map that is not evicted on success and read that from the guard, so a task whose vault record lost its spawn marker is parked instead of re-spawned.
</objective>

<context>
Read `README.md` and any `CLAUDE.md` for project conventions.

Read these files in full before changing anything:
- `pkg/task_store.go` — `TaskStore` fields, `NewTaskStore`, `MarkSucceeded` (the existing per-task record that outlives the task entry), `PruneSucceededBefore`, `Store`, `Load`, `Delete`.
- `pkg/job_watcher.go` — `handleSucceeded`: it publishes the current_job clear and calls `w.taskStore.Delete(taskID)` on success. Do NOT change this.
- `pkg/handler/task_event_handler.go` — `storeSpawnedJob` (stamps `current_job`/`job_started_at` and calls `h.taskStore.Store`), and the `PruneSucceededBefore` call near the reconcile pass (search for `PruneSucceededBefore`).
- `pkg/handler/park_succeeded.go` — `priorRunRecorded` (the helper the previous commit added) and the `if !h.priorRunRecorded(current)` guard in `parkSucceededWithoutPhaseMove`.
- `pkg/handler/park_succeeded_internal_test.go` — `parkFixture` and the four regression tests added by the previous commit (lines ~78-168).
- `pkg/task_store_test.go` — the existing Ginkgo v2/Gomega suite for the TaskStore (`package pkg_test`); add the new cases as `It` blocks inside its `Describe("TaskStore", …)`.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2/Gomega and Counterfeiter conventions.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `github.com/bborbe/errors`, never `fmt.Errorf`.
- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md` — the `## Unreleased` bullet format.

Verified facts (do not re-derive):
- `handleSucceeded` (`pkg/job_watcher.go`) deletes the task entry on success (`w.taskStore.Delete(taskID)`), which is why `h.taskStore.Load(id)` in `priorRunRecorded` finds nothing at the 900 s park.
- `TaskStore` is a thread-safe map with `mu sync.RWMutex`; all methods take `s.mu.Lock()` / `s.mu.RLock()`.
- `storeSpawnedJob` runs on every spawn (called from `finishSpawn` in `pkg/handler/finish_spawn.go`), before the spawn notification is published.
- `PruneSucceededBefore` is called once in `pkg/handler/task_event_handler.go` with `h.currentDateTime.Now().Time().Add(-successRecordRetention)`.
- `h.currentDateTime.Now()` returns a `libtime.DateTime`; `.Time()` is the `time.Time`.
</context>

<requirements>
1. **Add the local spawn record to `TaskStore` (`pkg/task_store.go`).**
   - Add a `spawned map[lib.TaskIdentifier]time.Time` field to `TaskStore` and initialise it in `NewTaskStore`.
   - Add `MarkSpawned(id lib.TaskIdentifier, at time.Time)` with a GoDoc comment: records that this executor created a Job for the task at `at`; the record is not cleared by `Delete`. Under `s.mu.Lock()`.
   - Add `WasSpawnedHere(id lib.TaskIdentifier) bool` with a GoDoc comment: reports whether a spawn record exists for the task. Under `s.mu.RLock()`.
   - Add `PruneSpawnedBefore(cutoff time.Time)` with a GoDoc comment: drops entries whose time is before `cutoff`. Under `s.mu.Lock()`.
   - The map is NOT cleared by `Delete` — `Delete` removes only the task entry, which the job watcher evicts on success.
2. **Record the spawn (`pkg/handler/task_event_handler.go`).** In `storeSpawnedJob`, capture `now := h.currentDateTime.Now()` once and use it for the `job_started_at` string and for `h.taskStore.MarkSpawned(task.TaskIdentifier, now.Time())` after `h.taskStore.Store(task.TaskIdentifier, stored)`.
3. **Prune it (`pkg/handler/task_event_handler.go`).** At the existing `h.taskStore.PruneSucceededBefore(...)` call, also call `h.taskStore.PruneSpawnedBefore(...)` with the same cutoff (`h.currentDateTime.Now().Time().Add(-successRecordRetention)`).
4. **Read the spawn record in the park guard (`pkg/handler/park_succeeded.go`).** In `priorRunRecorded`, replace the `h.taskStore.Load(current.TaskIdentifier)` lookup with `h.taskStore.WasSpawnedHere(current.TaskIdentifier)`. Keep the `taskShowsPriorRun(current)` first check and the nil-`h.taskStore` guard. Update the comment to state the local spawn record outlives the task entry the job watcher evicts on success, and that it is the evidence the 900 s park needs when the vault lost the spawn marker.
5. **Tests.**
   - `pkg/task_store_test.go`: a test that `MarkSpawned` then `WasSpawnedHere` is true; that `Delete` leaves `WasSpawnedHere` true; that `PruneSpawnedBefore` drops an older entry and keeps a newer one.
   - `pkg/handler/park_succeeded_internal_test.go` (or `finish_spawn_ordering_internal_test.go`): a test that `h.storeSpawnedJob(task, "job-1")` records the spawn — assert `h.taskStore.WasSpawnedHere(task.TaskIdentifier)` is true afterwards — so the requirement-2 wiring is covered, not only the store method.
   - `pkg/handler/park_succeeded_internal_test.go`: change the two regression tests that used `h.taskStore.Store(...)` to use `h.taskStore.MarkSpawned(task.TaskIdentifier, now.Add(-longAgo))` — they now exercise the same path, so fold them into one (or repurpose `ParksWithOnlyInMemoryJobStartedAt` for a distinct case) and update the test name/comment so it no longer claims a `job_started_at`-only distinction.
   - `pkg/handler/park_succeeded_internal_test.go`: add a test that starts from `parkFixture`, deletes `current_job` and `job_started_at` from the view task (so the guard cannot short-circuit on `taskShowsPriorRun` and must reach `WasSpawnedHere`), calls `h.taskStore.MarkSpawned(task.TaskIdentifier, now.Add(-longAgo))` and then `h.taskStore.Delete(task.TaskIdentifier)` (simulating the job watcher's success eviction), and asserts `parkSucceededWithoutPhaseMove` still returns true and publishes one park; keep the "no evidence → no park" and nil-store tests.
6. **Update the changelog**: add one `- fix:` bullet under the existing `## Unreleased` heading in `CHANGELOG.md` describing this follow-up (the local spawn record survives the success eviction).
7. Before finishing, re-run `<verification>` and confirm it passes; walk each requirement above against the change.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git
- Existing tests must still pass
- Do NOT change `taskShowsPriorRun` or `handleSucceeded`'s `Delete` call
- Use `github.com/bborbe/errors` for wrapping; no `fmt.Errorf`
- Keep new code within the repo's lint budgets (funlen 80, gocognit 20, nestif 4)
</constraints>

<verification>
Run `make precommit` — must pass.
</verification>

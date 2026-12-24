---
status: completed
spec: [028-task-file-lock-release-and-docs]
summary: Wired the task-file lock release from a terminal Job's four annotations through ClaimReleaser.ReleaseTaskLock and Manager.ReleaseFromJob, leaving the claim release path unchanged when the lock is off.
execution_id: ece40861-71ae-5d8a-93f4-4fe6481190f6-exec-077-spec-027-release-from-job
dark-factory-version: dev
created: "2026-12-24T00:20:00Z"
queued: "2026-12-24T08:48:07Z"
started: "2026-12-24T14:01:09Z"
completed: "2026-12-24T14:15:24Z"
---

# Release the lock from the Job's annotations when a Job ends

<summary>
- When a Job ends, the executor releases its task's lock by the id written on the Job, so a restarted executor and a Job that ended while it was away release too.
- A failed Job releases at once; a succeeded Job holds the lock until the result is in the remote task file, or until an upper limit.
- A wrong or missing lock id stops the release; a failed release is retried until the lock's end.
- The release rides the job-end worker pool, so a slow vault-api call does not block the Job informer.
- A re-delivered terminal Job after a completed release sends no second release.
- The claim release path is unchanged while the lock is off.

</summary>

<objective>
Wire the lock release into the job-end path: a terminal Job's lock is released from its four annotations through a lock-aware release on the `ClaimReleaser`; the claim release path is untouched when the lock is off. The release uses the Job's annotations, not the in-memory held map.
</objective>

<context>
This prompt is run only after `bborbe/agent-task-executor#319` (job-end worker pool: `pkg/job_end_queue.go`, `jobEndQueue`, `EnqueueJobEnd`, `processJob`, `runJobEndWorker`, `DefaultJobEndWorkers`, `jobEndRetryWindow`), `#320` (`spawnPhase` in `pkg/handler/run_failure.go`) and `#322` (the assignee-lock admission split) are merged, and after prompts 1 and 2 of this spec. Read the actual files at implementation time and rely on names, not on present line numbers. `pkg/job_watcher.go` is also shared with the worker on "The Executor Loses Its Job Watch 44-72 Times a Day and Records the Pod as Crashed": coordinate and rebase. The `SpawnJob`-failure lock handoff after a `200` take belongs to prompt 2, not this prompt.

Read these files in full before changing anything:

- `pkg/job_watcher.go` — `JobWatcher` interface (`EnqueueJobEnd`, `HandleJob`, `IsJobEndPending`), `Run`, `runJobEndWorker`, `processJob`, `releaseClaim(ctx, taskID, jobName string)` (void in #319), `releaseClaimAfterSuccess`, `releaseSucceededJobClaim`, `claimReleaseAllowed`, `handleSucceededJob`, `handleSucceeded`, `tracksJob`, `TaskPhaseAnnotationKey`.
- `pkg/job_end_queue.go` — `jobEndQueue`, `JobEndKey`, `JobEndKeyOf`, `jobEndRetryWindow` (900 s), `jobEndRetryDelay`.
- `pkg/claim_releaser.go` — `ClaimReleaser` (`ReleaseTaskClaim`, `ReleaseTaskClaimAfterSuccess` returns error in #319).
- `pkg/handler/claim_lifecycle.go` — `ReleaseTaskClaim`, `ReleaseTaskClaimAfterSuccess`, `releaseTaskClaimLocked`, `releaseTaskClaimLockedWith`; `pkg/handler/task_event_handler.go` — `lockClaimRelease`, `spawnPendingFor` (they live there, not in `claim_lifecycle.go`), the `taskEventHandler` fields (`lockEnabled`, `lockManager`, `lockConfig` from prompt 2).
- `pkg/handler/run_failure.go` — `spawnPhase(task)`.
- `pkg/lock/manager.go` from prompt 1 — `Manager.ReleaseFromJob(ctx, taskID, lockID string, lockValidUntil time.Time, takeStatus, takePhase string, succeeded bool, completedAt time.Time) error`.
- `pkg/spawner/job_spawner.go` from prompt 2 — `LockInfo`, the four lock annotations and `SpawnJob(ctx, task, config, sessionID, lock *LockInfo)`.
- `pkg/claim/success_grace.go` — `SuccessGracePeriod` (900 s).
- `pkg/metrics/metrics.go` — `executor_lock_total` / `LockTotal` from prompt 1.
- `docs/claim-lease-protocol.md` — the claim release protocol this path sits beside (prompt 4 points at `docs/lock.md`).

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2 / Gomega conventions
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md` — `event=` key=value log style and V-levels
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-mocking-guide.md` — counterfeiter directive and fake usage
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-concurrency-patterns.md` — mutex-guarded state
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `errors.Wrapf(ctx, err, ...)` style
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-time-injection.md` — the injected clock
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-licensing-guide.md` — the BSD header every new file carries

Verified facts (do not re-derive):
- The lock annotations written by prompt 2: `agent.benjamin-borbe.de/lock-id`, `agent.benjamin-borbe.de/lock-valid-until` (RFC3339 UTC), `agent.benjamin-borbe.de/lock-take-status`, `agent.benjamin-borbe.de/lock-take-phase`. The existing phase annotation is `agent.benjamin-borbe.de/phase` (`TaskPhaseAnnotationKey`, defined in `pkg/task_store.go`).
- In #319 `processJob` returns an error when a network call failed and the job-end worker retries the key with backoff up to `jobEndRetryWindow` (900 s); `handleSucceededJob` calls `releaseSucceededJobClaim` and returns its error; the failed path calls `releaseClaim(ctx, taskID, job.Name)` then `handleTerminal` then `releaseLogCapture`.
- `releaseClaim` and `releaseSucceededJobClaim` are guarded by `claimReleaseAllowed` (the `tracksJob`/superseded guard and a nil releaser check).
- A Job with no `lock-id` annotation is a lock-off Job: the existing claim release path must run unchanged.
- `job.Status.CompletionTime` may be nil; a succeeded Job with no completion time releases immediately (no timestamp invented).
- There is no generated `FakeClaimReleaser` and no `mocks/claim_releaser.go`; the `ClaimReleaser` implementations in the tests are hand-rolled: `recordingClaimReleaser` (`pkg/job_watcher_success_before_sync_test.go`), `slowClaimReleaser` (`pkg/job_watcher_end_queue_test.go`), `endFlakyReleaser` (`pkg/job_end_queue_internal_test.go`).
- `pkg/handler/claim_lifecycle_test.go` does not exist; the new handler test file is `pkg/handler/claim_lifecycle_lock_test.go`.
- `lockValidUntil` zero from an unparseable/empty annotation is treated by the manager as unknown: the success hold uses `completedAt + 900 s` only, and a release still sends the DELETE by `lock_id`.
</context>

<requirements>
1. **Extend the release seam in `pkg/claim_releaser.go`.** Add to `ClaimReleaser`:

   ```go
   // ReleaseTaskLock releases (or holds) the task-file lock using the values from
   // the Job's annotations. succeeded=true holds until the result lands or an
   // upper limit; succeeded=false releases immediately. It returns an error only
   // when the release should be retried by the job-end worker; a pending outcome
   // (503/conflict) is kept by the lock manager's Tick and returns nil.
   ReleaseTaskLock(
   	ctx context.Context,
   	taskID lib.TaskIdentifier,
   	lockID string,
   	lockValidUntil time.Time,
   	takeStatus string,
   	takePhase string,
   	succeeded bool,
   	completedAt time.Time,
   ) error
   ```

   Adding `ReleaseTaskLock` to `ClaimReleaser` breaks every hand-rolled implementation in the tests: add a matching `ReleaseTaskLock` method (recording/no-op) to `recordingClaimReleaser` (`pkg/job_watcher_success_before_sync_test.go`), `slowClaimReleaser` (`pkg/job_watcher_end_queue_test.go`) and `endFlakyReleaser` (`pkg/job_end_queue_internal_test.go`). There is no generated `FakeClaimReleaser` and no `mocks/claim_releaser.go`; do not create one and do not hand-edit `mocks/`.

2. **`pkg/job_watcher.go` — read the annotations on a terminal Job.** In #319 `releaseClaim(ctx, taskID, jobName string)` is void and takes only the Job name. Change it to `releaseClaim(ctx context.Context, taskID lib.TaskIdentifier, job *batchv1.Job) error` (failed Jobs only, always `succeeded=false`) and update both callers — `processJob`'s failed path and the nil-`CompletionTime` branch of `releaseSucceededJobClaim` (reached only for lock-off Jobs because `releaseSucceededJobClaim` checks `lock-id` at the top, before that branch) — to pass `job` and propagate the error. In `releaseSucceededJobClaim` (after the existing `claimReleaseAllowed` guard and before the nil-`CompletionTime` branch) and in `releaseClaim` (failed Job, `succeeded=false`), when `job.Annotations["agent.benjamin-borbe.de/lock-id"]` is non-empty:
   - parse `lock-valid-until` as RFC3339 (an unparseable or empty value → `time.Time{}`; the manager treats a zero `ValidUntil` as unknown);
   - call `w.claimReleaser.ReleaseTaskLock(ctx, taskID, lockID, lockValidUntil, job.Annotations["agent.benjamin-borbe.de/lock-take-status"], job.Annotations["agent.benjamin-borbe.de/lock-take-phase"], succeeded, completedAt)` with `succeeded` `false` in `releaseClaim` and `true` in `releaseSucceededJobClaim`; `completedAt` is `job.Status.CompletionTime.Time` when non-nil, else `time.Time{}`;
   - return the error from `processJob`/`handleSucceededJob` so the #319 job-end worker retries with its backoff; in `processJob`'s failed path run `handleTerminal` (and `releaseLogCapture`) before returning the release error so a release failure does not suppress the failure publish (when both fail, return the release error); return an error only when `ReleaseFromJob` itself returns one (a pending 503/conflict outcome returns nil and is kept and retried by the manager's 10 s `Tick`, not by the job-end worker);
   - when `lock-id` is empty, call the existing `ReleaseTaskClaim` / `ReleaseTaskClaimAfterSuccess` exactly as today.
   Keep `claimReleaseAllowed`/`tracksJob`/the superseded guard; a stale terminal Job for a superseded Job must not release the lock.

3. **`pkg/handler/claim_lifecycle.go` — lock mode branch.** Implement `ReleaseTaskLock`: when `h.lockEnabled` and `h.lockManager != nil`, call `h.lockManager.ReleaseFromJob(ctx, string(taskID), lockID, lockValidUntil, takeStatus, takePhase, succeeded, completedAt)` and return its error (wrap with `errors.Wrapf(ctx, err, ...)`). When the lock is off, `ReleaseTaskLock` is a no-op returning nil (the job watcher only calls it for a Job carrying `lock-id`, which a lock-off Job never has). In lock mode, `ReleaseTaskClaim` and `ReleaseTaskClaimAfterSuccess` do not touch the claim lease manager and write no claim ref / success record (`ReleaseTaskClaim` returns nothing as today; `ReleaseTaskClaimAfterSuccess` returns nil); when the lock is off they are exactly as today. Keep the per-task `lockClaimRelease` guard. Do not skip the release on `spawnPendingFor`: a release by the Job's own `lock_id` cannot touch a replacement Job's lock, and skipping it while a spawn is in flight would strand the old lock until `lock_valid_until` (the replacement's take would keep conflicting with it). The shipped implementation omits that guard.

4. **`pkg/lock/manager.go` (prompt 1) — verify `ReleaseFromJob` covers** (add only what is missing, with tests in `pkg/lock/manager_test.go`): the release uses the annotation's `lock_id` and `lock_valid_until`; `succeeded=true` holds until the fetched `status`/`phase` differs from the Job's `lock-take-status`/`lock-take-phase` annotations (10 s poll), with `completedAt + 900 s` and `lock_valid_until` as upper limits (a zero `completedAt` releases immediately); `succeeded=false` releases immediately by `lock_id` with an empty held map; `409 LOCK_ID_MISMATCH`/`400`/`404` drops and logs `event=lock_release_mismatch`; `409 LOCK_CONFLICT`/`503`/timeout keeps pending and retries on the 10 s tick until success or `lock_valid_until` (returns nil so the job-end worker does not retry it too); an empty `lock_id` is never sent; a released `lock_id` is remembered until its `lock_valid_until` passes so a re-delivered terminal Job sends no second DELETE and does not re-enter the hold.

5. **Tests — three layers, each with a clear owner:**
   - **(a) `pkg/job_watcher_lock_test.go`** (or extend `pkg/job_watcher_end_queue_test.go` / `job_watcher_test.go`; `package pkg` or `pkg_test` as the existing files): use a recording `ClaimReleaser` and assert `ReleaseTaskLock` is called with the annotation's `lockID`, `lockValidUntil`, take-time status/phase, `succeeded`, `completedAt`; not called for a lock-off Job (no `lock-id`) and not called for a stale terminal Job of a superseded Job; `releaseClaim`'s error propagates from `processJob` while `handleTerminal` still runs; a succeeded Job with no `CompletionTime` calls `ReleaseTaskLock(..., succeeded=true, completedAt=zero)`; a `lock-id`-less Job calls the claim release path unchanged.
   - **(b) `pkg/handler/claim_lifecycle_lock_test.go`**: wire the real handler + real `lock.Manager` + an `httptest.Server` implementing the lock check/release + an injected clock; assert `ReleaseTaskLock` delegates to `ReleaseFromJob` and the `DELETE` is sent with the annotation's `lock_id`; `409 LOCK_ID_MISMATCH` drops; `503` keeps pending (the manager tick retries); `ReleaseTaskLock` is a no-op returning nil when `lockEnabled` is false or `lockManager` is nil; in lock mode no claim-ref write / success record is made (assert zero calls on a recording claim-ref client and on a fake `SuccessStore`; the lock `httptest.Server` only sees lock calls); a release for an older lock is not skipped while a spawn is in flight.
   - **(c) the manager-level poll/hold/upper-limit cases** (a changed status/phase → release on that poll; 503 on two polls then landed; result never lands → 900 s / expiry) stay in `pkg/lock/manager_test.go` (prompt 1) and are not repeated here.
   - **Boundary test:** build the terminal Job through `spawner.SpawnJob` with `spawner.LockInfo` so the test proves writer and reader agree on the four annotation keys; do not hand-write the annotation map with literals. `pkg/spawner` imports `pkg`, so a `package pkg` test cannot import `pkg/spawner` — put this test in its own `package pkg_test` file (e.g. `pkg/job_watcher_lock_annotations_test.go`; it defines its own recording `ClaimReleaser` because `recordingClaimReleaser` is unexported in `package pkg`), keeping 5(a)'s `processJob` assertions in a `package pkg` file. Alternatively, export the four annotation keys as constants from `pkg`, switch `pkg/spawner`'s `applyLockAnnotations` (prompt 2) to use them, and keep the test in `package pkg`.
   - **Every new spec's `Describe`/`It` text must contain `Lock` (capital L)** so `-ginkgo.focus='Lock'` runs it.

6. Before finishing, re-run `<verification>` and walk requirements 1-5 against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `ROOTDIR=/workspace make precommit` must exit 0.
- With `LOCK_ENABLED=false` every existing behaviour and test is unchanged: a Job without `lock-id` uses the claim release path exactly as today.
- In lock mode no claim ref is written and no success record (claim ref) is written; the task file is the record.
- The release reads `lock_id` and `lock_valid_until` from the Job's annotations, not from the in-memory held map.
- The release rides the #319 job-end worker pool (`processJob` returns the error; `jobEndQueue` retries with backoff up to `jobEndRetryWindow`); a pending 503/conflict returns nil and is retried by the manager's 10 s `Tick`. Do not add a second worker pool.
- Errors wrapped with `github.com/bborbe/errors`; `glog` `event=` style; timestamps from the injected `libtime.CurrentDateTimeGetter`; metrics pre-initialised; Ginkgo/Gomega v2; Counterfeiter fakes; never hand-edit `mocks/`.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — exits 0.
- `go test ./pkg/ -v -args -ginkgo.focus='Lock' > /tmp/lockwatcher.out 2>&1; grep -q 'SUCCESS!' /tmp/lockwatcher.out && grep -q 'Ran [1-9]' /tmp/lockwatcher.out`
- `go test ./pkg/handler/ -v -args -ginkgo.focus='Lock' > /tmp/locklifecycle.out 2>&1; grep -q 'SUCCESS!' /tmp/locklifecycle.out && grep -q 'Ran [1-9]' /tmp/locklifecycle.out`
- `go test ./pkg/claim/ -v -args -ginkgo.focus='Claim' > /tmp/lockclaim.out 2>&1; grep -q 'SUCCESS!' /tmp/lockclaim.out && grep -q 'Ran [1-9]' /tmp/lockclaim.out` — the existing claim-ref suites pass unchanged.
- `grep -rn 'agent.benjamin-borbe.de/lock-id' pkg/` — the job watcher (or a shared constant it uses) names the lock annotation.
- `grep -n 'ReleaseTaskLock' pkg/claim_releaser.go` — the seam exists.
- `grep -n 'ReleaseTaskLock' pkg/handler/claim_lifecycle.go` — the lock-mode implementation exists.
- `grep -rn 'func (r \*recordingClaimReleaser) ReleaseTaskLock' pkg/` — the hand-rolled fake implements the new interface method (`make precommit` compile is the real guard).
- `grep -n 'ReleaseFromJob' pkg/handler/claim_lifecycle.go` — the lock release delegates to the manager.
</verification>

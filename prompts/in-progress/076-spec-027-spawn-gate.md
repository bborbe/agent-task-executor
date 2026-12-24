---
status: approved
spec: [027-task-file-lock]
created: "2026-12-24T00:20:00Z"
queued: "2026-12-24T08:47:53Z"
---

# Take the lock before a Job and start only when it is on the remote

<summary>
- A new switch turns the task-file lock on; while it is off the executor behaves exactly as today.
- With the lock on, the executor takes the task's lock through vault-api in the start worker, right before the Job is created, and starts the Job only when the lock commit is on the remote.
- A refused, unresolved, finished or moved task releases the lock and starts nothing, leaving the task for the next pass.
- The Job's deadline is capped so it ends before the lock does, and less than a minute of room refuses the start.
- The Job carries the lock's id, end time and take-time state as annotations, and the check URL, lock id and secret reference as environment variables.
- On shutdown no new take starts, an in-flight take finishes, and its lock is released instead of creating a Job.
- The claim path is untouched while the lock is off.

</summary>

<objective>
With `LOCK_ENABLED=true`, a Job starts only after the executor's task-file lock is committed on the remote, its deadline fits inside the lock, and its environment and annotations carry the lock; with the default `LOCK_ENABLED=false` the claim path behaves exactly as today.
</objective>

<context>
This prompt is run only after `bborbe/agent-task-executor#319` (job-end worker pool: `pkg/job_end_queue.go` `jobEndQueue`; `pkg/job_watcher.go` `EnqueueJobEnd`, `processJob`, `runJobEndWorker`, `DefaultJobEndWorkers`) and `#320` (`spawnPhase` in `pkg/handler/run_failure.go`) are merged, and after prompt 1 of this spec (`pkg/lock`). Those files are not in this tree until then — read them at implementation time and rely on names, not on present line numbers. Do not edit the job watcher or the job-end queue in this prompt.

Read these files in full before changing anything:

- `pkg/handler/task_event_handler.go` — `taskEventHandler` struct, `spawnIfNeededClaimed` (the gates, `lockAssigneeSpawn`, `isJobActive`, `markSpawnPending`, `clearSpawnPending`, `lockClaimRelease`, `acquireSpawnClaim`, `spawnClaimedJob`, `storeSpawnedJob`), `spawnClaimedJob` (`SpawnJob`, `markClaimSpawned`, `finishSpawn`), `lockAssigneeSpawn`, `lockClaimRelease`.
- `pkg/handler/concurrency_admission.go` — `deferIfNotAdmitted`; `pkg/handler/task_event_handler_spawn_refusals.go` — `finalSpawnRefusals`; `pkg/handler/finish_spawn.go` — `finishSpawn`.
- `pkg/handler/claim_wiring.go` — `acquireSpawnClaim`, `spawnClaimKey`, `claimOwnerRepo`, `claimFailureDecision`, `leaseManager`, `createLeaseManager`, `markClaimSpawned`.
- `pkg/handler/start_queue.go` — `RunStartWorker`, `driveCtx`, `candidateTimeout`, `defaultCandidateTimeout`, `runQueuedStart`, `freshStartTask`; `pkg/handler/task_event_handler_deferred.go` — `RunDeferredRespawnLoop`; `pkg/handler/view_not_ready_pending.go` — the view-not-ready drain; `pkg/handler/task_event_handler.go` `ConsumeMessage` / `driveCandidate` (they enqueue when `startWorkers > 0`).
- `pkg/handler/task_event_handler_options.go` — `HandlerOption`, `WithClaimClientFactory`, `WithClaimJobControl`, `WithSuccessStore`.
- `pkg/handler/claim_lifecycle.go` — `ReleaseTaskClaim`, `ReleaseTaskClaimAfterSuccess` (the release branch is the next prompt; read for the lock-mode no-op shape).
- `pkg/handler/run_failure.go` — `spawnPhase(task)`: the phase the task's current Job was spawned for (from `trigger_scope`, falling back to the current phase). Use it as "the spawn phase" in the post-take check.
- `pkg/spawner/job_spawner.go` — `JobSpawner` interface, `SpawnJob`, `jobNameFromTask`, `applyActiveDeadlineSeconds`, `applyTaskIDLabel`, `applyTaskPhaseAnnotation`, `buildJobEnvBuilder`, `applySecretEnvFrom`, `createJob`.
- `pkg/agent_configuration.go` — `EffectiveRunDeadlineSeconds`, `RunWindow`; `pkg/run_window.go` — `SecondsUntilRunWindowClose(now, window)`; `pkg/task_run_window.go` — `EffectiveRunWindow(task, config.RunWindow)` (used by `spawnClaimedJob`/`applyActiveDeadlineSeconds`).
- `main.go` — `application` struct (`Cluster`, `VaultAPIURL`, `VaultAPIGatewaySecret`), `parseClaimModeFromEnv`, `validateClaimTransport`, `Run` wiring (`CreateConsumer`, `CreateJobWatcher`, `CreateClaimLifecycleRunFuncs`, `runFuncs`, `claimLeaseRunFuncs`, `ClaimLeaseManager`); `pkg/vault_api_gateway_secret.go` — `ReadVaultAPIGatewaySecret`.
- `pkg/factory/factory.go` — `CreateConsumer`, `CreateClaimClientFactory` (uses `"agent-task-executor"` as the gateway initiator), `CreateClaimRefClientFactory`, `CreateClaimLifecycleRunFuncs`.
- `pkg/lock/` from prompt 1 — `Client`, `Manager`, `Lock`, `State`, `HeldLock` (`TakeStatus`, `TakePhase`), `DeriveKeys`, `ErrLockHeld`, `ErrLockConflict`, `ErrLockIDMismatch`, `ErrLockNotFound`, `ErrLockBadRequest`, `ErrLockUnavailable`, `HeldError`, `MinRunSeconds`, `ReleaseByID`, `AddUnresolved(taskID, lockID string, takeStarted, validUntil time.Time)`.
- `pkg/metrics/metrics.go` — `executor_lock_total` and `LockTotal` from prompt 1; `ClaimTotal`, `CountSpawnClaim`.
- `pkg/claim/vault_api_client.go` — the gateway header pair (`X-Gateway-Secret` / `X-Gateway-Initator`, the misspelling is load-bearing).

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2 / Gomega conventions
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md` — `event=` key=value log style and V-levels
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-mocking-guide.md` — counterfeiter directive and fake usage
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-concurrency-patterns.md` — mutex-guarded state, one goroutine per unit of work
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `errors.Wrapf(ctx, err, ...)` style
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-licensing-guide.md` — the BSD header every new file carries

Verified facts (do not re-derive):
- vault-api lock calls (from spec 027 and the vault-api task): `POST /api/v1/tasks/{id}/lock` body `{"lock_cluster","lock_job","lock_id","lock_valid_until","lock_keys"}` → `200 {"task_id","path","lock_id","lock_valid_until","status","phase","head_sha"}`, `409` `LOCK_HELD`/`LOCK_CONFLICT` (body `{"error":{"code":"...","message":"..."},"lock_id","lock_valid_until","lock_keys"}`), `422`, `404`, `400`, `503`; `GET /api/v1/tasks/{id}/lock` → `200 {"task_id","path","lock_id","lock_valid_until","lock_job","status","phase","head_sha"}`, `503`; `DELETE /api/v1/tasks/{id}/lock?lock_id=<id>` → `200`, `409` `LOCK_ID_MISMATCH`/`LOCK_CONFLICT`, `400`, `404`, `503`. Client timeouts: take/release 70 s, check 15 s.
- Constants: `S = 120 s`, `lock.MinRunSeconds = 60`, `lockStartBudget = 240 s`, `lockMinTakeRemaining = 210 s`, `lockResolutionCalls = 2`; the client call timeouts reuse `lock.TakeTimeout` (70 s) and `lock.CheckTimeout` (15 s) from prompt 1.
- `pkg.ReadVaultAPIGatewaySecret(ctx, kubeClient, namespace, secretName)` returns the secret value from the K8s Secret named by `VaultAPIGatewaySecret` (data key `gateway-secret`). The Job's `LOCK_CHECK_SECRET` must be a `valueFrom.secretKeyRef` to that Secret name and key, never a literal value.
- The Job name is `jobNameFromTask(assignee, taskID, now)` = `{assignee}-{taskID8}-{YYYYMMDDHHMMSS}` (lowercased); it embeds the second, so the handler must compute it once before the take and the created Job must carry exactly that name.
- `spawnPhase(task)` reads `trigger_scope` (`phase:ref`) and falls back to the task's current phase.
- `config.EffectiveRunDeadlineSeconds()` is the run budget when set and stricter than the zombie timeout, else the zombie timeout; `applyActiveDeadlineSeconds` caps it by `SecondsUntilRunWindowClose(now, EffectiveRunWindow(task, config.RunWindow))` when a window is configured.
- `task.Frontmatter` is `lib.TaskFrontmatter`; `task.Frontmatter.TaskType()`, `task.Frontmatter.Phase()`, `task.Frontmatter.Assignee()`.
- Spawn entry points into `spawnIfNeededClaimed`: `RunStartWorker` → `runQueuedStart` (has `driveCtx`), `ConsumeMessage` and `driveCandidate` (enqueue when `startWorkers > 0`, else direct), `RunDeferredRespawnLoop` (direct, no deadline), the view-not-ready drain (direct, reconcile pass context, `RECONCILE_PASS_TIMEOUT` default 45 s).
</context>

<requirements>
1. **Config and validation in `main.go`.** Add `LockEnabled bool` (`arg:"lock-enabled" env:"LOCK_ENABLED" usage:"Take the task-file lock through vault-api before a Job; off uses the claim-ref path" default:"false"`). Add `validateLockTransport(ctx)`: when `LockEnabled` is true, require `CLUSTER` and `VAULT_API_URL` non-empty and validate the URL scheme/host as `validateClaimTransport` does. The gateway secret name (`VaultAPIGatewaySecret`) is used when set; it may be empty (gateway auth disabled). When `LockEnabled` is false, construct no lock client and change nothing.

2. **Lock wiring in `main.go` and `pkg/factory/factory.go`.** When `LockEnabled` is true: read the vault-api gateway secret with `pkg.ReadVaultAPIGatewaySecret`; build `lock.NewClient(a.VaultAPIURL, secret, "agent-task-executor")` and `lock.NewManager(client, currentDateTimeGetter, libtime.NewWaiterDuration())`; pass the manager, the lock check URL (`<VAULT_API_URL>/api/v1/tasks/<task_identifier>/lock` built per task from `VaultAPIURL`), the gateway secret NAME (`a.VaultAPIGatewaySecret`) and `LockEnabled` into the handler via new `HandlerOption`s (`WithLockManager`, `WithLockConfig`) added to `pkg/handler/task_event_handler_options.go`; add `manager.Run` as a run func (alongside `RunStartWorkers`). Add a `CreateLockManager` helper in `pkg/factory/factory.go` if the wiring fits there.

3. **Start context budget and entry points.** In `pkg/handler/start_queue.go` `RunStartWorker`, when `h.lockEnabled` is true the per-item `driveCtx` timeout is at least `lockStartBudget` (240 s), regardless of `candidateTimeout`/`defaultCandidateTimeout`. **Every spawn entry point must go through the start worker when `h.lockEnabled` is true**: route `RunDeferredRespawnLoop` (`pkg/handler/task_event_handler_deferred.go`) and the view-not-ready drain (`pkg/handler/view_not_ready_pending.go`) through `h.startQueue.enqueue(...)` when `h.lockEnabled` (as `ConsumeMessage` and `driveCandidate` already do when `startWorkers > 0`); in lock mode these two loops do not wait for the spawn outcome — they do not clear the deferred stamp or increment the drain counter (`spawned`) synchronously (the start worker owns the spawn and the next pass reconciles); leave no direct `spawnIfNeededClaimed` caller in lock mode, including the `startWorkers == 0` direct branches in `ConsumeMessage` and `driveCandidate` (route them through the start queue when `h.lockEnabled` too, since a direct call has no `driveCtx` deadline and would always refuse at the 210 s pre-take check). Before the take, check the context deadline as `deadline, ok := ctx.Deadline()`: when `!ok` or `time.Until(deadline) < lockMinTakeRemaining` (210 s), refuse without a take (`event=lock_take_failed`, `executor_lock_total{result="failed"}`). Add tests for the deferred-respawn and view-not-ready paths in lock mode showing the spawn reaches the take on the raised budget.

4. **Spawn gate in `pkg/handler/task_event_handler.go`.** When `h.lockEnabled` is true, the lock path replaces `acquireSpawnClaim`: no claim ref is written, no claim lease manager is constructed or run, and the claim scheme guard is not used. The gates that can refuse without a lock (`isJobActive`, `suppressOrPark`, `redriveStreakCapped`, `deferIfNotAdmitted`, `triggerBudgetRefusesSpawn`, `finalSpawnRefusals`) run before the take as today. **The take runs outside the per-assignee spawn lock**: this prompt requires worker 578ffbd3's per-assignee-lock narrowing merged (the branch that moves the take/admission split out of the whole `spawnIfNeededClaimed` lock); if it is not present in the tree, stop and report rather than restructuring the spawn path yourself. After a `200` take and the post-take check, take the per-assignee lock, re-check `isJobActive` and the admission/cap, and create the Job under it; a cap refusal under the lock releases the lock by `lock_id` and returns the task to the pool. Keep `markSpawnPending`/`clearSpawnPending` and `lockClaimRelease` (per-task) around the lock acquisition, as today.

5. **Take and the post-take check.** Compute: `lock_id` = `uuid.NewString()`; `lock_keys` via `lock.DeriveKeys(ctx, string(task.Frontmatter.TaskType()), string(task.TaskIdentifier), owner, repo, string(task.Content))` with `claimOwnerRepo(task)` for owner/repo — an error refuses without a take (`event=lock_take_failed`, count `failed`), and `fallback == true` proceeds with the task key only and logs `event=lock_key_fallback` (mirroring `claim_wiring.go`); `lock_job` = the pre-take Job name (add `JobName(task lib.Task, now time.Time) string` to the `JobSpawner` interface or export a helper — the handler computes it once with `h.currentDateTime.Now().Time()` and passes it in `LockInfo.JobName`, so a slow take cannot make `lock_job` differ from the created Job name); `lock_cluster` = `CLUSTER`; `lock_valid_until` = `now + config.EffectiveRunDeadlineSeconds() + 120 s` (RFC3339 UTC). Call `manager.Take` under a `context.WithoutCancel(ctx)` child bounded by 70 s (the manager logs `event=lock_taken` and counts `taken` on 200). Handle:
   - `200`: the manager returns `*HeldLock` with `TakeStatus`/`TakePhase` from the take response. Post-take check — `TakeStatus` `completed` or `aborted` → release by `lock_id` via `manager.ReleaseByID(ctx, taskID, lockID)` (never `manager.Release`, which no-ops when nothing is held), no Job, `event=lock_stale_task`, count `stale_task`; `TakePhase` != `spawnPhase(task)` → release by `lock_id` via `ReleaseByID`, no Job, `event=lock_phase_moved`, count `phase_moved`; otherwise creation-time deadline: `remaining = lock_valid_until - 120 s - now` (the `now` here is the creation-time instant, while `lock_valid_until` used the pre-take instant); `deadline = min(config.EffectiveRunDeadlineSeconds(), remaining, SecondsUntilRunWindowClose(now, pkg.EffectiveRunWindow(task, config.RunWindow)) when configured)`; if `deadline < lock.MinRunSeconds` → release by `lock_id` via `ReleaseByID`, no Job, `event=lock_expired_before_start`, count `expired_before_start`; else create the Job under the name sent as `lock_job` with `Spec.ActiveDeadlineSeconds = deadline`.
   - `409` (`HeldError`/`ErrLockConflict`), `ErrLockBadRequest`, `ErrLockNotFound` → refused, no Job; on a 409 call `manager.Check` (bounded) to learn the holder's `lock_job` and log `event=lock_refused task=%s lock_job=%s lock_id=%s` (falling back to the `HeldError` `lock_id`/`lock_keys` when the check fails), else `event=lock_take_failed`; count `refused` / `failed`.
   - `ErrLockUnavailable` (503, timeout, transport): resolve — re-check (`manager.Check`) and/or retry the take with the same `lock_id`, at most 2 resolution calls; own `lock_id` → run the same post-take check and deadline cap; another holder's `lock_id` → refused; no lock (clean check) or unresolved → `manager.AddUnresolved(string(task.TaskIdentifier), lockID, takeStarted, lockValidUntil)` and refuse (`event=lock_take_failed`, count `failed`).
   - A refused or failed take creates no Job, writes nothing to the task, writes no success record and suppresses the spawn so the task stays eligible on the next pass.

6. **Shutdown and crash.** The take and its resolution run on `context.WithoutCancel(ctx)` children bounded by their own timeouts (70 s per call), so SIGTERM does not cancel them. Before the take, if `ctx.Err() != nil` refuse without a take. After the take resolves (200 or resolved), if `ctx.Err() != nil` (shutting down) release the lock by `lock_id` with `context.WithoutCancel(ctx)` plus a 10 s timeout (`manager.ReleaseByID`) and create no Job. Do not add a startup recovery: the Job annotations (next requirement) carry the lock for the release path.

7. **Job environment and annotations in `pkg/spawner/job_spawner.go`.** Add `LockInfo{JobName, ID string, ValidUntil time.Time, TakeStatus, TakePhase, CheckURL, SecretName string, DeadlineSeconds int64}` and change `SpawnJob` to `SpawnJob(ctx, task, config, sessionID, lock *LockInfo) (string, error)` (no separate `jobName` parameter). When `lock == nil` keep today's behaviour exactly (name from `jobNameFromTask`, `applyActiveDeadlineSeconds`, no lock env/annotations). When `lock != nil`:
   - create the Job under `lock.JobName` (the returned name equals it);
   - set `deadline := int64(lock.DeadlineSeconds); job.Spec.ActiveDeadlineSeconds = &deadline`;
   - add container env `LOCK_CHECK_URL` = `lock.CheckURL`, `LOCK_ID` = `lock.ID`, and — only when `lock.SecretName != ""` — `LOCK_CHECK_SECRET` with `ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: lock.SecretName}, Key: "gateway-secret"}}` (never a literal value);
   - add annotations `agent.benjamin-borbe.de/lock-id` = `lock.ID`, `agent.benjamin-borbe.de/lock-valid-until` = `lock.ValidUntil.UTC().Format(time.RFC3339)`, `agent.benjamin-borbe.de/lock-take-status` = `lock.TakeStatus`, `agent.benjamin-borbe.de/lock-take-phase` = `lock.TakePhase`.
   Add small helpers `applyLockAnnotations(lock *LockInfo, job *batchv1.Job)` and `applyLockCheckEnv(lock *LockInfo, job *batchv1.Job)` beside `applyTaskPhaseAnnotation`.

8. **Lock mode and the claim path.** With `h.lockEnabled` true: skip `markClaimSpawned` after `SpawnJob`; `releaseTaskClaimLocked`/`ReleaseTaskClaim`/`ReleaseTaskClaimAfterSuccess` are no-ops for the claim path (the next prompt wires the release on job end); the claim lease manager is never constructed or run — `claimLeaseRunFuncs` returns no run funcs and `ClaimLeaseManager` is not constructed when `LockEnabled` is true. **When `SpawnJob` fails after a `200` take (including `spawnClaimedJob`'s error branch), hand the held lock to the release retry loop**: call `h.lockManager.ReleaseByID(ctx, string(task.TaskIdentifier), lockID)` (never `manager.Release`, which no-ops when nothing is held), so a failed release stays pending on the 10 s tick until success or `lock_valid_until`, log `event=lock_release_pending`, count `release_pending`, and still return the wrapped spawn error. Add a test: `SpawnJob` returns an error after a `200` take → no Job stored, the lock is released (or pending on a `503`) and the task returns to the pool. With `h.lockEnabled` false: every path is byte-for-byte today's (existing claim tests pass).

9. **Tests** — create `pkg/handler/lock_spawn_internal_test.go` (or `lock_spawn_test.go`), `pkg/spawner/job_spawner_lock_test.go`, and extend `main_internal_test.go` for the flag/validation. Use an `httptest.Server` recording the vault-api lock calls, a recording `JobSpawner` (the existing `stubJobSpawner` pattern; a `package handler` test cannot import `mocks` — it imports `pkg/handler`), and the existing handler test harness (`pkg/handler/task_event_handler_test.go`, `claim_gate_internal_test.go`, `claim_spawn_order_internal_test.go`). **Every new spec's `Describe`/`It` text must contain `Lock` (capital L)** so `-ginkgo.focus='Lock'` runs it (the existing Describe texts do not contain it). Cover:
   - 200 take with matching `status`/`phase` → one Job created; the take request precedes the Job creation; the created Job's `metadata.name` equals `lock_job`; `Spec.ActiveDeadlineSeconds` equals `min(EffectiveRunDeadlineSeconds, lock_valid_until - 120 s - jobCreationInstant, run-window remaining)`; env `LOCK_CHECK_URL` equals `<VAULT_API_URL>/api/v1/tasks/<task_identifier>/lock`, `LOCK_ID` equals the take's lock id, `LOCK_CHECK_SECRET` is a `secretKeyRef` naming the secret and key `gateway-secret` (never a literal); the four annotations carry the take's values.
   - take response `status: completed`/`aborted` → no Job, one release with the `lock_id`, `event=lock_stale_task`; `phase` != `spawnPhase(task)` → no Job, one release, `event=lock_phase_moved`.
   - slow take (injected clock advanced 150 s during the take) → `ActiveDeadlineSeconds` is the smaller remaining value and the Job is created; clock advanced so the final value is below 60 s → no Job, one release, `event=lock_expired_before_start`.
   - `409 LOCK_HELD` (with a `HeldError` carrying `lock_id`/`lock_keys`), `409 LOCK_CONFLICT`, `422`, `400`, `404` → no Job, no task write, no success record, spawn suppressed; `event=lock_refused` / `event=lock_take_failed`.
   - `503`/timeout on take: re-check finds own `lock_id` with matching status/phase → one Job; own `lock_id` with `status: completed` → no Job, one release, `event=lock_stale_task`; own `lock_id` with a different phase → no Job, one release, `event=lock_phase_moved`; another holder's `lock_id` → no Job; re-checks `503` or a clean check (no lock) → no Job and the lock id is handed to `AddUnresolved` (a later tick sees the lock and releases it, `event=lock_unresolved_released`).
   - shutdown: start context cancelled before the take → no take request; cancelled after a 200 take → no Job, one release with the `lock_id` sent on a fresh context.
   - `SpawnJob` error after a `200` take → no Job stored, the lock is released (or pending on a `503`), the task returns to the pool.
   - `LOCK_ENABLED=false` (default) → no lock call, no lock env/annotations, claim path unchanged.
   - lock mode → the claim lease-manager factory is a fake asserted not called; `executor_claim_total{result="renew_failed"}` does not increase.
   - deferred-respawn and view-not-ready paths in lock mode reach the take on the raised budget (not refused by the pre-take deadline check).
   - `pkg/spawner/job_spawner_lock_test.go`: `SpawnJob` with `LockInfo` creates the Job with the given name, deadline, env (secretKeyRef) and annotations; with `lock == nil` the Job is byte-for-byte today's (name computed, `applyActiveDeadlineSeconds`, no lock env/annotations).

10. Before finishing, re-run `<verification>` and walk requirements 1-9 against the diff. Keep statement coverage of changed functions at ≥80% for new code (per `/home/node/.claude/plugins/marketplaces/coding/docs/definition-of-done.md`).
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `ROOTDIR=/workspace make precommit` must exit 0.
- With `LOCK_ENABLED=false` (the default) every existing behaviour and test is unchanged: no lock client, no lock call, no lock env/annotations, the claim path as today.
- In lock mode no claim ref is written, no claim lease manager is constructed, no claim scheme guard runs, and `renew_failed` is not emitted.
- The gateway secret is sent only as the `X-Gateway-Secret` header to vault-api and only as a `secretKeyRef` in the Job env — never a literal, never logged, never in an error string.
- Constants: `S = 120 s`, `lock.MinRunSeconds = 60`, `lockStartBudget = 240 s`, `lockMinTakeRemaining = 210 s`, `lockResolutionCalls = 2`; reuse `lock.TakeTimeout` (70 s) and `lock.CheckTimeout` (15 s); not configuration.
- The take and its resolution run on `context.WithoutCancel(ctx)` children bounded by their own timeouts; the per-assignee spawn lock is not held during the take.
- Errors wrapped with `github.com/bborbe/errors`; `glog` `event=` style; timestamps from the injected `libtime.CurrentDateTimeGetter`; metrics pre-initialised; Ginkgo/Gomega v2; Counterfeiter fakes; never hand-edit `mocks/`.
- The `JobSpawner` interface change must update `mocks/job_spawner.go` via `ROOTDIR=/workspace make generate` and every caller/test of `SpawnJob` in the repo.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — exits 0.
- `go test ./pkg/handler/ -v -args -ginkgo.focus='Lock' > /tmp/lockhandler.out 2>&1; grep -q 'SUCCESS!' /tmp/lockhandler.out && grep -q 'Ran [1-9]' /tmp/lockhandler.out`
- `go test ./pkg/spawner/ -v -args -ginkgo.focus='Lock' > /tmp/lockspawner.out 2>&1; grep -q 'SUCCESS!' /tmp/lockspawner.out && grep -q 'Ran [1-9]' /tmp/lockspawner.out`
- `go test ./pkg/claim/ -v -args -ginkgo.focus='Claim' > /tmp/lockclaim.out 2>&1; grep -q 'SUCCESS!' /tmp/lockclaim.out && grep -q 'Ran [1-9]' /tmp/lockclaim.out` — the existing claim-ref suites pass unchanged.
- `grep -n 'LOCK_ENABLED' main.go` — the flag is declared.
- `grep -c 'agent.benjamin-borbe.de/lock-id' pkg/spawner/job_spawner.go` — prints ≥ 1.
- `grep -c 'LOCK_CHECK_SECRET' pkg/spawner/job_spawner.go` — prints ≥ 1.
- `grep -n 'lockMinTakeRemaining' pkg/handler/*.go` — the pre-take context check exists.
- `grep -n 'lockStartBudget' pkg/handler/start_queue.go` — the start budget is raised.
- `grep -rn 'h.lockEnabled' pkg/handler/` — the lock branch exists beside the claim path; the claim call stays reachable for the lock-off path.
- `grep -rn 'AddUnresolved' pkg/handler/` — the cleanup handoff is wired (in whichever file holds the lock branch).
- `grep -n 'func (fake \*FakeJobSpawner) SpawnJobCallCount' mocks/job_spawner.go` — the regenerated fake exposes the updated signature.
</verification>

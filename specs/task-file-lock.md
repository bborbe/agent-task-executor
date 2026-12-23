---
status: draft
created: "2026-12-23"
---

## Summary

- The executor takes the task's lock inside the task file through vault-api before it creates a Job; the lock counts only once its commit is on the remote.
- A Job starts only after that lock is on the remote; a refused or unresolved lock starts nothing and leaves the task in the pool.
- The lock lasts for the Job's maximum run time plus a two-minute skew margin and is never renewed; the Job's own deadline is shorter than the lock, so Kubernetes stops an overrunning Job before the lock ends.
- The lock is released by its own id when the Job ends: immediately on failure, and after a bounded success hold on success; a wrong or missing id is refused and the release stops.
- The lock path is off by default: while it is off the claim-ref path and its tests are unchanged. When it is on, the spawned Job receives the environment its worker needs to check its own lock before an outside effect.

## Problem

Today a lock is a separate Git ref (`refs/claims/...`) with a 5-minute lease the executor renews every 60 s and fences when a renewal fails. A slow push or a lost renewal reply kills a healthy running review. The approved design ([[Lock Inside the Task File and Archive for Finished Tasks]], points 1–4) moves the lock into the task file's frontmatter: the remote `main` is the referee, only one lock commit can win, the lock lasts for the Job's maximum run time instead of a renewed 5-minute lease, and the holder releases it by its `lock_id` when the Job ends. The executor is the component that takes the lock before starting a Job, sets the Job's deadline shorter than the lock, and releases the lock when the Job ends.

## Goal

With `LOCK_ENABLED=true`, an executor about to start a task takes the task's lock through vault-api, starts the Job only when the lock commit is on the remote, writes `lock_valid_until` equal to take time + the Job's maximum run time + `S`, creates the Job with an `activeDeadlineSeconds` shorter than the lock, never renews or kills a Job over a renewal, injects the lock-check environment into the Job, and releases the lock by its `lock_id` when the Job ends (immediately on failure, after the bounded success hold on success). With `LOCK_ENABLED=false` (the default), nothing about the claim-ref path changes.

## Non-goals

- The git-rest lock commit path, the read endpoint that really fetches, and the release endpoint ([[git-rest Writes a Lock as One Commit That Is Dropped When the Push Is Rejected]], spec 028).
- The vault-api lock endpoints and the live-lock list ([[vault-api Takes, Checks and Releases the Lock in the Task File]]).
- The worker's own pre-effect check call and the worker prompt line that names it as the last step before the review post: both live in `bborbe/github-pr-review-agent` (out of this repository). This spec supplies the Job environment that check needs.
- Removing the claim-ref writer and deleting `refs/claims` ([[Roll Out dev, Then prod and sun, and Remove the Claim Refs]]); the `LOCK_ENABLED` flag is the migration gate and is retired by that rollout.
- Archiving finished pages.
- The controller's lock use (a separate spec in `bborbe/agent-task-controller`).

## Sequencing

- Spec approval may proceed now. Code that touches the start of jobs (the shared files listed under Files Touched) begins only after `bborbe/agent-task-executor#314` is merged; the dark-factory pipeline does not enforce this, so prompts touching those files wait for that merge.
- `bborbe/agent-task-executor#316` (claim renewals) also changes the claim package and `claim_wiring.go`; this spec leaves those files untouched, and the untouched claim still holds after #316 lands.

## Assumptions

- vault-api exposes the lock calls agreed with the vault-api task, behind its `--lock-enabled` flag (default false): `POST /api/v1/tasks/{id}/lock` (take), `GET /api/v1/tasks/{id}/lock` (check, forwarded to the git-rest endpoint that really fetches), `DELETE /api/v1/tasks/{id}/lock?lock_id=<id>` (release). Request and response bodies are the git-rest spec 028 shapes: take sends `{"lock_cluster","lock_job","lock_id","lock_valid_until","lock_keys"}` and answers `200 {"task_id","path","lock_id","lock_valid_until","head_sha"}`, `409` (`LOCK_HELD` / `LOCK_CONFLICT`), `422` (`MISSING_FRONTMATTER`), `404`, `400`, `503`; check answers `200 {"task_id","path","lock_id","lock_valid_until","head_sha"}` and `503` on any upstream failure; release answers `200 {"task_id","path","head_sha"}`, `409` (`LOCK_ID_MISMATCH` / `LOCK_CONFLICT`), `400`, `404`, `503`.
- vault-api's take and release calls use its own `--lock-timeout` (default 60 s) because git-rest may run up to 5 fetch-and-push attempts per call; its check call uses 10 s. vault-api runs every outbound call on the inbound request's context, so the executor's own deadline must be above vault-api's: the executor's lock client uses 70 s for take and release and 15 s for check (so vault-api's 10 s check timeout answers 503 before the client cancels).
- A `503` or timeout on take means the outcome is unknown: git-rest's push may still land. The executor resolves it before deciding — re-check with `GET /api/v1/tasks/{id}/lock`, and/or retry the take with the same `lock_id` (the take is idempotent: `200` with `head_sha` when the task already carries this `lock_id`). Own `lock_id` on the remote → proceed as winner; another holder's `lock_id` → refused; no lock after the bounded retries → refused. An unresolved take never starts a Job.
- git-rest's take checks the requested `lock_keys` against every live lock in the live folder atomically with the single-commit push, retries at most 5 attempts with the existing jitter, and answers `409` when blocked or exhausted (git-rest spec 028, Desired Behavior 2).
- The lock keys use the three scopes of today's claim keys, without the `claims/` prefix: `task/<task_identifier>` always, plus `pr/<owner>/<repo>/<number>` for a pr-review task whose body carries a standalone pull-request URL, plus `repo/<owner>/<repo>` for the repo-keyed task types (`update-go`, `release`, `build-fix`). Component validation matches today's claim keys.
- `S` is the 2-minute skew margin, a constant in the executor as in git-rest and vault-api. `lock_valid_until` is RFC3339 UTC. The holder-side rule is `lock_valid_until > now + S` on the holder's clock; the taker-side rule is `lock_valid_until + S >= now` on the taker's clock.
- `CLUSTER` is the executor's cluster name, written as `lock_cluster`; it is required when `LOCK_ENABLED=true`.
- The lock's `lock_job` is the name of the Kubernetes Job the executor then creates (`{assignee}-{taskID8}-{YYYYMMDDHHMMSS}`); the executor computes the name before the take and the created Job carries exactly that name.
- The existing success-hold rationale (`claim.SuccessGracePeriod`, 900 s: a peer cluster must not re-run a task while its result is still travelling to the vault) applies in lock mode too. The lock's end is fixed at take time (`lock_valid_until` = take + maximum run time + `S`), so the success hold lasts until the earlier of `completedAt + 900 s` and `lock_valid_until`. In lock mode no separate success record (claim ref) is written: the task file is the record (design point 10).
- The worker prompt change lives in `bborbe/github-pr-review-agent` and is tracked separately; this repository provides `LOCK_CHECK_URL`, `LOCK_ID` and `LOCK_CHECK_SECRET` in the Job env when the lock is enabled.

## Acceptance Criteria

- [ ] **AC1 — The executor takes, checks and releases the lock only through the vault-api lock calls; it never writes a `lock_*` field itself.** Evidence: `grep -rnE 'lock_(cluster|job|id|valid_until|keys)' pkg/ main.go --include='*.go' | grep -v '_test.go'` matches only the new `pkg/lock` package (request/response structs and key derivation) and no file-write path builds or sends a `lock_*` key; a test server implementing the vault-api lock interface records the take/check/release calls and the executor's git-rest/vault-api file-write calls carry no `lock_*` field.
- [ ] **AC2 — A Job starts only after its lock is on the remote; a refused or unresolved lock starts nothing.** Evidence: with a test server returning `200` for the take, exactly one Job is created and the take request precedes the Job creation; with the test server answering `409 LOCK_HELD`, `409 LOCK_CONFLICT`, `422`, `400`, `404`, `503` (resolved as no-lock after the bounded re-check/retry), a timeout or a transport error, no Job is created, no `current_job` / `trigger_count` write is published, no success record is written, and the spawn outcome is suppressed so the task stays eligible on the next pass; a `503` whose re-check finds the executor's own `lock_id` proceeds as the winner and creates exactly one Job; a `503` whose re-check finds another holder's `lock_id` creates no Job.
- [ ] **AC3 — Two executors racing for one task, and for two tasks of one pull request, give exactly one start in 20 of 20 runs.** Evidence: a race test (`go test ./pkg/handler -run TestLockRace`) runs two executor handlers against one atomic test server (single-commit/referee semantics on the task files' lock fields and the live-lock key scan) for 20 runs with the same `task/<task_identifier>` key and 20 runs with two tasks sharing one `pr/<owner>/<repo>/<number>` key; every run prints `run=N case=<task|pr> started=1` and asserts exactly one Job was created and the loser dropped its attempt and re-checked.
- [ ] **AC4 — No renewals on the lock path: `lock_valid_until` is take time + maximum run time + `S`, the Job deadline is shorter, and no renewal call or lease-loss kill exists.** Evidence: with `LOCK_ENABLED=true`, the take body's `lock_valid_until` equals the take instant + the config's effective run deadline + 120 s (tolerance 1 s, RFC3339 UTC); the created Job's `Spec.ActiveDeadlineSeconds` is ≤ the effective run deadline and strictly less than `lock_valid_until` minus the take instant; a Job running past its `activeDeadlineSeconds` is left to Kubernetes (the executor issues no Job delete; the test server records no `Renew` call; the claim lease-manager factory is a fake asserted not called); `executor_claim_total{result="renew_failed"}` does not increase while the lock is enabled.
- [ ] **AC5 — The spawned Job carries the lock-check environment when the lock is enabled.** Evidence: with `LOCK_ENABLED=true`, the created Job's container env carries `LOCK_CHECK_URL` = `<VAULT_API_URL>/api/v1/tasks/<task_identifier>/lock`, `LOCK_ID` = the `lock_id` sent in the take, and `LOCK_CHECK_SECRET` from the vault-api gateway Secret (`valueFrom.secretKeyRef`, key `gateway-secret`, never a literal value); with `LOCK_ENABLED=false` none of the three variables is present (negative evidence: `grep` of the created Job's env returns 0).
- [ ] **AC6 — The lock is released when the Job ends: after the bounded success hold on success, immediately on failure, by `lock_id`; a wrong or missing `lock_id` is refused and the release stops.** Evidence: a succeeded Job with `completedAt + 900 s < lock_valid_until` produces one `DELETE /api/v1/tasks/{id}/lock?lock_id=<own id>` at `completedAt + 900 s` (injected clock advanced 10 s per tick) and no release before that instant; a succeeded Job with `completedAt + 900 s >= lock_valid_until` sends no `DELETE` and the held lock is dropped at `lock_valid_until` (expiry); a failed Job produces one release immediately; no success-record claim ref is written in lock mode (`grep` of the test server's ref calls returns 0); the test server answers `409 LOCK_ID_MISMATCH` to a release with a wrong `lock_id` and the executor stops (no further release attempts for that lock); a release that answers `400` or `404` drops the held lock and stops; an empty `lock_id` is never sent; a release that answers `503` is retried on the 10 s tick until success or `lock_valid_until` passes, and the executor logs `event=lock_release_pending` on each failed attempt; a failed Job creation after a taken lock hands the lock to the same retry loop.
- [ ] **AC7 — Off by default: the claim-ref path and its suites are unchanged; the lock path runs only when switched on.** Evidence: with `LOCK_ENABLED=false` (default) the test server records no lock call and the created Job carries none of the lock-check env vars; the existing claim-ref test suites pass unchanged; a test flips `LOCK_ENABLED=true` and shows the lock take is recorded and no claim-ref write is made.
- [ ] **AC8 — `make precommit` exits 0; CHANGELOG and docs are updated.** Evidence: `make precommit` exits 0; `awk '/^## Unreleased/{f=1;next} /^## v/{f=0} f && /lock/' CHANGELOG.md` returns ≥ 1 line; `grep -c 'LOCK_ENABLED' README.md` ≥ 1; `grep -n 'S = 2 minutes\|S=120' docs/lock.md` ≥ 1; `grep -c 'LOCK_CHECK_SECRET' docs/lock.md` ≥ 1; `grep -c 'lock_cluster' docs/lock.md` ≥ 1; `docs/claim-lease-protocol.md` carries a line pointing at `docs/lock.md` for the lock path.

## Verification

### Container-executable (runs inside the YOLO container at prompt time)

- `make precommit`
- `go test ./pkg/lock/...`
- `go test ./pkg/handler -run TestLockRace`
- `go test ./pkg/handler -ginkgo.focus 'Lock'`
- `go test ./pkg/spawner -ginkgo.focus 'Lock'`
- `go test ./pkg/claim -ginkgo.focus 'Claim'` (existing claim-ref suites unchanged)

## Desired Behavior

1. **Configuration and default.** `LOCK_ENABLED` (env, default `false`) selects the lock path. When `false`, the executor behaves exactly as today: the claim-ref path is used as configured by `CLAIM_MODE`, no lock client is constructed or called, and no lock-check env is added to Jobs. When `true`, the executor uses the vault-api lock calls for spawn gating and release and does not use the claim-ref path for spawn gating: no claim ref is written (including no success-record ref), no claim lease manager is constructed or run, and the claim scheme guard is not used. `CLUSTER` is required at startup when `LOCK_ENABLED=true` (a missing `CLUSTER` fails startup with a named error, as the claim transport validation does today).
2. **Take before the Job is created.** After every existing spawn gate and immediately before the Job is created, under the per-task spawn lock, the executor computes: `lock_id` = a random UUID; `lock_keys` = `task/<task_identifier>` always, plus `pr/<owner>/<repo>/<number>` for a pr-review task whose body carries a standalone pull-request URL, plus `repo/<owner>/<repo>` for `update-go`, `release` and `build-fix`; `lock_job` = the name of the Job it will create; `lock_cluster` = `CLUSTER`; `lock_valid_until` = now on the executor's clock + the config's effective run deadline + 120 s, formatted RFC3339 UTC. It calls `POST /api/v1/tasks/{task_identifier}/lock` with a 70 s timeout. `200` means the lock commit is on the remote; the executor creates the Job under the name it sent as `lock_job`, with `Spec.ActiveDeadlineSeconds` = the effective run deadline (capped by the run window as today), which is strictly shorter than `lock_valid_until` by at least `S`. `409` (`LOCK_HELD` or `LOCK_CONFLICT`), `422`, `400`, `404`, a timeout or a transport error means refused: no Job is created, nothing is written to the task, the spawn outcome is suppressed, and the task stays eligible for the next pass; the executor logs `event=lock_refused` (409) or `event=lock_take_failed` (other failures) and counts the outcome. A `503` or timeout is resolved before deciding: the executor re-checks with `GET /api/v1/tasks/{task_identifier}/lock` and/or retries the take with the same `lock_id` (idempotent), bounded (at most 2 resolution calls); own `lock_id` → proceed as winner; another holder's `lock_id` → refused; no lock → refused. An unresolved take never starts a Job.
3. **No renewals on the lock path.** With `LOCK_ENABLED=true`, the executor constructs no claim lease manager, runs no renewal loop and has no fence/kill path that deletes a running Job because a renewal failed; `renew_failed` is not emitted. A job that runs past its `activeDeadlineSeconds` is stopped by Kubernetes; its lock remains valid until `lock_valid_until` and is free after that.
4. **Lock-check environment in the Job.** With `LOCK_ENABLED=true`, the spawned Job's container gets `LOCK_CHECK_URL` = `<VAULT_API_URL>/api/v1/tasks/<task_identifier>/lock`, `LOCK_ID` = the `lock_id` taken, and `LOCK_CHECK_SECRET` = a `valueFrom.secretKeyRef` to the vault-api gateway Secret (the Secret the executor already reads as the vault-api gateway secret, data key `gateway-secret`), never a literal secret value. The worker uses these to run the pre-effect check (the check call and its prompt line live in `bborbe/github-pr-review-agent`). With `LOCK_ENABLED=false`, none of the three variables is added.
5. **Release when the Job ends.** When the Job reaches a terminal state, the executor calls `DELETE /api/v1/tasks/{task_identifier}/lock?lock_id=<its own lock_id>` (70 s timeout). On success (a succeeded Job), the lock is held until `completedAt + 900 s` when that instant is before `lock_valid_until`, and released then; when `completedAt + 900 s` is at or after `lock_valid_until`, the lock is held until `lock_valid_until` and dropped at expiry without a release call; no claim-ref success record is written. On failure, the release is immediate. `200` drops the held lock. `409 LOCK_ID_MISMATCH` means the lock is no longer this executor's: the executor drops the held lock and logs `event=lock_release_mismatch`. `400` or `404` on release is permanent: the executor drops the held lock and logs `event=lock_release_mismatch`. `409 LOCK_CONFLICT`, `503`, a timeout or a transport error keeps the held lock pending and the executor retries the release on a 10 s tick until it succeeds or `lock_valid_until` passes; it logs `event=lock_release_pending`. A release is never sent with an empty `lock_id`. A stale terminal Job event for a superseded Job does not release the lock (the existing superseded-job guard in the job watcher still applies). If the Job creation fails after a `200` take, the executor hands the lock to the same release retry loop. A held lock whose `lock_valid_until` has passed is dropped and no release is sent; a restart loses the in-memory held set and the lock ends at `lock_valid_until` (no startup recovery).
6. **Observability.** The executor counts lock outcomes (`executor_lock_total{result}` with a closed result set: `taken`, `refused`, `failed`, `released`, `release_mismatch`, `release_pending`, `expired`) and logs `event=lock_taken`, `event=lock_refused`, `event=lock_take_failed`, `event=lock_released`, `event=lock_release_mismatch`, `event=lock_release_pending` with the task id, lock id and Job name. The series are pre-initialised at 0.

## Constraints

- No new runtime dependency; the vault-api lock client uses `net/http` like the existing claim client, with the gateway headers `X-Gateway-Secret` / `X-Gateway-Initator` (the misspelling is load-bearing).
- Errors are wrapped with `github.com/bborbe/errors`; logging uses the repository's existing `glog` style with `event=` tokens; timestamps come from the injected `libtime.CurrentDateTimeGetter`; new Prometheus series are pre-initialised in `init()`.
- New unit and integration tests use Ginkgo v2 / Gomega with Counterfeiter mocks; the race test is a plain top-level `TestLockRace` so `go test ./pkg/handler -run TestLockRace` selects it.
- Existing claim-ref behaviour with `LOCK_ENABLED=false` is unchanged; the claim lease manager, its renewal loop and its fence are not edited.
- No cluster change; the rollout is a separate task.
- A refused lock is never retried inside one spawn pass beyond the bounded `503` resolution; the next reconcile/event pass retries. The 5-attempt retry bound lives in git-rest (git-rest spec 028).

## Files Touched

The internal layout of the new package is the prompt's choice; the file list below names the files this spec expects to create or change for coordination with the other workers.

New files:

- `pkg/lock/` — lock client (vault-api HTTP calls), lock key derivation (`task/`, `pr/`, `repo/`), held-lock manager and release retry loop, tests, Counterfeiter mocks.
- `pkg/handler/lock_wiring.go` — lock manager construction and the spawn gate's lock branch, tests.

Modified files:

- `pkg/handler/task_event_handler.go` — handler field for the lock manager/flag and the one spawn-gate branch (lock path when `LOCK_ENABLED=true`, claim path otherwise). **Shared with `bborbe/agent-task-executor#314` (start queue): rebase after #314 merges.**
- `pkg/handler/task_event_handler_options.go` — the lock option for handler construction. **Shared with #314: rebase after #314 merges.**
- `pkg/handler/claim_lifecycle.go` — the release methods the job watcher calls release the lock when the lock is enabled (`pkg/job_watcher.go` is not edited).
- `pkg/spawner/job_spawner.go` — expose the Job name so the handler can compute it before the take and the Job is created under that name; add the lock-check env (`LOCK_CHECK_URL`, `LOCK_ID`, `LOCK_CHECK_SECRET` via `secretKeyRef`) when the lock is enabled.
- `main.go` — `LOCK_ENABLED` flag, `CLUSTER` validation for the lock, wiring. **Shared with #314: rebase after #314 merges.**
- `pkg/factory/factory.go` — lock manager wiring. **Shared with #314: rebase after #314 merges.**
- `pkg/metrics/metrics.go` — `executor_lock_total` and its pre-initialised result set. **Shared with #314: rebase after #314 merges.**
- `CHANGELOG.md`, `README.md`, `docs/lock.md` (new doc), `docs/claim-lease-protocol.md` (pointer to the lock path).

Not touched (other workers' files):

- `pkg/claim/lease_manager.go`, `pkg/claim/lease_manager_tick.go`, `pkg/claim/success_store.go`, `pkg/handler/claim_wiring.go`, `pkg/handler/run_failure.go` — **shared with `bborbe/agent-task-executor#316` (claim renewals): untouched, so #316 merges without conflict.**
- `pkg/job_watcher.go`, `pkg/zombie_sweeper.go`, `pkg/zombie_reason.go` — **shared with the worker on "The Executor Loses Its Job Watch 44-72 Times a Day and Records the Pod as Crashed": untouched; the release rides the existing release seam.**

## Failure Modes

| Trigger | Expected behaviour | Detection | Concurrency | Recovery | Reversibility |
|---|---|---|---|---|---|
| Another live lock holds the task or one of its keys (`409 LOCK_HELD`) | no Job; task stays eligible; spawn suppressed | `event=lock_refused`; `executor_lock_total{result="refused"}` | cross-cluster race; the remote ref update picked the winner | next pass retries; the holder releases or the lock expires at `lock_valid_until` | reversible — no task write, no Job |
| Attempts exhausted (`409 LOCK_CONFLICT`) | no Job; task stays eligible | `event=lock_refused`; counter | busy branch | next pass retries | reversible |
| `503`/timeout on take (outcome unknown) | re-check and/or retry the same `lock_id` (bounded, ≤ 2 calls); own id → proceed; other id or no lock → refused | `event=lock_take_failed`; counter | the push may have landed | resolution calls decide; no Job on an unresolved take | reversible |
| vault-api/git-rest unreachable or transport error on take | no Job (fail closed); task stays eligible | `event=lock_take_failed`; counter | n/a | next pass retries | reversible |
| Task file missing (`404`) or no frontmatter (`422`) on take | no Job; task stays eligible; error logged | `event=lock_take_failed` | n/a | fix the task file | reversible |
| Take answers `400` (invalid body or path) | no Job (fail closed); task stays eligible; error logged | `event=lock_take_failed` | n/a | fix the request/executor configuration | reversible |
| Job creation fails after a `200` take | hand the lock to the release retry loop (10 s tick until success or `lock_valid_until`); task returns to pool | `event=lock_release_pending`; counter | n/a | retry loop; expiry bounds it | reversible |
| Release answers `409 LOCK_ID_MISMATCH` or `400`/`404` | drop the held lock; stop releasing | `event=lock_release_mismatch` | another holder took over after expiry, the lock was already released, or the file is gone | none needed | n/a |
| Release answers `503`/timeout | keep held lock; retry every 10 s until success or `lock_valid_until` | `event=lock_release_pending`; counter | n/a | retry loop; expiry bounds it | reversible |
| Succeeded Job, vault result not yet absorbed | lock held until `completedAt + 900 s` (or `lock_valid_until` when earlier); a peer's take is refused while held | no `event=lock_released` within the hold window; `executor_lock_total{result="taken"}` exceeds `released` during the hold | peer cluster vs the hold | release at the hold end; expiry bounds it | reversible |
| Job runs past its deadline | Kubernetes stops the Job (`activeDeadlineSeconds`); no executor kill; lock ends at `lock_valid_until` | Job status; `executor_claim_total{result="renew_failed"}` stays 0 in lock mode | n/a | after `lock_valid_until` the task is free | n/a |
| Executor restarts while holding a lock | held lock lost; Job bounded by `activeDeadlineSeconds`; lock ends at `lock_valid_until` | no release call for that lock | n/a | expiry frees the task | n/a |
| Clock skew between clusters | holder acts only while `lock_valid_until > now + S`; taker treats the lock as expired only when `lock_valid_until + S < now` | lock expiry disagreement | cross-cluster | NTP corrects the offset; `S = 2 minutes` absorbs skew up to `S` | n/a |
| `LOCK_ENABLED` left false | claim-ref path unchanged; no lock call | no lock call recorded | n/a | turn the flag on | n/a |
| Stale terminal Job event for a superseded Job | release skipped by the existing superseded-job guard | existing job-watcher log | Job replacement race | none needed | n/a |

## Security / Abuse Cases

- The lock is written only by the vault-api/git-rest lock path; the executor sends the five values and never writes a `lock_*` field through a file-write call.
- `lock_id` is a random UUID generated by the executor; the release sends it and a wrong or missing id is refused by vault-api (`409 LOCK_ID_MISMATCH` / `400`).
- `lock_keys` components are validated with the same rules as the claim keys (no `/`, `..`, leading `.`, trailing `.lock`, or characters outside `[A-Za-z0-9._-]`), so a task value cannot inject another key.
- The gateway secret is sent only as the `X-Gateway-Secret` header and is never logged or placed as a literal in the Job env (it is a `secretKeyRef`).
- The lock-check URL is built from the configured `VAULT_API_URL` and the task identifier, never from task content.

## Suggested Decomposition

| # | Prompt focus | Covers DBs | Covers ACs | Depends on |
|---|---|---|---|---|
| 1 | `pkg/lock` package: vault-api lock client, key derivation, held-lock manager, release retry loop, lock metrics/logs, tests | 1, 2, 5, 6 | 1, 6 | — |
| 2 | Spawn gate: take before Job, `503` resolution, refused/failed paths, Job name, config flag and wiring, metrics — **gated on `bborbe/agent-task-executor#314` merge** | 1, 2, 3, 6 | 2, 4, 7 | 1 |
| 3 | Job env for the worker check and the spawner Job name | 4 | 5 | 2 |
| 4 | Release on job end through the release seam (success hold, failure, mismatch, pending, metrics/logs) | 5, 6 | 6 | 1, 2 |
| 5 | Race test (same task, same PR key, 20 runs each) and the `make precommit` sweep | 2, 3 | 3, 8 | 1–4 |
| 6 | Docs (`docs/lock.md`, `docs/claim-lease-protocol.md` pointer, README flag), CHANGELOG `## Unreleased` entry | 1, 6 | 8 | 1–5 |

## Alternatives Considered

- **Keep the claim-ref lease and add a lock alongside it.** Rejected: two locks for one task can disagree, and the lost-renewal kill the design removes would stay.
- **Set `lock_job` to a generated executor job id instead of the Kubernetes Job name.** Allowed by the design, but the actual Job name is the value an operator needs when reading a lock to find the running pod; the executor computes the Job name before the take and creates the Job under it.
- **Renew the lock while the Job runs.** Rejected: the design's point 3 sets the lock to the maximum run time and bounds the Job with `activeDeadlineSeconds`, so no renewal reply can be lost and no healthy review is killed.
- **Release immediately on success.** Rejected: the measured cross-cluster duplicate class (nine of twelve duplicates re-spawned 343–355 s after the earlier run ended, while the vault still lacked the result) is guarded today by the 900 s success hold; the lock path keeps that hold up to `lock_valid_until` without renewing.

## Do-Nothing Option

The executor keeps taking and renewing 5-minute claim refs. A slow push or a lost renewal reply still loses the lock and kills healthy reviews, and the task-file lock built by git-rest and vault-api has no writer: the goal's SC2 (a job starts only after its lock is on the remote) and SC6 (no running review killed by a lock renewal) stay open. Every rollout of the new executors would also run them without a lock, so the mixed-fleet duplicate risk remains.

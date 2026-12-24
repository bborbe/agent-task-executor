---
status: completed
spec: [028-task-file-lock-release-and-docs]
summary: Added the 20+20 run TestLockRace against an atomic lock server and documented the task-file lock in docs/lock.md, README.md, docs/claim-lease-protocol.md and CHANGELOG.md.
execution_id: ece40861-71ae-5d8a-93f4-4fe6481190f6-exec-078-spec-027-race-test-and-docs
dark-factory-version: dev
created: "2026-12-24T00:20:00Z"
queued: "2026-12-24T08:48:15Z"
started: "2026-12-24T14:15:25Z"
completed: "2026-12-24T14:24:23Z"
---

# Prove the lock race and document the task-file lock

<summary>
- Two executors racing for one task, and for two tasks of one pull request, start exactly one Job in 20 of 20 runs.
- The race test drives two executor handlers against one atomic test server and prints one line per run.
- The race test is a plain Go test selected by `-run`, so the existing suites and the lock-off path are unchanged.
- The lock's rules, flag, annotations, environment, metrics and bounds are written in one document.
- The changelog carries the entry and the claim-lease document points at the lock document.

</summary>

<objective>
Add the `TestLockRace` race test (20 runs for the same `task/<task_identifier>` key and 20 runs for two tasks sharing one `pr/<owner>/<repo>/<number>` key) and the documentation (`docs/lock.md`, `README.md` `LOCK_ENABLED`, `docs/claim-lease-protocol.md` pointer, `CHANGELOG.md` `## Unreleased` entry) for spec 027.
</objective>

<context>
This prompt is run only after `bborbe/agent-task-executor#319` (job-end worker pool), `#320` (`spawnPhase` in `pkg/handler/run_failure.go`) and `#322` (the assignee-lock admission split: `reserveSpawnSlot`, `spawnWithReservation`, `createJobWithLock`, `createJob` in `pkg/handler/spawn_reservation.go`) are merged, and after the three earlier prompts of this spec (`pkg/lock/`, the spawn gate in the start worker, the release from the Job annotations). Read the actual files at implementation time and rely on names, not on present line numbers. Read the approved spec `specs/in-progress/027-task-file-lock.md` in full before writing.

Read these files in full before changing anything:

- `specs/in-progress/027-task-file-lock.md` — the contract: AC1-AC8, Desired Behavior 1-6, Failure Modes, the Files Touched list.
- `pkg/handler/task_event_handler_test.go` (external `package handler_test`, uses `mocks.FakeJobSpawner`/`mocks.FakeResultPublisher`), `pkg/handler/claim_gate_internal_test.go` (`newGateHandler`, `recordingClaimRefClient`) and `pkg/handler/claim_wiring_internal_test.go` (`noopJobControl`) and `pkg/handler/claim_spawn_order_internal_test.go` (`stubJobSpawner`, `stubResultPublisher`, `NewTaskEventHandler(...)`) — the handler test harness. An internal (`package handler`) test cannot import `mocks` (it imports `pkg/handler`); extend the `stubJobSpawner`/`stubResultPublisher` pattern. The clock is `libtime.NewCurrentDateTime()` with `SetNow` (as in `park_marker_internal_test.go`). Reuse the harness; do not invent a second one.
- `pkg/handler/lock_spawn_internal_test.go` (or `lock_spawn_test.go`) from prompt 2 — the spawn-gate tests; its server is a recording server, so the atomic single-commit/referee server required below is new.
- `pkg/handler/task_event_handler.go` — `spawnIfNeededClaimed` (the spawn path the race test calls); `pkg/handler/spawn_reservation.go` — `reserveSpawnSlot`, `spawnWithReservation`, `createJobWithLock`, `createJob` (post-#322); `pkg/handler/task_event_handler_options.go` — `WithLockManager`, `WithLockConfig` (the `LOCK_ENABLED=true` wiring); the lock branch from prompt 2 (in `pkg/handler/lock_wiring.go` or `pkg/handler/task_event_handler.go`).
- `pkg/lock/manager.go`, `pkg/lock/client.go`, `pkg/lock/keys.go` — the manager and the key derivation.
- `pkg/spawner/job_spawner.go` — `JobSpawner`, `SpawnJob(ctx, task, config, sessionID, lock *LockInfo)` (the `LockInfo` signature from prompt 2).
- `pkg/job_watcher.go` — `EnqueueJobEnd`, `processJob`, `releaseClaim`, `releaseSucceededJobClaim` (post-#319).
- `README.md`, `docs/claim-lease-protocol.md`, `docs/` — the existing docs layout and the claim-lease protocol document; the other `docs/*.md` files each start with a `# Title` heading followed by `##` sections.
- `CHANGELOG.md` — the release-bot convention: the bot renames `## Unreleased` to `## vX.Y.Z` and does not re-add it, so the heading must be created when absent.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2 / Gomega conventions
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md` — `event=` key=value log style and V-levels
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-concurrency-patterns.md` — mutex-guarded state, goroutine coordination
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-licensing-guide.md` — the BSD header every new file carries
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-time-injection.md` — injected `libtime.CurrentDateTimeGetter`
- `/home/node/.claude/plugins/marketplaces/coding/docs/documentation-guide.md` — docs layout
- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md` — changelog entry style

Verified facts (do not re-derive):
- The vault-api lock interface: `POST /api/v1/tasks/{id}/lock` (200 with `lock_id`, `lock_valid_until`, `status`, `phase`, `head_sha`; 409 `LOCK_HELD`/`LOCK_CONFLICT`), `GET /api/v1/tasks/{id}/lock` (200 with `lock_id`, `lock_valid_until`, `lock_job`, `status`, `phase`, `head_sha`), `DELETE /api/v1/tasks/{id}/lock?lock_id=<id>`.
- The atomic test server's semantics (from git-rest spec 028): a take commits the five `lock_*` fields only when the task file has no live lock and no other live task file holds a key in the requested `lock_keys`; a live lock is `lock_id` non-empty and `lock_valid_until + 120 s >= now`; a rejected take is `409 LOCK_CONFLICT` after the attempt bound or `409 LOCK_HELD` with the holder's `lock_id`, `lock_valid_until`, `lock_keys`; two racing takes must produce exactly one 200 and one 409.
- `go test ./pkg/handler -run TestLockRace` selects a plain top-level `TestLockRace` in `package handler` (like the existing plain `Test*` files in the repo); a Ginkgo `Describe` would not be selected by `-run`.
- `make precommit` enforces `funlen` (80 lines / 50 statements), `gocognit` and `nestif` on test files — factor the per-run setup and case body into helpers.
- `CHANGELOG.md` `awk` guard: `awk '/^## Unreleased/{f=1;next} /^## v/{f=0} f && /lock/' CHANGELOG.md` returns the bullet(s) under `## Unreleased`.
- Prompt 2's post-take check compares the take response's `phase` with `spawnPhase(task)` (from `trigger_scope`), so the seeded task file must carry `status: in_progress` and `phase: execution` matching the task; the spawn path refuses without a take when the remaining context deadline is below 210 s.
</context>

<requirements>
1. **Create `pkg/handler/lock_race_internal_test.go`** (`package handler`, BSD header, no `//go:build` tag; every `package handler` test file ends in `_internal_test.go`). A plain top-level `func TestLockRace(t *testing.T)`:
   - Build one atomic in-memory lock test server (`httptest.Server`) implementing `POST/GET/DELETE /api/v1/tasks/{id}/lock` over a mutex-guarded map of task files (`status`, `phase`, `lock_cluster`, `lock_id`, `lock_valid_until`, `lock_job`, `lock_keys`), with the single-commit/referee semantics above and a key scan across the live tasks. The server records every take request's status code per run.
   - Build two executor handlers (the existing `stubJobSpawner`/`stubResultPublisher`/`NewTaskEventHandler` harness) each with its own real `lock.NewManager(lock.NewClient(srv.URL, "", ""), clock, libtime.NewWaiterDuration())` pointing at the shared server, the `LOCK_ENABLED=true` wiring, and a recording `JobSpawner` counting `SpawnJob` calls per task (do not share one fake between the two handlers — count per handler and sum).
   - **Case `task`**: 20 runs with the same `task/<task_identifier>` key — two goroutines call `h.spawnIfNeededClaimed(ctx, task, config, nil)` for the same task concurrently; wait for both; assert the summed started Jobs for the task is exactly 1, the atomic server recorded exactly one `200` and one `409` take and one `GET` re-check for the run, and the loser sent no second take. Print `run=N case=task started=<observed>` per run (the observed count, so the verification grep checks the real number).
   - **Case `pr`**: 20 runs with two different tasks sharing one `pr/<owner>/<repo>/<number>` key in `lock_keys` (both `task_type: pr-review` tasks whose frontmatter carries `repo: <owner>/<name>` or `clone_url` for that repo, and whose body has a standalone `https://github.com/<owner>/<repo>/pull/<n>` line — without owner/repo `DeriveKeys` falls back to the task key only and the two tasks would not share a key) — run the two spawns concurrently; assert the summed started Jobs across the two tasks is exactly 1, one `200` and one `409` take and one `GET` re-check, and the loser did not create a Job. Print `run=N case=pr started=<observed>` per run.
   - **Setup prerequisites**: build each task and config as `TestSpawnMarksPendingBeforeTakingTheClaim` does in `claim_spawn_order_internal_test.go` (`Vault: "v"` matching the handler's task vault, `assignee: claude`, config `{Assignee: "claude", Image: "img"}`, and `task_type` set per case) so no gate skips before the take; seed every task file in the atomic server with `status: in_progress` and `phase: execution` matching the task's frontmatter (so the post-take `status`/`phase` check passes and the winner creates a Job), and reset the server's task files and recorded calls before every run and build fresh handlers and recording spawners per run (the winner's lock from run N stays live for `lock_valid_until`, so reused state makes run N+1 get two 409s and zero starts, and reused spawners accumulate the `started` count). Give each goroutine a context with a deadline of at least 240 s (`context.WithTimeout(ctx, 240*time.Second)`); the spawn path refuses without a take when the remaining deadline is below 210 s.
   - Use a barrier (`sync.WaitGroup` + a start channel) so the two takes genuinely race; do not add sleeps. Fail the test with the run number and the observed counts when a run is not exactly one start.
   - Keep the test deterministic: the atomic server's mutex picks the winner; the loser's 409 is final (no retry loop in the handler). Factor the per-run setup and case body into helpers so the test stays under `funlen`/`gocognit`.

2. **Create `docs/lock.md`** (markdown; start with `# Task-file lock` and then `##` sections, matching the other `docs/*.md` files). State, in sections:
   - the five lock fields (`lock_cluster`, `lock_job`, `lock_id`, `lock_valid_until`, `lock_keys`) and the key scopes (`task/<id>`, `pr/<owner>/<repo>/<number>`, `repo/<owner>/<repo>`);
   - `LOCK_ENABLED` (default false): off = claim-ref path unchanged; on = vault-api lock calls only;
   - the vault-api endpoints and response fields (take/check/release), `S = 2 minutes` (`S=120`), `MinRunSeconds` = 60 s;
   - the take-before-Job rule, the post-take `status`/`phase` check (`completed`/`aborted` or a moved phase → release, no Job), the creation-time deadline cap (`min(EffectiveRunDeadlineSeconds, lock_valid_until - 120 s - now, run-window remaining)`; below 60 s → release, no Job);
   - the four Job annotations (`agent.benjamin-borbe.de/lock-id`, `.../lock-valid-until`, `.../lock-take-status`, `.../lock-take-phase`) and the Job env (`LOCK_CHECK_URL`, `LOCK_ID`, `LOCK_CHECK_SECRET` via `secretKeyRef`);
   - the result-landed release rule (poll the check every 10 s; release when the fetched `status`/`phase` differs from the Job's take annotations; upper limits `completedAt + 900 s` and `lock_valid_until`, where expiry drops with no release call; a re-delivered terminal Job for an already-released `lock_id` sends no second `DELETE`), the immediate failure release, the mismatch stop, the pending retry;
   - the unresolved-take cleanup: 5-minute clean-check bound (`300 s`), first clear answer decides, keeps polling every 10 s while checks fail until the first clear answer or `lock_valid_until`;
   - the hard-crash bound: 1920 s for a pr-review task at the default 1800 s zombie timeout (1800 + 120);
   - the required `terminationGracePeriodSeconds` (250 s: 70 s take + 2 × 70 s resolution + 10 s release + 30 s margin; floor 90 s) and the manifests it is set in — document these only, they live in other repositories and are not part of this repository: `bborbe/nuke` `agent/values-dev.yaml` and `agent/values-prod.yaml`, `bborbe/sun` `agent/values.yaml` (and the chart template if it does not expose the field yet);
   - the metrics `executor_lock_total{result}` (the closed result set from the spec) and the log events (`event=lock_taken`, `lock_refused`, `lock_take_failed`, `lock_stale_task`, `lock_phase_moved`, `lock_expired_before_start`, `lock_unresolved_released`, `lock_unresolved_dropped`, `lock_released`, `lock_release_mismatch`, `lock_release_pending`). Do not edit `docs/executor-metrics-contract.md` — it is scoped to the two cross-repo contracts (`executor_config_accepted`, `executor_spawn_claim_total`) and `executor_lock_total` is not one of them.
   Write plain prose and tables; no code bodies.

3. **`README.md`**: add `LOCK_ENABLED` to the `## Reconcile loop configuration` env-var table (name the env var and the default false).

4. **`docs/claim-lease-protocol.md`**: add one line pointing at `docs/lock.md` for the task-file lock path (the claim protocol is bypassed when `LOCK_ENABLED=true`).

5. **`CHANGELOG.md`**: create or extend `## Unreleased` with one bullet naming the task-file lock (`lock` in the bullet). The release bot renames `## Unreleased` to `## vX.Y.Z` and does not re-add it — create the heading when absent; never add a second `## Unreleased` heading (`grep -c '^## Unreleased$' CHANGELOG.md` must print 1).

6. Before finishing, re-run `<verification>` and walk requirements 1-5 against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `ROOTDIR=/workspace make precommit` must exit 0.
- The race test is a plain top-level `TestLockRace` in `package handler` so `go test ./pkg/handler -run TestLockRace` selects it; no Ginkgo node for it.
- Do not modify the lock implementation or the handler logic in this prompt; if the race test finds a real defect, fix it and say so in the prompt's final note — do not weaken the assertion.
- `docs/lock.md` is a new file; `docs/claim-lease-protocol.md` gets a pointer only; `README.md` and `CHANGELOG.md` get one entry each.
- The docs state the numbers exactly: `S = 2 minutes` (120 s), `MinRunSeconds` 60 s, clean-check bound 300 s, hard-crash bound 1920 s, `terminationGracePeriodSeconds` 250 s (floor 90 s).
- No absolute or home-relative paths in docs; repo-relative paths only.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — exits 0.
- `go test ./pkg/handler -run TestLockRace -v > /tmp/race.out 2>&1; test "$(grep -cE 'run=[0-9]+ case=task started=1' /tmp/race.out)" -eq 20 && test "$(grep -cE 'run=[0-9]+ case=pr started=1' /tmp/race.out)" -eq 20 && grep -q '^PASS' /tmp/race.out` — both cases ran 20 runs with exactly one start and the test passed.
- `grep -c 'LOCK_ENABLED' README.md` — prints ≥ 1.
- `grep -n 'S = 2 minutes\|S=120' docs/lock.md` — prints the line.
- `grep -c 'LOCK_CHECK_SECRET' docs/lock.md` — prints ≥ 1.
- `grep -c 'lock_cluster' docs/lock.md` — prints ≥ 1.
- `grep -c 'terminationGracePeriodSeconds' docs/lock.md` — prints ≥ 1.
- `grep -c '1920' docs/lock.md` — prints ≥ 1.
- `grep -n 'docs/lock.md' docs/claim-lease-protocol.md` — prints the pointer line.
- `awk '/^## Unreleased/{f=1;next} /^## v/{f=0} f && /lock/' CHANGELOG.md | grep -q .` — the changelog entry exists under `## Unreleased`.
- `test "$(grep -c '^## Unreleased$' CHANGELOG.md)" -eq 1` — exactly one `## Unreleased` heading.
</verification>

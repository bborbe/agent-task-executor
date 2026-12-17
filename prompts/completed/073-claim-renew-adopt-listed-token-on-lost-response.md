---
status: completed
summary: Route lost-lease renews and MarkSpawned marker writes through read-back recovery, adopt the listed lease token when the write landed, and update docs, tests, and changelog
execution_id: agent-task-executor-claim-renew-adopt-exec-073-claim-renew-adopt-listed-token-on-lost-response
dark-factory-version: v0.201.4
created: "2026-12-17T09:30:00Z"
queued: "2026-12-17T09:58:29Z"
started: "2026-12-17T10:54:45Z"
completed: "2026-12-17T11:01:44Z"
---

# Adopt the listed lease token when a renew response is lost but the write landed

<summary>
- A claim renew that times out or answers 409 can still have landed: the origin moved the ref to a new commit while the response never reached the executor.
- The executor kept its old lease token, so the next renew sent a stale token, read the 409 as a lost lease, and deleted the running Job.
- A lost-response renew now reads the claim back and adopts the listed token when the claim is still this executor's own.
- A genuine lost lease — the read-back shows another holder — still deletes the Job and drops the claim.
- The spawn-marker write gets the same read-back, so a timed-out marker renew no longer leaves a stale token behind.

<objective>
When a claim renew fails without a definite answer — a timeout, or a 409 on a token the origin has already moved by our own landed write — read the claim back and adopt the listed lease token if the claim is still ours, instead of declaring the lease lost and deleting the running Job.
</objective>

<context>
Read `docs/claim-lease-protocol.md` (§ Claim state machine, § The spawn marker, § Lost-response recovery) — this change extends the lost-response rule to a renew that returns 409 and to the spawn-marker write.

- `pkg/claim/lease_manager_tick.go` — `renewClaim`: on `ErrLeaseLost` it calls `m.claimLost(ctx, key, held)` (deletes the Job) and returns; the `default` branch already calls `m.renewReadBack(ctx, held)`, which reads the claim and adopts the listed token and lease when `heldByUs(listed)` and the token differs (`recovered`), keeps the claim on a failed read-back or an unchanged token (`renew_failed`), and calls `m.claimLost` when the read-back shows another holder.
- `pkg/claim/lease_manager.go` — `MarkSpawned`: renews the held claim with `spawned_at` set; on error it returns `errors.Wrapf(ctx, err, "mark claim %s spawned", key)` and leaves `held.leaseToken` unchanged. `findHeld` and `requestContext` are the helpers it uses today; `readBack`, `heldByUs` and `readBackRecovery`/`recoveryContext` are the package recovery helpers this change builds on. Only `readBackRecovery` (and `releaseRecovery`) run on `recoveryContext` — `context.WithoutCancel(ctx)` + `ReadBackTimeout` — so a dead caller context does not kill that read; `renewReadBack` and `readBack` themselves run on `requestContext(ctx)`.
- `pkg/claim/vault_api_client.go` — `Renew` maps HTTP 409 to `ErrLeaseLost`; a timeout or other transport error is a plain error. The tick tests drive the other `ClaimClient` path: `newTestManager` wraps `claim.NewClaimRefClient` in `claimtest.NewClient`, whose `Renew` maps `ref_client.go`'s `ErrLeaseConflict` (a 409) to `ErrLeaseLost` and whose `Read` returns the listed ref as a `Claim`.
- `pkg/claim/fake_git_rest_test.go` — `fakeGitRest`, `fakeFault{Status, Body, Apply, AfterApply}` (`Apply` stores the CAS write before answering `Status`; `AfterApply` runs after the write is stored and before the response status is written — use it to simulate a lost response), `Seed`, `Ref`, `Requests`, `ResetRequests`.
- `pkg/claim/lease_manager_test_helpers_test.go` — `newTestClock`, `newTestManager`, `newFakeJobControl`, `snapshotClaims`, `expectClaimDelta`.
- `pkg/claim/lease_manager_tick_test.go` — tick tests (e.g. "deletes the Job when the renew loses the compare-and-swap", "counts a failed renewal as a lapsed spawn claim").
- `pkg/claim/lease_manager_readback_recovery_test.go` — the lost-response recovery tests for the acquire path.
</context>

<requirements>
1. `renewClaim` (`pkg/claim/lease_manager_tick.go`): route the `ErrLeaseLost` branch through `m.renewReadBack(ctx, held)` instead of calling `m.claimLost` directly — the same shape as the `default` branch (`var ok bool; result, ok = m.renewReadBack(ctx, held); if !ok { return }`). A read-back showing our own claim with a different token adopts the listed token and lease (`recovered`); a read-back showing another holder still calls `claimLost` (deletes the Job and drops the claim — `renewReadBack`'s `default` branch already does this); a failed read-back keeps the claim held and counts `renew_failed`; the next renewal attempt happens after `RenewInterval`, as today — do not set `held.renewNextTick` on the primary path.

2. `MarkSpawned` (`pkg/claim/lease_manager.go`): when the `Renew` returns an error, read the claim back with `m.readBackRecovery(ctx, held.target)` (it runs on `recoveryContext` — `context.WithoutCancel` plus `ReadBackTimeout` — so a caller-cancelled context or a fence-capped request deadline does not kill the read) and, when `m.heldByUs(listed)` and `listed.LeaseToken != held.leaseToken`, adopt `listed.LeaseToken`, `listed.LeaseUntil`, set `held.spawnedAt = spawnedAt` and `held.lastRenewAt = m.currentDateTime.Now()`, log the same `event=claim_spawned` line the success path logs, and return nil (the marker write landed; the response was lost). Otherwise return the original wrapped error and leave `held.leaseToken` unchanged.

3. Do not change `Renew`'s error mapping, the 30 s `RequestTimeout`, `leaseSeconds()`, `RenewInterval`, the fence, or the secondary-ref renew path.

4. Tests in `pkg/claim/` (Ginkgo v2 / Gomega, following the existing files):
   a. A renew that loses the response but landed (fake fault installed after the `Claim`, on the renew PUT only: `Apply: true`, `Status: 409` — the CAS write is stored and the response answers 409) is recovered: the tick adopts the listed token (`mgr.HeldClaims()[0].LeaseToken` equals the stored sha; the `*HeldClaim` returned by `Claim` is a snapshot and does not update), the Job is not deleted, the claim stays held, and `executor_claim_total{result="recovered"}` increments by 1 while `claim_lost` does not.
   b. A genuine lost lease still loses the claim: the existing "deletes the Job when the renew loses the compare-and-swap" spec must still pass (Job deleted, `claim_lost` +1).
   c. `MarkSpawned` with a lost response (fake fault on the renew PUT only — predicate on `req.Method == http.MethodPut` — with `Apply: true`, `Status: 500`, cleared before the next tick): returns nil, `mgr.HeldClaims()[0].LeaseToken` equals the stored sha, and a subsequent tick renews with the adopted token (the renew PUT's `expected_sha` equals the adopted sha, status 200, no `claim_lost`).
   d. `MarkSpawned` with a failed write that did not land (fake fault on the renew PUT only, without `Apply`, so the read-back GET succeeds and lists the old claim): returns an error and leaves `held.LeaseToken` unchanged.

5. Update `docs/claim-lease-protocol.md` § Lost-response recovery, § Claim state machine (`lost` and `recovered` bullets) and § The spawn marker (`Not part of the recovery identity` bullet): a create or takeover recognises its own write by the holder matching this cluster (`recovered`); a primary renew read-back recognises a landed write by the same holder match plus a listed token different from the held one (`recovered`), an unchanged token keeps the claim held (`renew_failed`), and another holder or an absent ref loses the claim. Replace the stale `(cluster, task_id, lease_until)` triple wording wherever it appears, and state that `MarkSpawned` is covered by the same read-back.

6. `CHANGELOG.md`: add a `## Unreleased` section above the current top released section (unless one already exists) with exactly one bullet:
   `- fix: read a claim back after a renew that returns 409 or times out and adopt the listed lease token when the claim is still ours, so a landed renew whose response was lost no longer deletes the Job`

7. Before finishing, re-run `<verification>` and confirm it passes; walk each requirement against the change.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Errors wrapped with `github.com/bborbe/errors` — no `fmt.Errorf`, no bare `return err`.
- `context.Background()` must not appear in production code under `pkg/` — use the existing context helpers (`recoveryContext`, `requestContext`).
- Logging in new code uses `log/slog` or the file's existing glog style — follow the file.
- Existing tests must still pass; `make precommit` exits 0.
- Do not touch a released CHANGELOG section.
- `.dark-factory.yaml` sets `hideGit: true`: pass `ROOTDIR=/workspace` on every `make` call in `<verification>`.
</constraints>

<verification>
Run from the repo root inside the container.

- `ROOTDIR=/workspace make precommit` — format, generate, test, lint clean
- `ROOTDIR=/workspace make test` — the Go suite passes
- `test "$(awk '/^## /{sec=$0} /read a claim back after a renew/{print "sits under: " sec}' CHANGELOG.md)" = "sits under: ## Unreleased"` — the bullet sits under `## Unreleased`
- `test "$(grep -c '^## Unreleased$' CHANGELOG.md)" = 1` — exactly one `## Unreleased` section
</verification>

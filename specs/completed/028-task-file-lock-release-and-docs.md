---
status: completed
approved: "2026-12-24T13:52:38Z"
generating: "2026-12-24T14:01:07Z"
verifying: "2026-12-24T14:24:23Z"
completed: "2026-12-24T14:24:30Z"
branch: dark-factory/spec-028
task: ece40861-71ae-5d8a-93f4-4fe6481190f6
---

## Summary

- The executor releases a task-file lock by its `lock_id` when the Job ends, using the lock annotations the Job carries: immediately on a failed Job, and on a succeeded Job as soon as the result is in the remote task file (900 s at most), so a restarted executor and a Job that ended while it was away release too.
- A wrong or missing `lock_id` stops the release; a pending release (503, 409 conflict, timeout) retries every 10 s until success or `lock_valid_until`, and a re-delivered terminal Job after a completed release sends no second `DELETE`.
- A race test and `docs/lock.md` complete the lock path started in spec 027; with `LOCK_ENABLED=false` the claim release path is unchanged.

## Problem

Spec 027 built the lock package and the spawn gate. Without the job-end release the lock taken before a Job stays until `lock_valid_until` after the Job ends, blocking the next run of the task or its pull request for up to the full run budget plus the skew margin. The Job carries the lock identity and take-time state in annotations, so the release can run from the Job alone after a restart or for a Job that ended while the executor was away.

## Desired Behavior

1. **Release from the Job's annotations.** Extend `ClaimReleaser` in `pkg/claim_releaser.go` with `ReleaseTaskLock(ctx, taskID, lockID, lockValidUntil, takeStatus, takePhase, succeeded, completedAt) error`. `ClaimReleaser` implementations call the lock manager's `ReleaseFromJob`. The job-end worker path in `pkg/job_watcher.go` reads the four lock annotations (`agent.benjamin-borbe.de/lock-id`, `.../lock-valid-until`, `.../lock-take-status`, `.../lock-take-phase`): a failed Job calls the release immediately; a succeeded Job passes `succeeded=true` and `job.Status.CompletionTime` so the manager holds until the result lands. A Job with no `lock-id` annotation keeps the existing claim release path unchanged. A stale terminal Job event for a superseded Job does not release the lock.
2. **Success hold and retry.** A succeeded Job's lock is released when the check's fetched `status` or `phase` differs from the Job's take-time annotations, at `completedAt + 900 s` when that is before `lock_valid_until`, or dropped at `lock_valid_until`; a failed check keeps the hold pending. A succeeded Job with no `CompletionTime` releases immediately. A release answering `200` drops the held lock and remembers the `lock_id` as released; `409 LOCK_ID_MISMATCH`, `400` and `404` drop it with `event=lock_release_mismatch`; `409 LOCK_CONFLICT`, `503`, a timeout or a transport error keeps it pending and retries on the 10 s tick until success or `lock_valid_until`, logging `event=lock_release_pending`. A release is never sent with an empty `lock_id`. The job-end worker returns an error only when the release should be retried.
3. **Race test.** A plain top-level `TestLockRace` in `pkg/handler` exercises concurrent spawn attempts for one task under lock mode and shows exactly one Job is created and one lock is taken; `go test ./pkg/handler -run TestLockRace` selects it.
4. **Docs.** Add `docs/lock.md` stating the result-landed release rule, the creation-time deadline cap and `MinRunSeconds`, the four Job annotations, the take/check response fields, the unresolved-take cleanup rule (5-minute clean-check bound, first clear answer decides, keeps polling while checks fail until `lock_valid_until`), the hard-crash bound (1920 s for a pr-review task at the default 1800 s zombie timeout), the required `terminationGracePeriodSeconds` (250 s) and the manifests it is set in, and `LOCK_CHECK_SECRET`. Add a pointer from `docs/claim-lease-protocol.md` to `docs/lock.md`, and a `README.md` line for `LOCK_ENABLED`.
5. **Off by default.** With `LOCK_ENABLED=false` the claim release path and its suites are unchanged and no lock call is made.

## Acceptance Criteria

- [ ] **AC1 — Release from the Job's annotations.** A failed Job with lock annotations produces one `DELETE /api/v1/tasks/{id}/lock?lock_id=<annotation lock_id>` immediately; a succeeded Job with the check returning the take-time `status`/`phase` produces no release until the check's fetched `status` or `phase` differs, then one `DELETE`; a succeeded Job with no `CompletionTime` releases immediately; a terminal Job carrying the annotations with an empty in-memory held map produces the release from the annotations; a second delivery after a completed release sends no second `DELETE`; a stale terminal Job event for a superseded Job does not release; a Job with no `lock-id` annotation keeps the claim release path unchanged.
- [ ] **AC2 — Release outcomes and retries.** `409 LOCK_ID_MISMATCH`, `400` and `404` drop the lock with `event=lock_release_mismatch`; `409 LOCK_CONFLICT`, `503`, a timeout and a transport error keep it pending and retry on the 10 s tick with `event=lock_release_pending` until success or `lock_valid_until`; an empty `lock_id` sends no request; a succeeded Job's check failures keep the hold pending and polling; the hold releases at `completedAt + 900 s` when before `lock_valid_until` and drops at expiry with no `DELETE`.
- [ ] **AC3 — Race test.** `go test ./pkg/handler -run TestLockRace` passes and asserts exactly one Job created and one lock taken for one task under concurrent starts; `go test ./pkg/handler -v -ginkgo.v -ginkgo.focus 'Lock'` reports `Ran [1-9] of`.
- [ ] **AC4 — Docs and changelog.** `docs/lock.md` exists with the required statements and `grep -c 'LOCK_CHECK_SECRET' docs/lock.md` ≥ 1, `grep -c 'lock_cluster' docs/lock.md` ≥ 1, `grep -c 'terminationGracePeriodSeconds' docs/lock.md` ≥ 1; `docs/claim-lease-protocol.md` points at it; `README.md` mentions `LOCK_ENABLED`; `CHANGELOG.md` has an `## Unreleased` entry.
- [ ] **AC5 — Precommit.** `make precommit` exits 0.

## Constraints

- No new runtime dependency; errors wrapped with `github.com/bborbe/errors`; `glog` `event=` logging; injected `libtime.CurrentDateTimeGetter`; existing claim-ref behaviour with `LOCK_ENABLED=false` unchanged.
- No cluster change; the rollout is a separate task.
- The lock path stays off by default (`LOCK_ENABLED=false`).

## Files Touched

- `pkg/claim_releaser.go`, `pkg/job_watcher.go`, `pkg/handler/claim_lifecycle.go`
- `pkg/handler/lock_race_internal_test.go`, `pkg/handler/claim_lifecycle_lock_test.go`, `pkg/job_watcher_lock_test.go`
- `docs/lock.md`, `docs/claim-lease-protocol.md`, `README.md`, `CHANGELOG.md`

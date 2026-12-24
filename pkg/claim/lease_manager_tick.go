// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"context"
	"sort"
	stdtime "time"

	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// Run ticks, then waits TickInterval through the injected waiter, until the
// context is done. It starts no goroutine and never calls Recover.
func (m *leaseManager) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := m.Tick(ctx); err != nil {
			glog.Warningf("claim lease tick failed: %v", err)
		}
		err := m.waiter.Wait(ctx, TickInterval)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// Tick runs one lease-manager pass. It returns an error only when the context
// is done; per-claim failures are counted and handled internally.
//
// Every phase walks the held keys and works on each key under that key's own
// lock, never under a manager-wide lock: a slow claim HTTP call on one claim
// does not hold up renewal or fencing of any other claim. A key another
// operation (ClaimPair, Release, MarkSpawned) is currently working on is
// skipped for this pass rather than waited for.
func (m *leaseManager) Tick(ctx context.Context) error {
	// Run-failure recordings happen after the tick's phases and outside the
	// claim locks, so a slow recorder never holds up a renew or a fence.
	defer m.flushRunFailures(ctx)
	m.retryPendingDeletions(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	m.evaluateFence(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	m.retryPendingReleases(ctx)
	m.releaseExpiredHolds(ctx)
	m.releaseJoblessClaims(ctx)
	m.recheckRunning(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	m.renewDueClaims(ctx)
	return ctx.Err()
}

// withKey runs fn for one held claim under that claim's key lock. A key another
// operation holds right now is skipped for this pass: that operation is already
// working on the claim, and waiting here would stall every other held claim
// behind it. fn must not acquire another key's lock.
func (m *leaseManager) withKey(key string, fn func(held *heldClaim)) bool {
	unlock, ok := m.keyLocks.tryLock(key)
	if !ok {
		return false
	}
	defer unlock()
	held, ok := m.getHeld(key)
	if !ok {
		return true
	}
	fn(held)
	return true
}

// retryPendingDeletions retries the Job deletion of claims that were already
// pending at tick start. A claim that becomes pending later waits one tick.
func (m *leaseManager) retryPendingDeletions(ctx context.Context) {
	for _, key := range m.heldKeys() {
		if ctx.Err() != nil {
			return
		}
		m.withKey(key, func(held *heldClaim) {
			m.mu.Lock()
			pending := held.pendingJobDeletion
			taskID, token := held.taskID, held.leaseToken
			path := held.pendingDeletionPath
			m.mu.Unlock()
			if !pending {
				return
			}
			if err := m.jobControl.DeleteJob(ctx, taskID); err != nil {
				countClaim("error")
				glog.Warningf(
					"event=claim_fence_pending_retry_failed key=%s task=%s path=%s error=%v",
					key,
					taskID,
					path,
					err,
				)
				return
			}
			switch path {
			case "fence":
				m.noteRunFailure(taskID, RunFailureReasonFenced)
				m.bestEffortRelease(ctx, held)
				glog.Infof(
					"event=claim_released key=%s task=%s result=fenced token=%s",
					key,
					taskID,
					token,
				)
			case "lost":
				m.noteRunFailure(taskID, RunFailureReasonClaimLost)
			}
			m.mu.Lock()
			delete(m.held, key)
			m.mu.Unlock()
		})
	}
}

// evaluateFence fences every held claim whose fence point has arrived.
func (m *leaseManager) evaluateFence(ctx context.Context) {
	for _, key := range m.heldKeys() {
		if ctx.Err() != nil {
			return
		}
		if !m.withKey(key, func(held *heldClaim) {
			m.evaluateFenceHeld(ctx, key, held, m.currentDateTime.Now())
		}) {
			// The key is busy with another operation (a release, a claim, a
			// spawn marker). That operation is on this claim now, so the fence
			// waits for the next tick — but a skipped fence is logged so a
			// claim that sits fence-due behind a busy key is visible.
			glog.Warningf("event=claim_fence_skipped key=%s reason=key_busy", key)
		}
	}
}

// evaluateFenceHeld fences one held claim when its fence point has arrived. The
// caller holds the claim's key lock.
func (m *leaseManager) evaluateFenceHeld(
	ctx context.Context,
	key string,
	held *heldClaim,
	now libtime.DateTime,
) {
	m.mu.Lock()
	pending := held.pendingJobDeletion
	leaseUntil := held.leaseUntil
	m.mu.Unlock()
	if pending || !fenceDue(now, leaseUntil) {
		return
	}
	m.fenceClaim(ctx, key, held)
}

// fenceClaim stops the Job and drops the claim without renewing it. The caller
// holds the claim's key lock.
func (m *leaseManager) fenceClaim(ctx context.Context, key string, held *heldClaim) {
	m.mu.Lock()
	releasePending := held.releasePending
	taskID, token := held.taskID, held.leaseToken
	m.mu.Unlock()
	if releasePending {
		m.bestEffortRelease(ctx, held)
		m.mu.Lock()
		delete(m.held, key)
		m.mu.Unlock()
		countClaimRemoval(key, taskID, "fenced", token)
		return
	}
	if err := m.jobControl.DeleteJob(ctx, taskID); err != nil {
		countClaim("error")
		countClaimFencePending(key, taskID)
		m.mu.Lock()
		held.pendingJobDeletion = true
		held.pendingDeletionPath = "fence"
		m.mu.Unlock()
		return
	}
	m.noteRunFailure(taskID, RunFailureReasonFenced)
	m.bestEffortRelease(ctx, held)
	m.mu.Lock()
	delete(m.held, key)
	m.mu.Unlock()
	countClaimRemoval(key, taskID, "fenced", token)
}

// retryPendingReleases retries the ref DELETE of claims whose release failed.
// Both refs of a pair are retried in one pass; a 409 on either means that ref
// is already gone, and the pair is dropped only when both are gone.
func (m *leaseManager) retryPendingReleases(ctx context.Context) {
	for _, key := range m.heldKeys() {
		if ctx.Err() != nil {
			return
		}
		m.withKey(key, func(held *heldClaim) {
			m.mu.Lock()
			pending := held.releasePending
			taskID, token := held.taskID, held.leaseToken
			target := held.target
			secondKey, secondTarget, secondToken := held.secondKey, held.secondTarget,
				held.secondToken
			m.mu.Unlock()
			if !pending {
				return
			}
			primaryResult, err := m.releaseRefWithDeadline(ctx, target, token)
			if err != nil {
				countClaim("error")
				return
			}
			if secondKey == "" {
				m.mu.Lock()
				delete(m.held, key)
				m.mu.Unlock()
				countClaimRemoval(key, taskID, primaryResult, token)
				return
			}
			secondaryResult, err := m.releaseRefWithDeadline(ctx, secondTarget, secondToken)
			if err != nil {
				countClaim("error")
				return
			}
			m.mu.Lock()
			delete(m.held, key)
			m.mu.Unlock()
			countClaimRemoval(
				key,
				taskID,
				pairRemovalResult(primaryResult, secondaryResult),
				token,
			)
		})
	}
}

// releaseExpiredHolds releases claims whose success-grace hold has run out.
//
// ReleaseAfterSuccess sets that hold when a Job succeeds, covering the window in
// which the vault has not yet absorbed the result. Nothing else would ever end
// it — no further event arrives for a task that just finished — so this pass is
// what turns a bounded hold into an actual release. A failed release leaves
// releasePending set and is retried by retryPendingReleases on the next tick.
func (m *leaseManager) releaseExpiredHolds(ctx context.Context) {
	for _, key := range m.heldKeys() {
		if ctx.Err() != nil {
			return
		}
		m.withKey(key, func(held *heldClaim) {
			m.mu.Lock()
			holdUntil := held.holdUntil
			m.mu.Unlock()
			if holdUntil.Time().IsZero() ||
				m.currentDateTime.Now().Time().Before(holdUntil.Time()) {
				return
			}
			// holdUntil is deliberately NOT cleared here. Clearing it first would leave
			// a claim with no hold and no releasePending when the release fails — a
			// failed IsJobRunning read is exactly that — and the claim would then be
			// renewed forever with nothing left to release it. Leaving it expired means
			// the next tick tries again, which is the same convergence retryPendingReleases
			// uses.
			reqCtx, cancel := m.requestContext(ctx)
			_ = m.releaseLocked(reqCtx, held)
			cancel()
		})
	}
}

// joblessPassBudget stops one jobless pass from starting further Job checks
// once this much time has passed since the pass began; a check already
// started may still run up to RequestTimeout.
const joblessPassBudget = 10 * libtime.Second

// releaseJoblessClaims releases held claims whose Job has been continuously
// absent for at least JoblessGrace. Claims owned by another release path keep
// their own handling.
func (m *leaseManager) releaseJoblessClaims(ctx context.Context) {
	now := m.currentDateTime.Now()
	for _, key := range m.joblessDueKeys(now) {
		if ctx.Err() != nil {
			return
		}
		if m.currentDateTime.Now().Sub(now) >= joblessPassBudget {
			return
		}
		m.withKey(key, func(held *heldClaim) {
			m.releaseJoblessForKey(ctx, key, held, now)
		})
	}
}

// releaseJoblessForKey runs one jobless check for one held claim. The caller
// holds the claim's key lock.
//
// Eligibility is re-read under the key lock: the due-key list was computed
// before the lock, and a claim that ReleaseAfterSuccess has just put on its
// success hold in between must not be released by the jobless pass — the hold
// is what keeps a peer from running a finished task again.
func (m *leaseManager) releaseJoblessForKey(
	ctx context.Context,
	key string,
	held *heldClaim,
	now libtime.DateTime,
) {
	m.mu.Lock()
	eligible := joblessEligible(held)
	held.lastJoblessCheckAt = now
	taskID := held.taskID
	m.mu.Unlock()
	if !eligible {
		return
	}
	checkCtx, cancel := m.requestContext(ctx)
	running, err := m.jobControl.IsJobRunning(checkCtx, taskID)
	cancel()
	if err != nil {
		countClaim("error")
		return
	}
	if running {
		m.mu.Lock()
		held.joblessSince = libtime.DateTime(stdtime.Time{})
		m.mu.Unlock()
		return
	}
	m.mu.Lock()
	if held.joblessSince.Time().IsZero() {
		held.joblessSince = now
	}
	since := held.joblessSince
	m.mu.Unlock()
	if now.Sub(since) < JoblessGrace {
		return
	}
	m.releaseJoblessClaim(ctx, key, held)
}

// joblessDueKeys returns the keys of held claims the jobless pass owns and
// whose check is due at now. Never-checked claims come first, then the oldest
// lastJoblessCheckAt; ties keep heldKeys order, which is sorted by key.
func (m *leaseManager) joblessDueKeys(now libtime.DateTime) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]string, 0, len(m.held))
	for _, key := range sortedHeldKeys(m.held) {
		held := m.held[key]
		if !joblessEligible(held) {
			continue
		}
		if !held.lastJoblessCheckAt.Time().IsZero() &&
			now.Sub(held.lastJoblessCheckAt) < JoblessCheckInterval {
			continue
		}
		keys = append(keys, key)
	}
	sort.SliceStable(keys, func(i, j int) bool {
		return m.held[keys[i]].lastJoblessCheckAt.Time().Before(
			m.held[keys[j]].lastJoblessCheckAt.Time(),
		)
	})
	return keys
}

// sortedHeldKeys returns the map's keys sorted. The caller holds m.mu.
func sortedHeldKeys(held map[string]*heldClaim) []string {
	keys := make([]string, 0, len(held))
	for key := range held {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// joblessEligible reports whether the jobless release owns this claim. The
// success hold, a pending release, a pending Job deletion and an unanswered
// adopted running check each keep their own path.
func joblessEligible(held *heldClaim) bool {
	return !held.pendingJobDeletion &&
		!held.releasePending &&
		!held.needsRunningCheck &&
		held.holdUntil.Time().IsZero()
}

// releaseJoblessClaim releases one claim whose Job is gone, logging and
// counting the decision once. A failed DELETE keeps the claim with a pending
// release, which retryPendingReleases handles without counting again.
func (m *leaseManager) releaseJoblessClaim(
	ctx context.Context,
	key string,
	held *heldClaim,
) {
	m.mu.Lock()
	taskID := held.taskID
	since := held.joblessSince
	m.mu.Unlock()
	countClaim("jobless_released")
	glog.Warningf(
		"event=claim_jobless_released key=%s task=%s jobless_since=%s",
		key,
		taskID,
		since.Time().UTC().Format(stdtime.RFC3339),
	)
	m.releaseAfterRunningCheck(ctx, key, held)
}

// recheckRunning re-asks the Job running check of claims adopted with an
// unknown Job state. The fence already ran, so a near-expiry claim is gone.
func (m *leaseManager) recheckRunning(ctx context.Context) {
	for _, key := range m.heldKeys() {
		if ctx.Err() != nil {
			return
		}
		m.withKey(key, func(held *heldClaim) {
			m.mu.Lock()
			needs := held.needsRunningCheck
			taskID := held.taskID
			m.mu.Unlock()
			if !needs {
				return
			}
			checkCtx, cancel := m.requestContext(ctx)
			running, err := m.jobControl.IsJobRunning(checkCtx, taskID)
			cancel()
			if err != nil {
				countClaim("error")
				return
			}
			if running {
				m.mu.Lock()
				held.needsRunningCheck = false
				m.mu.Unlock()
				countClaim("adopted")
				return
			}
			m.releaseAfterRunningCheck(ctx, key, held)
		})
	}
}

// releaseAfterRunningCheck releases a claim whose Job is gone. Both refs of a
// pair are deleted; a non-409 failure on either keeps the whole pair pending
// release. The caller holds the claim's key lock.
func (m *leaseManager) releaseAfterRunningCheck(
	ctx context.Context,
	key string,
	held *heldClaim,
) {
	m.mu.Lock()
	taskID, token := held.taskID, held.leaseToken
	target := held.target
	secondKey, secondTarget, secondToken := held.secondKey, held.secondTarget, held.secondToken
	m.mu.Unlock()
	primaryResult, err := m.releaseRefWithDeadline(ctx, target, token)
	if err != nil {
		countClaim("error")
		m.mu.Lock()
		held.releasePending = true
		m.mu.Unlock()
		return
	}
	if secondKey == "" {
		m.mu.Lock()
		delete(m.held, key)
		m.mu.Unlock()
		countClaimRemoval(key, taskID, primaryResult, token)
		return
	}
	secondaryResult, err := m.releaseRefWithDeadline(ctx, secondTarget, secondToken)
	if err != nil {
		countClaim("error")
		m.mu.Lock()
		held.releasePending = true
		m.mu.Unlock()
		return
	}
	m.mu.Lock()
	delete(m.held, key)
	m.mu.Unlock()
	countClaimRemoval(
		key,
		taskID,
		pairRemovalResult(primaryResult, secondaryResult),
		token,
	)
}

// renewDueClaims renews every due claim, one key at a time. The clock is
// re-read before each claim, and each claim's fence is evaluated before it is
// renewed.
func (m *leaseManager) renewDueClaims(ctx context.Context) {
	for _, key := range m.heldKeys() {
		if ctx.Err() != nil {
			return
		}
		m.withKey(key, func(held *heldClaim) {
			now := m.currentDateTime.Now()
			m.mu.Lock()
			pending := held.pendingJobDeletion || held.releasePending
			renewNext := held.renewNextTick
			lastRenewAt := held.lastRenewAt
			m.mu.Unlock()
			if pending {
				return
			}
			if !renewNext && !renewDue(now, lastRenewAt) {
				return
			}
			m.evaluateFenceHeld(ctx, key, held, now)
			if _, still := m.getHeld(key); !still {
				return
			}
			m.renewClaim(ctx, held, now)
		})
	}
}

// renewClaim renews both refs of a held claim with one deadline and counts one
// outcome for the claim. A failed primary renew leaves the pair's effective
// expiry at its previous value even when the secondary write succeeds, so the
// fence never reads a lease the primary does not have. The caller holds the
// claim's key lock.
func (m *leaseManager) renewClaim(
	ctx context.Context,
	held *heldClaim,
	now libtime.DateTime,
) {
	m.mu.Lock()
	held.lastRenewAt = now
	held.renewNextTick = false
	taskID, token := held.taskID, held.leaseToken
	target := held.target
	spawnedAt := held.spawnedAt
	m.mu.Unlock()
	result := "renewed"

	reqCtx, cancel := m.requestContext(ctx)
	renewed, err := m.claimClient.Renew(
		reqCtx,
		target,
		m.cluster,
		token,
		claimantTaskID(target, taskID),
		spawnedAt,
		leaseSeconds(),
	)
	cancel()
	if err == nil {
		m.mu.Lock()
		held.leaseToken = renewed.LeaseToken
		held.leaseUntil = renewed.LeaseUntil
		m.mu.Unlock()
	} else {
		// A 409 (ErrLeaseLost) is not proof of a takeover on its own: a stale
		// token after a lost-response renew, or a git-rest conflict while the
		// claim still names this holder, both answer 409. The read-back decides
		// — adopt the listed lease when the claim is still ours, fence only
		// when it names another executor or is gone.
		var listed *Claim
		var ok bool
		result, listed, ok = m.renewReadBack(ctx, held, target, token)
		if !ok {
			return
		}
		if listed != nil && listed.LeaseToken != token {
			m.mu.Lock()
			held.leaseToken = listed.LeaseToken
			held.leaseUntil = listed.LeaseUntil
			m.mu.Unlock()
		}
	}

	m.mu.Lock()
	secondKey, secondTarget, secondToken := held.secondKey, held.secondTarget, held.secondToken
	spawnedAt = held.spawnedAt
	m.mu.Unlock()
	if secondKey == "" {
		countClaim(result)
		return
	}
	m.renewSecondClaim(ctx, held, taskID, secondTarget, secondToken, spawnedAt, result)
}

// renewSecondClaim renews the secondary ref of a pair and counts one outcome.
// The caller holds the claim's key lock.
func (m *leaseManager) renewSecondClaim(
	ctx context.Context,
	held *heldClaim,
	taskID string,
	secondTarget ClaimTarget,
	secondToken string,
	spawnedAt string,
	result string,
) {
	reqCtx, cancel := m.requestContext(ctx)
	secondRenewed, err := m.claimClient.Renew(
		reqCtx,
		secondTarget,
		m.cluster,
		secondToken,
		claimantTaskID(secondTarget, taskID),
		spawnedAt,
		leaseSeconds(),
	)
	cancel()
	switch {
	case err == nil:
		m.mu.Lock()
		held.secondToken = secondRenewed.LeaseToken
		m.mu.Unlock()
		countClaim(result)
	case errors.Is(err, ErrLeaseLost):
		// The same stale-holder 409 the primary path handles: re-read the
		// secondary before fencing the pair, so a conflict that still names
		// this holder keeps the Job and only a real takeover drops it.
		secondResult, listed, ok := m.renewReadBack(
			ctx, held, secondTarget, secondToken,
		)
		if !ok {
			return
		}
		if listed != nil && listed.LeaseToken != secondToken {
			m.mu.Lock()
			held.secondToken = listed.LeaseToken
			m.mu.Unlock()
		}
		if secondResult == "renew_failed" {
			m.mu.Lock()
			held.renewNextTick = true
			m.mu.Unlock()
			countClaim("renew_failed")
			return
		}
		countClaim(result)
	default:
		m.mu.Lock()
		held.renewNextTick = true
		m.mu.Unlock()
		// countClaim mirrors renew_failed into executor_spawn_claim_total as the
		// lapsed/renew class, so this path needs no increment of its own.
		countClaim("renew_failed")
	}
}

// claimLost deletes the Job and drops the claim without contacting the API: a
// lost lease is already gone, so releasing it would only be refused. The caller
// holds the claim's key lock.
func (m *leaseManager) claimLost(ctx context.Context, key string, held *heldClaim) {
	m.mu.Lock()
	taskID, token := held.taskID, held.leaseToken
	m.mu.Unlock()
	countClaimRemoval(key, taskID, "claim_lost", token)
	if err := m.jobControl.DeleteJob(ctx, taskID); err != nil {
		countClaim("error")
		m.mu.Lock()
		held.pendingJobDeletion = true
		held.pendingDeletionPath = "lost"
		m.mu.Unlock()
		return
	}
	m.noteRunFailure(taskID, RunFailureReasonClaimLost)
	m.mu.Lock()
	delete(m.held, key)
	m.mu.Unlock()
}

// renewReadBack decides a failed renew of target from a fresh read, after
// re-running the fence. It returns the result label the caller must count, the
// listed claim when the read succeeded and names this holder (so the caller can
// adopt its token and, for the primary, its lease), and whether the claim is
// still held. On a read that shows another holder or no claim, it drops the
// claim and deletes the Job. The caller holds the claim's key lock.
func (m *leaseManager) renewReadBack(
	ctx context.Context,
	held *heldClaim,
	target ClaimTarget,
	token string,
) (string, *Claim, bool) {
	key := held.key
	m.evaluateFenceHeld(ctx, key, held, m.currentDateTime.Now())
	if _, ok := m.getHeld(key); !ok {
		return "", nil, false
	}
	reqCtx, cancel := m.requestContext(ctx)
	listed, err := m.readBack(reqCtx, target)
	cancel()
	switch {
	case err != nil:
		return "renew_failed", nil, true
	case m.heldByUs(listed) && listed.LeaseToken == token:
		// The token is unchanged, so the renew did not land: this is one failed
		// interval, not a recovery. Adopting the listed lease here would report a
		// renewal that never happened.
		return "renew_failed", listed, true
	case m.heldByUs(listed):
		return "recovered", listed, true
	default:
		m.claimLost(ctx, key, held)
		return "", nil, false
	}
}

// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"context"
	stderrors "errors"
	"sort"

	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// Recover re-adopts, releases or fences the claims this cluster held before a
// restart.
//
// The first call lists the claims this holder owns, rather than reading key by
// key, and never acquires: a claim it adopts is adopted exactly as listed, with
// the lease token the listing returned. That token is the whole reason this
// works — the typed API can only renew or release a claim it holds a token for,
// and a restarted process has none of its own. Acquiring instead would be
// refused, because the server answers 409 to a live claim regardless of who
// asks.
//
// A call that follows a failed one walks ONLY the claims whose re-read failed
// last time (the pending set) and does no initial List: during a claim-store
// stall each full listing times out, so retrying the whole set multiplied the
// load that caused the stall. Each claim is re-read with the single-ref Read
// (falling back to the listing only for an unreadable lease) and the walk's
// end rules leave the pending set when the claim is gone, changed by a peer
// (taken over), already held by this process, handled (adopted, released,
// fenced, or its Job is gone), or its lease lapsed past TakeoverGrace — where
// this cluster's still-running Job is fenced first — see
// settleExpiredRecoveryPending.
func (m *leaseManager) Recover(ctx context.Context) error {
	claims, retry := m.recoveryPendingClaims()
	if !retry {
		listed, err := m.claimClient.List(ctx, m.cluster)
		if err != nil {
			countClaim("error")
			return err
		}
		claims = listed
	} else {
		claims = m.settleExpiredRecoveryPending(ctx, claims)
		glog.V(2).Infof("event=claim_recovery_pending_retry pending=%d", len(claims))
	}
	byTask := map[string][]Claim{}
	for _, listed := range claims {
		// The listing is already scoped to this holder and already excludes
		// anything that is not an addressable claim, so there is no streak-prefix
		// skip and no cluster filter here: the server does both, and repeating
		// them would only hide a claim the server does return.
		byTask[listed.TaskID] = append(byTask[listed.TaskID], listed)
	}
	taskIDs := make([]string, 0, len(byTask))
	for taskID := range byTask {
		taskIDs = append(taskIDs, taskID)
	}
	sort.Strings(taskIDs)
	var firstErr error
	var failed []Claim
	for _, taskID := range taskIDs {
		failedHere, err := m.recoverTaskGroup(ctx, byTask[taskID])
		if err != nil && firstErr == nil {
			firstErr = err
		}
		failed = append(failed, failedHere...)
	}
	m.setRecoveryPending(failed)
	m.flushRunFailures(ctx)
	return firstErr
}

// recoveryPendingClaims returns the claims a previous Recover call left
// pending, and whether there are any. A pending set is walked without a fresh
// listing; an empty one means the next Recover starts from List.
func (m *leaseManager) recoveryPendingClaims() ([]Claim, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.recoveryPending) == 0 {
		return nil, false
	}
	out := make([]Claim, len(m.recoveryPending))
	copy(out, m.recoveryPending)
	return out, true
}

// setRecoveryPending stores the claims whose re-read failed in this attempt so
// the next attempt walks only them. Claims handled here (adopted, fenced,
// released, already held, changed by a peer, or gone) are simply not in the
// slice.
func (m *leaseManager) setRecoveryPending(claims []Claim) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recoveryPending = claims
}

// settleExpiredRecoveryPending ends the retry for a pending claim whose lease
// has already lapsed past TakeoverGrace, and stops this cluster's Job for it
// before letting it go. The recovery end rule: from lease_until + TakeoverGrace
// on the protocol lets another cluster take the claim over
// (docs/claim-lease-protocol.md § Takeover), so the claim is no longer this
// cluster's to adopt; but the protocol orders the fence before any takeover —
// fence at lease_until − 70 s, earliest takeover at lease_until + 120 s, 190 s
// between them (§ Fence, § Mixed-version rollout) — so a Job of this cluster
// that is still running must be stopped, not left running beside a peer's run.
// That holds even when the claim store is unreachable for everybody: the fence
// is this cluster's local k8s action, not a store write, and a fence that lands
// late still closes the double-run window as early as it can. Job gone: drop.
// Job still running: fence it the way recoverFenceGroup does (DeleteJob,
// run-failure record, best-effort release); a failed Job delete enters pending
// deletion in the held set, which the tick retries every 10 s. A failed Job
// check keeps the claim pending for the fence only. It is not applied to the
// first listing: a claim already fence-due at startup goes through
// recoverFenceGroup, as it always was.
func (m *leaseManager) settleExpiredRecoveryPending(ctx context.Context, claims []Claim) []Claim {
	now := m.currentDateTime.Now()
	kept := make([]Claim, 0, len(claims))
	for _, listed := range claims {
		if !now.Time().After(listed.LeaseUntil.Add(TakeoverGrace).Time()) {
			kept = append(kept, listed)
			continue
		}
		if !m.settleExpiredPendingClaim(ctx, listed) {
			kept = append(kept, listed)
		}
	}
	return kept
}

// settleExpiredPendingClaim stops or releases the Job of one pending claim
// whose lease lapsed past TakeoverGrace and reports whether the retry may end
// for it. It returns false only when the Job check failed: the claim stays
// pending for the fence only.
//
// It runs under the claim's key lock, like every other path that acts on a
// claim, and applies the same two guards as recoverGroup before touching the
// Job: a claim this process holds now is a NEW run's claim (it was re-acquired
// after TakeoverGrace) and is left alone; and the claim is re-read and must
// still carry the snapshot's lease token — the run id of the snapshot. When the
// claim changed or is gone (a peer took it over, or it was released), the
// snapshot's run is over as far as the claim protocol goes, but this cluster's
// Job from before the restart may still be running and nothing else stops it:
// the lost-claim Job delete runs only for a claim this process holds
// (claimLost, lease_manager_tick.go, reached only from renewReadBack over
// m.heldKeys), and the sweeper only publishes a failure. So the own Job is
// stopped here — only the Job, never the claim the peer now holds. Only when
// the re-read itself fails (the store is unreachable) does the fence proceed
// on the snapshot's token: the held check already proved the claim is not this
// process's, and the protocol orders the fence before any takeover.
func (m *leaseManager) settleExpiredPendingClaim(ctx context.Context, listed Claim) bool {
	key := claimKeyOf(listed)
	unlock := m.keyLocks.lock(key)
	defer unlock()
	if _, held := m.findHeld(key); held {
		glog.Infof(
			"event=claim_recovery_pending_dropped key=%s task=%s reason=held: the claim is held by this process now, its Job belongs to the new run",
			key,
			listed.TaskID,
		)
		return true
	}
	unchanged, err := m.claimsUnchanged(ctx, listed, nil)
	if err == nil && !unchanged {
		glog.Infof(
			"event=claim_recovery_pending_stale key=%s task=%s: the claim changed or is gone since the listing, stopping the own Job of the snapshot's run",
			key,
			listed.TaskID,
		)
		return m.stopStaleOwnJob(ctx, key, listed)
	}
	if err != nil {
		glog.V(2).Infof(
			"claim recovery: lapsed pending claim re-read failed key=%s task=%s error=%v; fencing the own Job on the snapshot's lease token",
			key,
			listed.TaskID,
			err,
		)
	}
	return m.fenceOrReleaseExpiredPending(ctx, key, listed)
}

// stopStaleOwnJob stops this cluster's Job of a lapsed pending claim whose
// claim changed or is gone since the listing (a peer took it over, or it was
// released). It deletes only the Job — never the claim ref, which the peer may
// now hold — records the run as fenced, and drops the claim from the pending
// set. A finished Job is simply dropped; a failed Job check keeps the claim
// pending to retry the check.
func (m *leaseManager) stopStaleOwnJob(ctx context.Context, key string, listed Claim) bool {
	running, err := m.jobControl.IsJobRunning(ctx, listed.TaskID)
	if err != nil {
		countClaim("error")
		glog.Warningf(
			"event=claim_recovery_pending_kept key=%s task=%s: the claim changed and the Job check failed: %v",
			key,
			listed.TaskID,
			err,
		)
		return false
	}
	if !running {
		glog.Infof(
			"event=claim_recovery_pending_dropped key=%s task=%s reason=stale_job_gone: the claim changed and the own Job is gone",
			key,
			listed.TaskID,
		)
		return true
	}
	if delErr := m.jobControl.DeleteJob(ctx, listed.TaskID); delErr != nil {
		countClaim("error")
		countClaimFencePending(key, listed.TaskID)
		m.mu.Lock()
		m.held[key] = &heldClaim{
			key:                 key,
			target:              targetFor(listed),
			taskID:              listed.TaskID,
			leaseToken:          listed.LeaseToken,
			leaseUntil:          listed.LeaseUntil,
			pendingJobDeletion:  true,
			pendingDeletionPath: "fence",
		}
		m.mu.Unlock()
		glog.Infof(
			"event=claim_recovery_pending_dropped key=%s task=%s reason=stale_fence_pending: the claim changed and the own Job delete failed; the tick retries it",
			key,
			listed.TaskID,
		)
		return true
	}
	m.noteRunFailure(listed.TaskID, RunFailureReasonFenced)
	countClaimRemoval(key, listed.TaskID, "fenced", listed.LeaseToken)
	glog.Infof(
		"event=claim_recovery_pending_dropped key=%s task=%s reason=stale_job_stopped: the claim changed and the own Job was stopped",
		key,
		listed.TaskID,
	)
	return true
}

// fenceOrReleaseExpiredPending stops the own Job of a lapsed pending claim when
// it is still running, or releases the ref when the Job is gone. It returns
// false only when the Job check failed: the claim stays pending for the fence
// only.
func (m *leaseManager) fenceOrReleaseExpiredPending(
	ctx context.Context,
	key string,
	listed Claim,
) bool {
	running, err := m.jobControl.IsJobRunning(ctx, listed.TaskID)
	if err != nil {
		countClaim("error")
		glog.Warningf(
			"event=claim_recovery_pending_kept key=%s task=%s: the lease lapsed past the takeover grace and the Job check failed: %v",
			key,
			listed.TaskID,
			err,
		)
		return false
	}
	if !running {
		m.bestEffortRelease(ctx, &heldClaim{
			key:        key,
			target:     targetFor(listed),
			taskID:     listed.TaskID,
			leaseToken: listed.LeaseToken,
		})
		countClaimRemoval(key, listed.TaskID, "released", listed.LeaseToken)
		glog.Infof(
			"event=claim_recovery_pending_dropped key=%s task=%s reason=job_gone: the lease lapsed past the takeover grace and the Job is gone",
			key,
			listed.TaskID,
		)
		return true
	}
	if delErr := m.jobControl.DeleteJob(ctx, listed.TaskID); delErr != nil {
		countClaim("error")
		countClaimFencePending(key, listed.TaskID)
		m.mu.Lock()
		m.held[key] = &heldClaim{
			key:                 key,
			target:              targetFor(listed),
			taskID:              listed.TaskID,
			leaseToken:          listed.LeaseToken,
			leaseUntil:          listed.LeaseUntil,
			pendingJobDeletion:  true,
			pendingDeletionPath: "fence",
		}
		m.mu.Unlock()
		glog.Infof(
			"event=claim_recovery_pending_dropped key=%s task=%s reason=fence_pending: the lease lapsed past the takeover grace; the running Job delete failed and the tick retries it",
			key,
			listed.TaskID,
		)
		return true
	}
	m.noteRunFailure(listed.TaskID, RunFailureReasonFenced)
	m.bestEffortRelease(ctx, &heldClaim{
		key:        key,
		target:     targetFor(listed),
		taskID:     listed.TaskID,
		leaseToken: listed.LeaseToken,
	})
	countClaimRemoval(key, listed.TaskID, "fenced", listed.LeaseToken)
	glog.Infof(
		"event=claim_recovery_pending_dropped key=%s task=%s reason=fenced: the lease lapsed past the takeover grace and the running Job was stopped",
		key,
		listed.TaskID,
	)
	return true
}

// recoverTaskGroup splits one task's listed claims into groups. A repository
// claim and a per-PR claim form one pair; any other combination is processed as
// separate single claims in sorted key order. It returns the claims whose
// recovery failed so the caller can retry only those, plus the first error.
func (m *leaseManager) recoverTaskGroup(ctx context.Context, claims []Claim) ([]Claim, error) {
	if len(claims) == 2 {
		var repoClaim, prClaim *Claim
		for i := range claims {
			switch claims[i].Scope {
			case "repo":
				repoClaim = &claims[i]
			case "pr":
				prClaim = &claims[i]
			}
		}
		if repoClaim != nil && prClaim != nil {
			if err := m.recoverGroup(ctx, *repoClaim, prClaim); err != nil {
				return []Claim{*repoClaim, *prClaim}, err
			}
			return nil, nil
		}
	}
	sorted := make([]Claim, len(claims))
	copy(sorted, claims)
	sort.Slice(sorted, func(i, j int) bool {
		return claimKeyOf(sorted[i]) < claimKeyOf(sorted[j])
	})
	var firstErr error
	var failed []Claim
	for i := range sorted {
		if err := m.recoverGroup(ctx, sorted[i], nil); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			failed = append(failed, sorted[i])
		}
	}
	return failed, firstErr
}

// recoverGroup applies the restart rule to one claim, which is either a single
// listed claim or the repository/per-PR pair. It holds the keys' locks for the
// group, so recovery of one claim never races an operation on it.
func (m *leaseManager) recoverGroup(ctx context.Context, primary Claim, secondary *Claim) error {
	unlock := m.keyLocks.lock(claimKeyOf(primary), secondKeyOf(secondary))
	defer unlock()
	if key, held := m.recoverHeldKey(primary, secondary); held {
		glog.V(2).Infof("event=claim_recovery_skipped key=%s task=%s", key, primary.TaskID)
		return nil
	}
	now := m.currentDateTime.Now()
	leaseUntil := recoveredLeaseUntil(now, primary)
	if secondary != nil {
		if secondaryLease := recoveredLeaseUntil(now, *secondary); secondaryLease.Before(
			leaseUntil,
		) {
			leaseUntil = secondaryLease
		}
	}
	if fenceDue(now, leaseUntil) {
		return m.recoverFenceGroup(ctx, primary, secondary, leaseUntil)
	}
	return m.recoverAdoptGroup(ctx, primary, secondary, leaseUntil, now)
}

// recoveredLeaseUntil is the lease a recovered claim is judged by. A lease that
// cannot be read is treated as already past, so the claim is fenced rather than
// adopted: adopting it would mean renewing a lease whose length nobody knows,
// and dropping it would leave a claim nothing can ever release.
func recoveredLeaseUntil(now libtime.DateTime, listed Claim) libtime.DateTime {
	if listed.LeaseUnreadable {
		countClaim("error")
		glog.Warningf(
			"claim recovery: unparseable lease_until key=%s task=%s",
			claimKeyOf(listed),
			listed.TaskID,
		)
		return now.Add(-LeaseDuration)
	}
	return listed.LeaseUntil
}

// claimKeyOf rebuilds the claim key from a listed claim. It is the inverse of
// the server's key parse and mirrors claimScopeFromKey: scope and id are exactly
// the two components the key was built from.
func claimKeyOf(claim Claim) string {
	return "claims/" + claim.Scope + "/" + claim.ID
}

// recoverFenceGroup stops the Job of a claim too close to its lease end and
// drops both refs. A failed Job deletion leaves the whole claim in pending
// deletion.
//
// The listed claim is a snapshot: Recover reads the listing once and walks it
// claim by claim, and on a long listing that walk takes tens of minutes. A
// claim this executor took for a new Job in the meantime still appears in the
// old listing with its old lease, and deleting that Job would kill a run that
// has just started. So each claim is read again just before recovery acts on
// it, and a claim that changed — gone, or carrying a different lease token — is
// left alone.
//
// A failed re-read is returned, not swallowed: Recover returns it so
// RecoverAtStartup retries the whole recovery, because a claim left unfenced
// after a transient read error keeps its Job running unclaimed.
func (m *leaseManager) recoverFenceGroup(
	ctx context.Context,
	primary Claim,
	secondary *Claim,
	leaseUntil libtime.DateTime,
) error {
	unchanged, err := m.claimsUnchanged(ctx, primary, secondary)
	if err != nil {
		return err
	}
	if !unchanged {
		return nil
	}
	key := claimKeyOf(primary)
	running, runErr := m.jobControl.IsJobRunning(ctx, primary.TaskID)
	if runErr != nil {
		countClaim("error")
	}
	if running || runErr != nil {
		if err := m.jobControl.DeleteJob(ctx, primary.TaskID); err != nil {
			countClaim("error")
			countClaimFencePending(key, primary.TaskID)
			held := &heldClaim{
				key:                 key,
				target:              targetFor(primary),
				taskID:              primary.TaskID,
				leaseToken:          primary.LeaseToken,
				leaseUntil:          leaseUntil,
				pendingJobDeletion:  true,
				pendingDeletionPath: "fence",
			}
			if secondary != nil {
				held.secondKey = claimKeyOf(*secondary)
				held.secondTarget = targetFor(*secondary)
				held.secondToken = secondary.LeaseToken
			}
			m.mu.Lock()
			m.held[key] = held
			m.mu.Unlock()
			return nil
		}
		m.noteRunFailure(primary.TaskID, RunFailureReasonFenced)
	}
	m.bestEffortRelease(ctx, &heldClaim{
		key:          key,
		target:       targetFor(primary),
		taskID:       primary.TaskID,
		leaseToken:   primary.LeaseToken,
		secondKey:    secondKeyOf(secondary),
		secondTarget: secondTargetOf(secondary),
		secondToken:  secondTokenOf(secondary),
	})
	countClaimRemoval(key, primary.TaskID, "fenced", primary.LeaseToken)
	return nil
}

// claimsUnchanged reports whether the listed claims a recovery walk is about to
// act on are still the ones the listing showed: present, and with the same
// lease token. A claim that is gone or carries a different token has been
// replaced since the listing — by this executor for a new Job, or by a peer —
// and recovery must leave it alone.
//
// A read error is returned, not treated as changed: acting on a claim whose
// current state could not be read is exactly what this guard exists to stop,
// and swallowing the error would leave the claim unfenced after a transient
// read failure because Recover would still return nil and nothing would retry.
func (m *leaseManager) claimsUnchanged(
	ctx context.Context,
	primary Claim,
	secondary *Claim,
) (bool, error) {
	unchanged, err := m.claimUnchanged(ctx, primary)
	if err != nil || !unchanged {
		return unchanged, err
	}
	if secondary != nil {
		return m.claimUnchanged(ctx, *secondary)
	}
	return true, nil
}

// claimUnchanged reads one listed claim again and reports whether it still
// carries the lease token the listing showed.
//
// The re-read is the single-ref Read, not a listing: during a claim-store stall
// every full listing times out, and one listing per claim per attempt is what
// made a recovery retry cost N+1 listings and hammer the store (measured on
// nuke dev 2026-12-24: openclaw's attempts issued one 10 s listing per claim).
// Read refuses a claim whose lease_until cannot be parsed, while the listing
// returns it as LeaseUnreadable — the same view the recovery listing came from,
// and a LeaseUnreadable claim must still be fenceable — so only that refusal
// falls back to lookupClaim's non-strict listing.
func (m *leaseManager) claimUnchanged(ctx context.Context, listed Claim) (bool, error) {
	current, err := m.readRecoveryClaim(ctx, listed)
	if err != nil {
		countClaim("error")
		glog.V(2).Infof(
			"claim recovery: re-read failed key=%s task=%s error=%v",
			claimKeyOf(listed),
			listed.TaskID,
			err,
		)
		return false, errors.Wrapf(ctx, err, "re-read claim %s", claimKeyOf(listed))
	}
	if current == nil || current.LeaseToken != listed.LeaseToken {
		glog.V(2).Infof(
			"event=claim_recovery_skipped key=%s task=%s: the claim changed since the listing, leaving it alone",
			claimKeyOf(listed),
			listed.TaskID,
		)
		return false, nil
	}
	return true, nil
}

// readRecoveryClaim reads one listed claim again for the recovery guard,
// preferring the single-ref Read and falling back to the listing only when the
// stored lease_until cannot be parsed (ErrLeaseUnreadable), the one case Read
// refuses and the listing can still represent. A free claim is (nil, nil): it
// was released or taken over and is left alone. Any other error is returned so
// the claim stays pending and is retried.
func (m *leaseManager) readRecoveryClaim(ctx context.Context, listed Claim) (*Claim, error) {
	target := targetFor(listed)
	current, err := m.claimClient.Read(ctx, target)
	if err == nil {
		return current, nil
	}
	if stderrors.Is(err, ErrClaimFree) {
		return nil, nil
	}
	if stderrors.Is(err, ErrLeaseUnreadable) {
		return m.lookupClaim(ctx, m.cluster, target)
	}
	return nil, err
}

// targetFor rebuilds the typed address of a listed claim. A claim the listing
// returned is by construction one of the three shapes, so an unparseable key
// here is a programming error rather than a runtime condition — it falls back
// to the zero target, which every call path then refuses locally.
func targetFor(claim Claim) ClaimTarget {
	target, ok := TargetFromKey(claimKeyOf(claim))
	if !ok {
		return ClaimTarget{}
	}
	return target
}

func secondKeyOf(claim *Claim) string {
	if claim == nil {
		return ""
	}
	return claimKeyOf(*claim)
}

func secondTargetOf(claim *Claim) ClaimTarget {
	if claim == nil {
		return ClaimTarget{}
	}
	return targetFor(*claim)
}

func secondTokenOf(claim *Claim) string {
	if claim == nil {
		return ""
	}
	return claim.LeaseToken
}

// recoverAdoptGroup holds, releases or re-checks the claim of a Job that may
// still be running. A single-ref claim is adopted exactly as listed; a pair
// recovered from an earlier release is adopted as a pair.
//
// Like the fence branch, it reads each claim again before acting on it: the
// listing is a snapshot, and a claim this executor took for a new Job in the
// meantime must not be adopted with its old token or released. A failed re-read
// is returned so RecoverAtStartup retries the recovery.
func (m *leaseManager) recoverAdoptGroup(
	ctx context.Context,
	primary Claim,
	secondary *Claim,
	leaseUntil libtime.DateTime,
	now libtime.DateTime,
) error {
	unchanged, err := m.claimsUnchanged(ctx, primary, secondary)
	if err != nil {
		return err
	}
	if !unchanged {
		return nil
	}
	running, runErr := m.jobControl.IsJobRunning(ctx, primary.TaskID)
	if runErr != nil {
		countClaim("error")
		if secondary == nil {
			m.repairOrAdoptSingle(primary, leaseUntil, now, true)
			return nil
		}
		m.storeRecoveredPair(primary, *secondary, leaseUntil, now, true)
		return nil
	}
	if running {
		if secondary == nil {
			m.repairOrAdoptSingle(primary, leaseUntil, now, false)
			return nil
		}
		m.storeRecoveredPair(primary, *secondary, leaseUntil, now, false)
		countClaim("adopted")
		return nil
	}
	key := claimKeyOf(primary)
	primaryResult, err := m.releaseRef(ctx, targetFor(primary), primary.LeaseToken)
	if err != nil {
		countClaim("error")
		return nil
	}
	result := primaryResult
	if secondary != nil {
		secondaryResult, secondaryErr := m.releaseRef(
			ctx,
			targetFor(*secondary),
			secondary.LeaseToken,
		)
		if secondaryErr != nil {
			countClaim("error")
			return nil
		}
		result = pairRemovalResult(primaryResult, secondaryResult)
	}
	countClaimRemoval(key, primary.TaskID, result, primary.LeaseToken)
	return nil
}

// storeRecoveredPair records both refs of an adopted claim.
func (m *leaseManager) storeRecoveredPair(
	primary Claim,
	secondary Claim,
	leaseUntil libtime.DateTime,
	now libtime.DateTime,
	needsRunningCheck bool,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.held[claimKeyOf(primary)] = &heldClaim{
		key:               claimKeyOf(primary),
		target:            targetFor(primary),
		taskID:            primary.TaskID,
		leaseToken:        primary.LeaseToken,
		leaseUntil:        leaseUntil,
		secondKey:         claimKeyOf(secondary),
		secondTarget:      targetFor(secondary),
		secondToken:       secondary.LeaseToken,
		lastRenewAt:       now,
		renewNextTick:     true,
		needsRunningCheck: needsRunningCheck,
		// Re-adopted from the listing so the first tick's renew carries the marker
		// forward instead of erasing the only record that this Job was started.
		spawnedAt: primary.SpawnedAt,
	}
}

// repairOrAdoptSingle adopts a single listed claim into the held set. Every
// claim is a single ref, so the claim is adopted exactly as listed: no partner
// key is derived or written. A per-PR claim is therefore never paired with its
// per-repository key, which is what used to make every review of one repository
// serialise behind a shared claim.
func (m *leaseManager) repairOrAdoptSingle(
	primary Claim,
	leaseUntil libtime.DateTime,
	now libtime.DateTime,
	needsRunningCheck bool,
) {
	key := claimKeyOf(primary)
	m.mu.Lock()
	m.held[key] = &heldClaim{
		key:               key,
		target:            targetFor(primary),
		taskID:            primary.TaskID,
		leaseToken:        primary.LeaseToken,
		leaseUntil:        leaseUntil,
		lastRenewAt:       now,
		renewNextTick:     true,
		needsRunningCheck: needsRunningCheck,
		// Re-adopted from the listing, so the first tick does not erase it.
		spawnedAt: primary.SpawnedAt,
	}
	m.mu.Unlock()
	if !needsRunningCheck {
		countClaim("adopted")
	}
}

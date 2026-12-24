// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"context"
	stderrors "errors"
	"sort"
	"sync"
	stdtime "time"

	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"

	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

const (
	// LeaseDuration is how long a claim stays valid without a renew.
	//
	// 1200 s with FenceMargin 60 s and FenceLead 10 s leaves a holder 1130 s
	// (18 min 50 s) after its last successful renewal before the fence fires,
	// so a healthy Job survives a multi-minute git-rest outage — the measured
	// 2026-12-23 incident fenced a healthy prototype run after ~4 min — and
	// still stops well before any taker may take the claim over.
	LeaseDuration = 1200 * libtime.Second
	// TickInterval is how often the lease loop ticks.
	TickInterval = 10 * libtime.Second
	// RenewInterval is how often a held claim is renewed. 120 s under the
	// 1200 s lease keeps the worst case — an outage starting just before a due
	// renewal — at 1130 s − 120 s = 1010 s (16 min 50 s) of failed renewals
	// before the fence fires, above the 15-minute target, while cutting the
	// steady-state renewal write load to 30 per hour per held claim (from 60).
	RenewInterval = 120 * libtime.Second
	// FenceMargin is how long before the lease end the holder stops its Job.
	FenceMargin = 60 * libtime.Second
	// FenceLead is how much earlier than fenceAt a tick fences, so a 10 s tick
	// lands at or before fenceAt.
	FenceLead = 10 * libtime.Second
	// TakeoverGrace is how long after the lease end a takeover is allowed.
	//
	// It is applied to the holder-written lease_until, never to this binary's
	// LeaseDuration, so a mixed-version fleet (a cluster still on the old
	// constants) takes a claim over only after the holder's own lease plus the
	// taker's grace. 120 s leaves 190 s between a new holder's fence point
	// (lease_until - 70 s) and the earliest takeover, and 100 s even for a
	// taker still on the old 30 s grace.
	TakeoverGrace = 120 * libtime.Second
	// JoblessGrace is how long a held claim's Job must be continuously absent
	// before the lease loop releases the claim.
	JoblessGrace = 300 * libtime.Second
	// JoblessCheckInterval is how often the lease loop asks JobControl whether a
	// held claim's Job is still running.
	JoblessCheckInterval = 60 * libtime.Second
)

// The reasons a run stopped without a result is recorded with. They are part of
// the closed ZombieReason vocabulary in pkg/zombie_reason.go, so the failure
// section and the re-drive reason store both name the cause.
const (
	// RunFailureReasonFenced is the reason a run stopped because its claim was
	// fenced after the lease could not be renewed.
	RunFailureReasonFenced = "claim_fenced"
	// RunFailureReasonClaimLost is the reason a run stopped because its claim
	// was taken over by another holder or vanished.
	RunFailureReasonClaimLost = "claim_lost"
	// RunFailureRetryBasePause is the pause before the first retry of a
	// run-failure recording that did not land.
	RunFailureRetryBasePause = 10 * libtime.Second
	// RunFailureRetryMaxPause caps the growing pause between run-failure
	// retries. A store outage is retried for as long as it lasts, but not on
	// every tick: the pause doubles per failed attempt up to this cap.
	RunFailureRetryMaxPause = 10 * libtime.Minute
)

// RunFailureRecorder is told that a run for taskID was stopped without a
// result: the lease manager deleted its Job because the claim was fenced or
// lost. The recorder records the run as failed for that run — superseding any
// older success record — so the older success cannot be republished as this
// run's result. It returns an error when the record did not land; the lease
// manager retries it with a growing pause until it succeeds, because the store
// that failed is often the same one whose outage caused the fence.
//
//counterfeiter:generate -o ../../mocks/run_failure_recorder.go --fake-name FakeRunFailureRecorder . RunFailureRecorder
type RunFailureRecorder interface {
	RecordRunFailure(ctx context.Context, taskID string, reason string) error
}

// pendingRunFailure is one run-failure notification waiting to be handed to the
// recorder.
type pendingRunFailure struct {
	taskID string
	reason string
	// attempts is how many times the recorder has been asked for this
	// notification and failed. It drives the growing pause between retries.
	attempts int
	// nextAttemptAt is the earliest instant the recorder is asked again. The zero
	// value means now: a fresh notification is attempted on the next flush.
	nextAttemptAt libtime.DateTime
}

// runFailureRetryPause returns the pause after attempts failed recordings: the
// base pause doubled per attempt, capped at RunFailureRetryMaxPause.
func runFailureRetryPause(attempts int) libtime.Duration {
	pause := RunFailureRetryBasePause
	for i := 1; i < attempts; i++ {
		if pause >= RunFailureRetryMaxPause {
			return RunFailureRetryMaxPause
		}
		pause *= 2
	}
	if pause > RunFailureRetryMaxPause {
		return RunFailureRetryMaxPause
	}
	return pause
}

// ErrLeaseNotExpired is returned by Takeover when the listed claim is still
// inside its lease or its lease_until cannot be parsed as RFC3339.
var ErrLeaseNotExpired = stderrors.New("lease not expired")

// leaseSeconds is the TTL every acquire and renew asks for, in the whole
// seconds the typed API speaks. Deriving it from LeaseDuration keeps one
// constant as the source of the lease length instead of two that can drift.
func leaseSeconds() int {
	return int(LeaseDuration.Duration() / stdtime.Second)
}

// claimantTaskID is the task id a claim write carries.
//
// The two halves are not symmetric and the server enforces only one: a
// repository or per-PR claim REQUIRES the claiming run's task id (400
// missing_task_id without it), while a task claim must carry none because the
// server derives the task id from the address it was given. Returning the wrong
// side here is refused locally by claimantTaskIDError rather than surfacing as a
// 400 from the server.
func claimantTaskID(target ClaimTarget, taskID string) string {
	if target.TaskID != "" {
		return ""
	}
	return taskID
}

// HeldClaim is the manager's view of a claim it holds.
type HeldClaim struct {
	Key        string
	TaskID     string
	LeaseToken string
	LeaseUntil libtime.DateTime
}

// TakeoverResult is returned by Takeover. PreviousTaskID is the task id of the
// expired claim that was replaced, or "" when the key was absent and a create
// was used instead.
//
// PreviousSpawnedAt is the displaced claim's spawn marker, or "" when it carried
// none. It is the evidence the park guard reads: a non-empty value proves the
// previous holder created a Job, which the peer's own vault copy may not have
// absorbed yet. Empty means the displaced claim proves nothing either way, so
// the caller falls back to its other evidence.
type TakeoverResult struct {
	Key               string
	TaskID            string
	LeaseToken        string
	LeaseUntil        libtime.DateTime
	PreviousTaskID    string
	PreviousSpawnedAt string
}

// LeaseManager owns this executor's claims for one cluster name.
type LeaseManager interface {
	Claim(ctx context.Context, key string, taskID string) (*HeldClaim, error)
	// ClaimPair creates both refs of a claim. The primary is written first; the
	// secondary is written only when it is non-empty. The claim is held only
	// when every write succeeded, or when a failed primary write was read back
	// as this manager's own. A secondary conflict releases the primary and
	// returns ErrLeaseConflict.
	ClaimPair(
		ctx context.Context,
		primary string,
		secondary string,
		taskID string,
	) (*HeldClaim, error)
	Release(ctx context.Context, key string) error
	// MarkSpawned records that this holder created the claim's Job, by renewing
	// the held claim with a spawned_at marker. It is called after the Job exists,
	// never at acquisition: the marker is what tells a later takeover that the
	// previous holder actually ran the task. A key this manager does not hold is a
	// no-op, so a mark racing a release is not an error; a failed write is
	// returned and the caller may ignore it, because losing the marker degrades
	// the peer's evidence but must never fail the spawn.
	MarkSpawned(ctx context.Context, key string) error
	// ReleaseAfterSuccess releases the claim like Release, but not before
	// SuccessGracePeriod has elapsed since completedAt. Until then the claim
	// stays held and keeps being renewed, so a peer cluster's Claim gets a 409
	// instead of a task another cluster has already run.
	ReleaseAfterSuccess(ctx context.Context, key string, completedAt libtime.DateTime) error
	Takeover(ctx context.Context, key string, taskID string) (*TakeoverResult, error)
	// TakeoverPair is Takeover over both refs of a claim. An empty secondary
	// behaves exactly like Takeover.
	TakeoverPair(
		ctx context.Context,
		primary string,
		secondary string,
		taskID string,
	) (*TakeoverResult, error)
	Tick(ctx context.Context) error
	Run(ctx context.Context) error
	Recover(ctx context.Context) error
	// HeldClaims returns a snapshot sorted by Key. Claims in pending Job
	// deletion or pending release are included: they are still held until the
	// pending action completes or the fence drops them.
	HeldClaims() []HeldClaim
	// AuditMismatch compares the claims this manager holds with the given set of
	// running Job task ids. It adds 1 to executor_claim_mismatch_total for every
	// running Job with no held claim and for every held claim with no running
	// Job, and logs which case each was. A task present in both is not counted.
	AuditMismatch(ctx context.Context, runningTaskIDs map[string]bool)
}

// NewLeaseManager constructs a LeaseManager. An empty cluster is an error, and
// so is a nil client: the typed claim client is the only way this manager
// reaches a claim, so a nil one is a construction failure rather than a
// degraded mode that silently holds nothing.
//
// waiter is used only by Run; tests pass libtime.NewWaiterDuration() or the
// counterfeiter fake. An optional recorder receives a run-failure notification
// when a fence or lost claim deletes a Job; the manager retries a failed
// recording on every later tick until it lands.
func NewLeaseManager(
	cluster string,
	claimClient ClaimClient,
	jobControl JobControl,
	currentDateTime libtime.CurrentDateTimeGetter,
	waiter libtime.WaiterDuration,
	recorders ...RunFailureRecorder,
) (LeaseManager, error) {
	if cluster == "" {
		return nil, stderrors.New("lease manager cluster must not be empty")
	}
	if claimClient == nil {
		return nil, stderrors.New("lease manager claim client must not be nil")
	}
	var recorder RunFailureRecorder
	if len(recorders) > 0 {
		recorder = recorders[0]
	}
	return &leaseManager{
		cluster:            cluster,
		claimClient:        claimClient,
		jobControl:         jobControl,
		currentDateTime:    currentDateTime,
		waiter:             waiter,
		runFailureRecorder: recorder,
		held:               map[string]*heldClaim{},
		keyLocks:           newKeyLocks(),
	}, nil
}

// heldClaim is the manager's internal state for one held claim.
type heldClaim struct {
	key string
	// target is what the claim is held ON, recovered from the key so every
	// renew and release can address it without a caller supplying the target
	// again.
	target     ClaimTarget
	taskID     string
	leaseToken string
	leaseUntil libtime.DateTime
	// secondKey and secondTarget are the secondary ref of a dual claim. They are
	// empty when the derivation produced one key. The pair is one claim: a
	// release, fence or lost path acts on both refs together.
	secondKey           string
	secondTarget        ClaimTarget
	secondToken         string
	lastRenewAt         libtime.DateTime
	renewNextTick       bool
	pendingJobDeletion  bool
	pendingDeletionPath string
	releasePending      bool
	needsRunningCheck   bool
	// holdUntil is set by ReleaseAfterSuccess: the claim stays held, and keeps
	// being renewed, until this instant, so a peer cannot take the task over in
	// the window between a Job succeeding and its result reaching the vault.
	holdUntil libtime.DateTime
	// joblessSince is the instant of the first consecutive check that saw the
	// Job not running; the zero value means "not currently jobless".
	joblessSince libtime.DateTime
	// lastJoblessCheckAt is the instant of the last IsJobRunning call made by the
	// jobless pass; the zero value means "never checked".
	lastJoblessCheckAt libtime.DateTime
	// spawnedAt is the spawn marker this holder has recorded, sent on every renew
	// so the renewal loop cannot erase it. It is empty until MarkSpawned runs, and
	// it is re-adopted from a listed claim on restart recovery.
	spawnedAt string
}

type leaseManager struct {
	// mu guards the held map and every field of the heldClaim values in it. It
	// is a state lock only and is never held across a network call: an operation
	// serialises against other operations on the same claim key through
	// keyLocks, and takes mu only to read or update state between HTTP calls.
	mu sync.Mutex
	// keyLocks serialises operations per claim key so a slow claim HTTP call on
	// one key cannot block ClaimPair, MarkSpawned or Tick on another key.
	keyLocks           *keyLocks
	cluster            string
	claimClient        ClaimClient
	jobControl         JobControl
	currentDateTime    libtime.CurrentDateTimeGetter
	waiter             libtime.WaiterDuration
	runFailureRecorder RunFailureRecorder
	held               map[string]*heldClaim
	// pendingRunFailures holds run-failure notifications that have not landed
	// yet. They are collected under m.mu and handed to the recorder outside it;
	// a failed attempt stays queued and is retried on every later tick, because
	// the store that failed is usually the one whose outage caused the fence.
	pendingRunFailures []pendingRunFailure
}

// noteRunFailure queues a run-failure notification. A task already queued is
// not queued again, so a retry is not duplicated.
func (m *leaseManager) noteRunFailure(taskID string, reason string) {
	if m.runFailureRecorder == nil || taskID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, pending := range m.pendingRunFailures {
		if pending.taskID == taskID && pending.reason == reason {
			return
		}
	}
	m.pendingRunFailures = append(
		m.pendingRunFailures,
		pendingRunFailure{taskID: taskID, reason: reason},
	)
}

// takePendingRunFailures returns and clears the queued notifications. The
// caller holds m.mu.
func (m *leaseManager) takePendingRunFailures() []pendingRunFailure {
	if len(m.pendingRunFailures) == 0 {
		return nil
	}
	failures := m.pendingRunFailures
	m.pendingRunFailures = nil
	return failures
}

// flushRunFailures hands the queued notifications to the recorder and keeps
// the ones that failed for a later attempt. Each attempt is bounded by
// ReadBackTimeout and runs without the lease lock, so a slow recorder cannot
// hold up a renew or a fence. The caller must not hold m.mu.
//
// A failed notification is retried with a growing pause (RunFailureRetryBasePause
// doubled per attempt, capped at RunFailureRetryMaxPause) instead of on every
// tick: a store outage can last hours, and a retry every 10 s writes the same
// page and the same store record for the whole outage. The notification is not
// dropped while the pause runs — it stays queued and is retried when the pause
// ends.
func (m *leaseManager) flushRunFailures(ctx context.Context) {
	if m.runFailureRecorder == nil {
		return
	}
	m.mu.Lock()
	failures := m.takePendingRunFailures()
	m.mu.Unlock()
	if len(failures) == 0 {
		return
	}
	now := m.currentDateTime.Now()
	remaining := make([]pendingRunFailure, 0, len(failures))
	for _, failure := range failures {
		if !failure.nextAttemptAt.IsZero() && now.Before(failure.nextAttemptAt) {
			remaining = append(remaining, failure)
			continue
		}
		recCtx, cancel := recoveryContext(ctx)
		err := m.runFailureRecorder.RecordRunFailure(recCtx, failure.taskID, failure.reason)
		cancel()
		if err != nil {
			failure.attempts++
			pause := runFailureRetryPause(failure.attempts)
			failure.nextAttemptAt = m.currentDateTime.Now().Add(pause)
			glog.Warningf(
				"event=run_failure_record_failed task=%s reason=%s attempts=%d retry_in=%s error=%v",
				failure.taskID,
				failure.reason,
				failure.attempts,
				pause,
				err,
			)
			remaining = append(remaining, failure)
			continue
		}
		glog.Infof(
			"event=run_failure_recorded task=%s reason=%s",
			failure.taskID,
			failure.reason,
		)
	}
	if len(remaining) == 0 {
		return
	}
	m.mu.Lock()
	m.pendingRunFailures = append(remaining, m.pendingRunFailures...)
	m.mu.Unlock()
}

// countClaim increments executor_claim_total{result}.
//
// It also mirrors the one result that belongs to the spawn-claim story:
// renew_failed is the precursor of a lost lease, so it is the "acquired and
// then not renewed" class. Mirroring it here rather than at each call site is
// deliberate — renew_failed is produced from the primary renewal read-back and
// from the secondary-key renew, and a per-site increment would have to be
// remembered in both.
func countClaim(result string) {
	metrics.ClaimTotal.WithLabelValues(result).Inc()
	if result == "renew_failed" {
		metrics.CountSpawnClaim(metrics.SpawnClaimResultLapsed, metrics.SpawnClaimStageRenew)
	}
}

// countClaimRemoval increments executor_claim_total{result} and logs the one
// release line for a claim this manager stops holding. Every path that counts
// released, already_released, fenced or claim_lost calls it. A fence whose Job
// deletion fails is counted by countClaimFencePending instead;
// retryPendingDeletions logs its release line later without counting again.
func countClaimRemoval(key string, taskID string, result string, leaseToken string) {
	metrics.ClaimTotal.WithLabelValues(result).Inc()
	if result == "claim_lost" {
		// The "acquired and then not renewed" class. A claim_lost is the
		// definitive form: the lease is gone and the Job is being deleted, so
		// this spawn's claim is provably not held any more.
		metrics.CountSpawnClaim(metrics.SpawnClaimResultLapsed, metrics.SpawnClaimStageLost)
		glog.Warningf(
			"event=claim_released key=%s task=%s result=%s token=%s",
			key,
			taskID,
			result,
			leaseToken,
		)
		return
	}
	glog.Infof(
		"event=claim_released key=%s task=%s result=%s token=%s",
		key,
		taskID,
		result,
		leaseToken,
	)
}

// countClaimFencePending counts a fence whose Job deletion failed. The claim
// stays held in pending Job deletion, so it logs the fence-pending line
// instead of a release line. retryPendingDeletions logs the release line,
// without counting again, once a later tick deletes the Job and the ref.
func countClaimFencePending(key string, taskID string) {
	countClaim("fenced")
	glog.Warningf("event=claim_fence_pending key=%s task=%s", key, taskID)
}

// fenceAt is the instant a holder must have stopped its Job.
func fenceAt(leaseUntil libtime.DateTime) libtime.DateTime {
	return leaseUntil.Add(-FenceMargin)
}

// fenceDue reports whether the fence must fire at now.
func fenceDue(now, leaseUntil libtime.DateTime) bool {
	return now.After(fenceAt(leaseUntil).Add(-FenceLead))
}

// renewDue reports whether a renew is due at now.
func renewDue(now, lastRenewAt libtime.DateTime) bool {
	return now.Sub(lastRenewAt) >= RenewInterval
}

// ReadBackTimeout bounds the recovery read that follows a claim write which
// failed without a lost-lease answer. It is a fresh window, deliberately not a
// share of the caller's: the caller's request context has already expired in
// exactly the case this read exists to recover, so deriving from it would kill
// the recovery at the moment it is needed.
//
// It is deliberately shorter than RequestTimeout, which the client applies to
// the same call. The read runs uninterruptibly (WithoutCancel) while the caller
// holds the lease manager's lock, so this window also bounds how long a
// shutdown or a fence can be held up by a store that has stopped answering.
const ReadBackTimeout = 10 * libtime.Second

// boundedContext bounds one claim call with RequestTimeout. It is the bound
// for the release path, which must still run on a claim already past its fence
// point — requestContext would cap the deadline at that past fenceAt and
// cancel the call at once.
func boundedContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, RequestTimeout.Duration())
}

// releaseRefBounded releases one ref under boundedContext and reports the same
// labels as releaseRef.
func (m *leaseManager) releaseRefBounded(
	ctx context.Context,
	target ClaimTarget,
	token string,
) (string, error) {
	reqCtx, cancel := boundedContext(ctx)
	defer cancel()
	return m.releaseRef(reqCtx, target, token)
}

// recoveryContext returns the bounded context used by the claim recovery path:
// the read that proves a failed write landed, and the compensating release
// that unwinds a half-written claim pair. Both run after the caller's context
// may already be dead, so both must survive its cancellation.
func recoveryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), ReadBackTimeout.Duration())
}

// readBackRecovery is readBack for the create and takeover recovery paths. It
// drops the caller's deadline and cancellation with context.WithoutCancel and
// applies its own bound, so a write that failed after the caller's context
// expired can still be read back and recovered. Context values are preserved.
//
// Without this, a caller whose context expired mid-acquire — the reconcile pass
// bounds the whole pass, and the client caps the write at RequestTimeout — left
// the read dead on the already-expired context. An acquire that had in fact
// landed was then recorded as an error, leaving a lease nobody owned until it
// expired, and the next admission re-ran the task.
func (m *leaseManager) readBackRecovery(
	ctx context.Context,
	target ClaimTarget,
) (*Claim, error) {
	reqCtx, cancel := recoveryContext(ctx)
	defer cancel()
	return m.readBack(reqCtx, target)
}

// releaseRecovery is the compensating release that unwinds a half-written claim
// pair. It ignores the outcome, like the other best-effort releases, but runs on
// recoveryContext: a recovered primary is unwound in exactly the case the
// caller's context is already dead, so a caller-context release would be a no-op
// and would leak the claim it was recovering.
func (m *leaseManager) releaseRecovery(ctx context.Context, target ClaimTarget, token string) {
	reqCtx, cancel := recoveryContext(ctx)
	defer cancel()
	_ = m.claimClient.Release(reqCtx, target, token)
}

// readBack returns the claim on target, or nil when it is free. ErrClaimFree is
// the ordinary idle state and is translated rather than propagated, so every
// caller compares against nil instead of importing the client's sentinel.
func (m *leaseManager) readBack(ctx context.Context, target ClaimTarget) (*Claim, error) {
	claim, err := m.claimClient.Read(ctx, target)
	if err != nil {
		if errors.Is(err, ErrClaimFree) {
			return nil, nil
		}
		return nil, err
	}
	return claim, nil
}

// lookupClaim returns the claim on target read through the listing, or nil when
// the key is free. holder narrows the listing the way List does; empty lists
// every holder.
//
// It is the non-strict view: Read refuses a claim whose lease_until cannot be
// parsed, while the listing returns that claim with LeaseUnreadable set. A
// caller that must still see such a claim — the startup recovery has to fence
// it, the takeover pre-check has to refuse it — uses this instead of readBack.
func (m *leaseManager) lookupClaim(
	ctx context.Context,
	holder string,
	target ClaimTarget,
) (*Claim, error) {
	claims, err := m.claimClient.List(ctx, holder)
	if err != nil {
		return nil, err
	}
	key := claimKeyOfTarget(target)
	for i := range claims {
		if claimKeyOf(claims[i]) == key {
			found := claims[i]
			return &found, nil
		}
	}
	return nil, nil
}

// claimKeyOfTarget rebuilds the claim key of a typed target, the inverse of
// TargetFromKey.
func claimKeyOfTarget(target ClaimTarget) string {
	key, ok := KeyFor(target)
	if !ok {
		return ""
	}
	return key
}

// heldByUs reports whether the listed claim is this manager's own. It replaces
// the git-rest ownTriple check: the typed API returns a token and a holder
// rather than a SHA and a cluster, and "ours" is the holder comparison.
func (m *leaseManager) heldByUs(claim *Claim) bool {
	return claim != nil && claim.Holder == m.cluster
}

// heldKeys returns the held keys sorted, so every tick phase is deterministic.
// The snapshot is taken under mu; the caller operates on each key under that
// key's lock.
func (m *leaseManager) heldKeys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sortedHeldKeys(m.held)
}

// requestDeadline is now+RequestTimeout, capped at the earliest fenceAt of the
// held claims so no fence is delayed by a hanging request.
//
// A claim whose fence point has already passed is ignored: its fence is either
// evaluated before any request, or — when its key is busy and the fence was
// skipped this tick — handled by the operation holding that key. Keeping a past
// fenceAt in the cap would make every request of this tick already expired,
// stalling the renewals of all other held claims behind one busy claim.
func (m *leaseManager) requestDeadline(now libtime.DateTime) libtime.DateTime {
	m.mu.Lock()
	defer m.mu.Unlock()
	deadline := now.Add(RequestTimeout)
	var earliest libtime.DateTime
	found := false
	for _, held := range m.held {
		if held.pendingJobDeletion {
			continue
		}
		at := fenceAt(held.leaseUntil)
		if !now.Before(at) {
			continue
		}
		if !found || at.Before(earliest) {
			earliest = at
			found = true
		}
	}
	if found && earliest.Before(deadline) {
		return earliest
	}
	return deadline
}

// requestContext derives the deadline-capped context used by every claim call
// made inside Tick.
func (m *leaseManager) requestContext(
	ctx context.Context,
) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, m.requestDeadline(m.currentDateTime.Now()).Time())
}

// bestEffortRelease releases the claim's refs and ignores the outcome.
func (m *leaseManager) bestEffortRelease(ctx context.Context, held *heldClaim) {
	m.mu.Lock()
	target, token := held.target, held.leaseToken
	secondKey, secondTarget, secondToken := held.secondKey, held.secondTarget, held.secondToken
	m.mu.Unlock()
	reqCtx, cancel := m.requestContext(ctx)
	defer cancel()
	_ = m.claimClient.Release(reqCtx, target, token)
	if secondKey != "" {
		_ = m.claimClient.Release(reqCtx, secondTarget, secondToken)
	}
}

// Claim creates the claim at key for taskID.
func (m *leaseManager) Claim(
	ctx context.Context,
	key string,
	taskID string,
) (*HeldClaim, error) {
	return m.ClaimPair(ctx, key, "", taskID)
}

// ClaimPair creates the claim at primary and, when secondary is non-empty, the
// claim at secondary too.
//
// The operation holds the per-key locks of both keys for its duration and
// releases them around no other claim's key: a slow claim HTTP call on this
// key never blocks a ClaimPair on a different key.
func (m *leaseManager) ClaimPair(
	ctx context.Context,
	primary string,
	secondary string,
	taskID string,
) (*HeldClaim, error) {
	unlock := m.keyLocks.lock(primary, secondary)
	defer unlock()
	return m.claimPairLocked(ctx, primary, secondary, taskID)
}

// findHeldLocked returns the held claim that owns key, whether key is its
// primary or its secondary. The caller holds m.mu.
func (m *leaseManager) findHeldLocked(key string) (*heldClaim, bool) {
	if held, ok := m.held[key]; ok {
		return held, true
	}
	for _, held := range m.held {
		if held.secondKey == key {
			return held, true
		}
	}
	return nil, false
}

// findHeld returns the held claim that owns key. It takes m.mu only for the map
// lookup.
func (m *leaseManager) findHeld(key string) (*heldClaim, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.findHeldLocked(key)
}

// getHeld returns the held claim stored under primary key.
func (m *leaseManager) getHeld(key string) (*heldClaim, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	held, ok := m.held[key]
	return held, ok
}

// lockHeldForKey resolves key to the held claim that owns it and acquires that
// claim's key lock. The returned held claim has its key lock held until the
// returned unlock function is called; ok is false when no held claim owns key.
//
// The lookup loops because the held claim can change between the lookup and
// the lock: another goroutine may release and re-acquire the same key while we
// wait. The claim pointer is the identity re-checked on retry.
func (m *leaseManager) lockHeldForKey(key string) (*heldClaim, func(), bool) {
	for {
		held, ok := m.findHeld(key)
		if !ok {
			return nil, nil, false
		}
		unlock := m.keyLocks.lock(held.key)
		m.mu.Lock()
		current, still := m.held[held.key]
		same := still && current == held
		m.mu.Unlock()
		if same {
			return held, unlock, true
		}
		unlock()
	}
}

// claimPairLocked is ClaimPair without taking the lock.
func (m *leaseManager) claimPairLocked(
	ctx context.Context,
	primary string,
	secondary string,
	taskID string,
) (*HeldClaim, error) {
	primaryTarget, ok := TargetFromKey(primary)
	if !ok {
		countClaim("error")
		return nil, errors.Errorf(ctx, "claim key %q is not a claim address", primary)
	}
	var secondaryTarget ClaimTarget
	if secondary != "" {
		secondaryTarget, ok = TargetFromKey(secondary)
		if !ok {
			countClaim("error")
			return nil, errors.Errorf(ctx, "claim key %q is not a claim address", secondary)
		}
	}
	if held, found := m.findHeld(primary); found &&
		(held.key != primary || !m.handOverSuccessHold(ctx, held, taskID)) {
		// A claim owned through its secondary key is never handed over: the
		// handover exists only for the single-ref pull request claim.
		glog.V(3).Infof("claim pair: key %s already held by task %s", primary, held.taskID)
		countClaim("conflict")
		return nil, ErrLeaseConflict
	}
	if secondary != "" {
		if _, found := m.findHeld(secondary); found {
			countClaim("conflict")
			return nil, ErrLeaseConflict
		}
	}
	now := m.currentDateTime.Now()
	primaryClaim, recovered, err := m.createPrimary(ctx, primaryTarget, taskID)
	if err != nil {
		return nil, err
	}
	if secondary == "" {
		held := m.storeClaim(
			primary,
			primaryTarget,
			"",
			ClaimTarget{},
			taskID,
			primaryClaim,
			nil,
			now,
		)
		countClaimCreated(recovered)
		return held, nil
	}
	secondaryClaim, err := m.claimClient.Acquire(
		ctx,
		secondaryTarget,
		m.cluster,
		claimantTaskID(secondaryTarget, taskID),
		leaseSeconds(),
	)
	if err == nil {
		held := m.storeClaim(
			primary,
			primaryTarget,
			secondary,
			secondaryTarget,
			taskID,
			primaryClaim,
			secondaryClaim,
			now,
		)
		logDualAcquired(primary, secondary, taskID)
		countClaimCreated(recovered)
		return held, nil
	}
	m.releaseRecovery(ctx, primaryTarget, primaryClaim.LeaseToken)
	if errors.Is(err, ErrClaimHeld) {
		logDualConflict(secondary, taskID)
		countClaim("conflict")
		return nil, ErrLeaseConflict
	}
	countClaim("error")
	return nil, err
}

// handOverSuccessHold releases a pull request claim that is held only for its
// success hold, so taskID can take it, and reports whether the key is free.
//
// The hold keeps a peer from re-running the task that just succeeded. A pull
// request claim is shared by every head of that pull request, so the same hold
// also kept the next head's review waiting for up to SuccessGracePeriod.
// Handing the key over keeps the protection: the successor holds the same key,
// so a peer's claim for the finished head still conflicts.
//
// Every other claim keeps its hold: a task claim has no other task to serve,
// and releaseLocked refuses while the finished task's Job still runs. The
// caller holds the key lock of held.key.
func (m *leaseManager) handOverSuccessHold(
	ctx context.Context,
	held *heldClaim,
	taskID string,
) bool {
	m.mu.Lock()
	isPR := held.target.isPR()
	heldTaskID := held.taskID
	holdUntil := held.holdUntil
	key := held.key
	m.mu.Unlock()
	if !isPR || heldTaskID == taskID ||
		!m.currentDateTime.Now().Time().Before(holdUntil.Time()) {
		return false
	}
	if err := m.releaseLocked(ctx, held); err != nil {
		glog.Warningf(
			"event=success_hold_handover_failed key=%s task_id=%s next_task_id=%s error=%v",
			key, heldTaskID, taskID, err,
		)
		return false
	}
	if _, found := m.findHeld(key); found {
		return false
	}
	glog.Infof(
		"event=success_hold_handed_over key=%s task_id=%s next_task_id=%s",
		key, heldTaskID, taskID,
	)
	return true
}

// createPrimary acquires the primary claim and reports whether it was recovered
// by reading it back. It counts the conflict or error itself.
func (m *leaseManager) createPrimary(
	ctx context.Context,
	target ClaimTarget,
	taskID string,
) (*Claim, bool, error) {
	// A create must never displace an existing claim, not even an expired one.
	// The typed API's acquire takes over an expired lease by itself, which is
	// right for the takeover path and wrong here: taking a claim over is a
	// decision the caller makes after TakeoverGrace, and letting a plain create
	// do it silently would let a holder that is one tick late lose its claim.
	existing, readErr := m.readBack(ctx, target)
	if readErr != nil {
		countClaim("error")
		return nil, false, readErr
	}
	if existing != nil {
		countClaim("conflict")
		return nil, false, ErrLeaseConflict
	}
	claim, err := m.claimClient.Acquire(
		ctx,
		target,
		m.cluster,
		claimantTaskID(target, taskID),
		leaseSeconds(),
	)
	if err == nil {
		return claim, false, nil
	}
	if errors.Is(err, ErrClaimHeld) {
		countClaim("conflict")
		return nil, false, ErrLeaseConflict
	}
	listed, readErr := m.readBackRecovery(ctx, target)
	if readErr != nil {
		countClaim("error")
		return nil, false, errors.Wrapf(
			ctx,
			readErr,
			"claim %s: read back after acquire failed (%v)",
			target.describe(),
			err,
		)
	}
	if m.recoveredOwnClaim(listed, existing, claimTaskID(target, taskID)) {
		return listed, true, nil
	}
	countClaim("error")
	return nil, false, err
}

// countClaimCreated counts a fresh claim or one recovered from a read-back.
func countClaimCreated(recovered bool) {
	if recovered {
		countClaim("recovered")
		return
	}
	countClaim("claimed")
}

// storeClaim records a held claim and returns its public view.
func (m *leaseManager) storeClaim(
	primaryKey string,
	primaryTarget ClaimTarget,
	secondaryKey string,
	secondaryTarget ClaimTarget,
	taskID string,
	primaryClaim *Claim,
	secondaryClaim *Claim,
	now libtime.DateTime,
) *HeldClaim {
	held := &heldClaim{
		key:          primaryKey,
		target:       primaryTarget,
		taskID:       taskID,
		leaseToken:   primaryClaim.LeaseToken,
		leaseUntil:   primaryClaim.LeaseUntil,
		secondKey:    secondaryKey,
		secondTarget: secondaryTarget,
		lastRenewAt:  now,
		// An acquire answers no marker; carrying whatever it does answer keeps a
		// re-adopted claim's marker from being dropped on the first tick.
		spawnedAt: primaryClaim.SpawnedAt,
	}
	if secondaryClaim != nil {
		held.secondToken = secondaryClaim.LeaseToken
	}
	m.mu.Lock()
	m.held[primaryKey] = held
	m.mu.Unlock()
	return &HeldClaim{
		Key:        primaryKey,
		TaskID:     taskID,
		LeaseToken: primaryClaim.LeaseToken,
		LeaseUntil: primaryClaim.LeaseUntil,
	}
}

// logDualAcquired records one successful dual acquire.
func logDualAcquired(primary, secondary, taskID string) {
	glog.Infof("event=claim_dual_acquired key=%s second=%s task=%s", primary, secondary, taskID)
}

// logDualConflict records one secondary conflict that released the primary.
func logDualConflict(secondary, taskID string) {
	glog.Warningf("event=claim_dual_conflict key=%s task=%s", secondary, taskID)
}

// Release deletes the held claim. A lost lease means already released and is
// nil. A claim inside its success hold is kept until the hold expires.
//
// Only the claim's own key is locked; an unrelated key's claim operation runs
// concurrently.
func (m *leaseManager) Release(ctx context.Context, key string) error {
	held, unlock, ok := m.lockHeldForKey(key)
	if !ok {
		return nil
	}
	defer unlock()
	// A success hold outranks a plain release. The terminal phase reaches this
	// cluster's vault view before a peer's does, so releasing here would end the
	// hold exactly while the peer still reads the task as eligible (observed
	// 2026-10-23: task 70688157 re-ran on sun 149 s after succeeding on nuke
	// prod). The hold's own expiry in releaseExpiredHolds releases it.
	m.mu.Lock()
	holdUntil := held.holdUntil
	heldTaskID := held.taskID
	m.mu.Unlock()
	if m.currentDateTime.Now().Time().Before(holdUntil.Time()) {
		glog.Infof(
			"event=release_kept_success_grace key=%s task_id=%s hold_until=%s",
			key,
			heldTaskID,
			holdUntil.Time().UTC().Format(stdtime.RFC3339),
		)
		return nil
	}
	return m.releaseLocked(ctx, held)
}

// ReleaseAfterSuccess is Release, but it refuses to let go until
// SuccessGracePeriod has elapsed since completedAt.
//
// The gap it covers: a succeeded Job means the agent published its result, but
// the vault learns about it on the controller's own cycle. In that gap a peer
// cluster still reads the task as eligible and has no record that it just ran —
// the spawn path's success record is per-pod memory, so a peer that starts cold
// has never heard of it. The claim is the only artefact both clusters share, so
// holding it is what makes the peer's Claim fail (409) instead of running the
// task a second time.
//
// The hold is bounded on both sides. It never outlives the grace window: once
// holdUntil passes, the next Tick releases it through releaseExpiredHolds. And
// it cannot outlive the lease — a held claim keeps being renewed, so a renewal
// failure fences it exactly as for any other held claim.
func (m *leaseManager) ReleaseAfterSuccess(
	ctx context.Context,
	key string,
	completedAt libtime.DateTime,
) error {
	held, unlock, ok := m.lockHeldForKey(key)
	if !ok {
		return nil
	}
	defer unlock()
	now := m.currentDateTime.Now().Time()
	holdUntil := completedAt.Time().Add(SuccessGracePeriod)
	if holdUntil.After(now.Add(SuccessGracePeriod)) {
		// A completion stamped in the future — clock skew between the API server
		// and this pod — must not stretch the hold. Cap it at one window from now.
		holdUntil = now.Add(SuccessGracePeriod)
	}
	if now.Before(holdUntil) {
		m.mu.Lock()
		// Extend, never shorten: an older completion must not pull a newer hold in.
		if holdUntil.After(held.holdUntil.Time()) {
			held.holdUntil = libtime.DateTime(holdUntil)
		}
		heldTaskID := held.taskID
		currentHold := held.holdUntil
		m.mu.Unlock()
		glog.Infof(
			"event=release_deferred_success_grace key=%s task_id=%s hold_until=%s",
			key,
			heldTaskID,
			currentHold.Time().UTC().Format(stdtime.RFC3339),
		)
		return nil
	}
	// A stale success — an older Job of the same task re-reported after a newer
	// run already took a hold — must not release the claim that hold protects.
	m.mu.Lock()
	kept := now.Before(held.holdUntil.Time())
	heldTaskID := held.taskID
	currentHold := held.holdUntil
	m.mu.Unlock()
	if kept {
		glog.Infof(
			"event=release_kept_success_grace key=%s task_id=%s hold_until=%s",
			key,
			heldTaskID,
			currentHold.Time().UTC().Format(stdtime.RFC3339),
		)
		return nil
	}
	return m.releaseLocked(ctx, held)
}

// MarkSpawned records that this holder created the claim's Job.
//
// It renews the held claim with a spawned_at marker rather than writing a second
// ref: the claim is the one artefact both clusters read, so the marker has to
// live on it, and a renew is the write the holder already owns. The marker is
// kept on the held claim so every later renew carries it forward — the renewal
// loop runs every 60 s and knows nothing about the spawn.
//
// A failed write is returned but is never fatal to the spawn: losing the marker
// leaves a peer with the evidence it had before, while failing the spawn would
// strand a task whose Job is already running.
func (m *leaseManager) MarkSpawned(ctx context.Context, key string) error {
	held, unlock, ok := m.lockHeldForKey(key)
	if !ok {
		// A mark racing a release has nothing to write to, and that is not a
		// failure: the claim is gone, so no peer can take it over and read a stale
		// "never spawned" answer from it.
		return nil
	}
	defer unlock()
	m.mu.Lock()
	target, token, heldTaskID := held.target, held.leaseToken, held.taskID
	m.mu.Unlock()
	spawnedAt := m.currentDateTime.Now().Time().UTC().Format(stdtime.RFC3339)
	reqCtx, cancel := m.requestContext(ctx)
	renewed, err := m.claimClient.Renew(
		reqCtx,
		target,
		m.cluster,
		token,
		claimantTaskID(target, heldTaskID),
		spawnedAt,
		leaseSeconds(),
	)
	cancel()
	if err != nil {
		listed, readErr := m.readBackRecovery(ctx, target)
		m.mu.Lock()
		adopted := readErr == nil && m.heldByUs(listed) && listed.LeaseToken != held.leaseToken
		if adopted {
			held.leaseToken = listed.LeaseToken
			held.leaseUntil = listed.LeaseUntil
			held.lastRenewAt = m.currentDateTime.Now()
			held.spawnedAt = spawnedAt
		}
		m.mu.Unlock()
		if adopted {
			glog.V(2).Infof(
				"event=claim_spawned key=%s task=%s spawned_at=%s",
				key,
				heldTaskID,
				spawnedAt,
			)
			return nil
		}
		return errors.Wrapf(ctx, err, "mark claim %s spawned", key)
	}
	m.mu.Lock()
	held.leaseToken = renewed.LeaseToken
	held.leaseUntil = renewed.LeaseUntil
	held.lastRenewAt = m.currentDateTime.Now()
	held.spawnedAt = spawnedAt
	m.mu.Unlock()
	glog.V(2).Infof("event=claim_spawned key=%s task=%s spawned_at=%s", key, heldTaskID, spawnedAt)
	return nil
}

// releaseRef releases one ref and reports "released", or "already_released" when
// the token is no longer current. Any other error is returned unchanged.
func (m *leaseManager) releaseRef(
	ctx context.Context,
	target ClaimTarget,
	token string,
) (string, error) {
	err := m.claimClient.Release(ctx, target, token)
	if err == nil {
		return "released", nil
	}
	if errors.Is(err, ErrLeaseLost) {
		return "already_released", nil
	}
	return "", err
}

// releaseRefWithDeadline releases one ref under the tick's deadline-capped
// context and reports the same labels as releaseRef.
func (m *leaseManager) releaseRefWithDeadline(
	ctx context.Context,
	target ClaimTarget,
	token string,
) (string, error) {
	reqCtx, cancel := m.requestContext(ctx)
	defer cancel()
	return m.releaseRef(reqCtx, target, token)
}

// pairRemovalResult combines the two ref outcomes into one removal label: only
// a pair whose refs were both already gone counts as already_released.
func pairRemovalResult(primary, secondary string) string {
	if primary == "already_released" && secondary == "already_released" {
		return "already_released"
	}
	return "released"
}

// releaseLocked releases both refs of a held claim as one unit. The caller
// holds the claim's key lock (and not m.mu). A non-lost-lease failure on either
// ref leaves the whole claim pending-release so the retry pass finishes it; the
// primary is never counted as released while the secondary is still there.
func (m *leaseManager) releaseLocked(ctx context.Context, held *heldClaim) error {
	m.mu.Lock()
	taskID, key := held.taskID, held.key
	target, token := held.target, held.leaseToken
	secondKey, secondTarget, secondToken := held.secondKey, held.secondTarget, held.secondToken
	m.mu.Unlock()
	// Bounded: the caller holds the claim's key lock across this check, and a
	// hanging Job lookup would keep Tick from renewing or fencing the claim
	// while its lease runs out — a peer could then take over a running Job.
	// The bound is RequestTimeout, not requestContext: a release of a claim
	// already past its fence point must still run.
	checkCtx, cancel := boundedContext(ctx)
	running, err := m.jobControl.IsJobRunning(checkCtx, taskID)
	cancel()
	if err != nil {
		countClaim("error")
		return errors.Wrapf(ctx, err, "check job running before release")
	}
	if running {
		// Something upstream says this task is over, but this cluster's Job for
		// it has not finished. Dropping the claim here would stop renewing it and
		// stop fencing that Job — and because the fence only iterates the held
		// set, the Job would then run on unclaimed while another cluster could
		// legitimately take the task over. Keep the claim: the loop keeps it
		// alive, and the Job's own terminal event releases it.
		glog.Infof(
			"event=release_deferred_job_running key=%s task_id=%s",
			key,
			taskID,
		)
		return nil
	}
	primaryResult, err := m.releaseRefBounded(ctx, target, token)
	if err != nil {
		m.mu.Lock()
		held.releasePending = true
		m.mu.Unlock()
		countClaim("error")
		return err
	}
	if secondKey == "" {
		m.mu.Lock()
		delete(m.held, key)
		m.mu.Unlock()
		countClaimRemoval(key, taskID, primaryResult, token)
		return nil
	}
	secondaryResult, err := m.releaseRefBounded(ctx, secondTarget, secondToken)
	if err != nil {
		m.mu.Lock()
		held.releasePending = true
		m.mu.Unlock()
		countClaim("error")
		return err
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
	return nil
}

// Takeover replaces an expired claim with one for taskID.
func (m *leaseManager) Takeover(
	ctx context.Context,
	key string,
	taskID string,
) (*TakeoverResult, error) {
	return m.TakeoverPair(ctx, key, "", taskID)
}

// TakeoverPair replaces an expired claim pair with one for taskID. An empty
// secondary takes the single-key path unchanged.
//
// The typed API has no takeover verb: an acquire already takes over an expired
// lease, and refuses a live one with 409. So this method's whole job is the
// grace window the server does not apply — it reads the claim first, refuses
// while the lease is still inside TakeoverGrace, and only then acquires. The
// read is also what supplies PreviousTaskID, which the acquire response cannot
// carry because it describes the claim that now exists.
func (m *leaseManager) TakeoverPair(
	ctx context.Context,
	primary string,
	secondary string,
	taskID string,
) (*TakeoverResult, error) {
	unlock := m.keyLocks.lock(primary, secondary)
	defer unlock()
	primaryTarget, secondaryTarget, err := takeoverTargets(primary, secondary)
	if err != nil {
		countClaim("error")
		return nil, err
	}
	if _, found := m.findHeld(primary); found {
		countClaim("conflict")
		return nil, ErrLeaseConflict
	}
	if secondary != "" {
		if _, found := m.findHeld(secondary); found {
			countClaim("conflict")
			return nil, ErrLeaseConflict
		}
	}
	now := m.currentDateTime.Now()
	listed, err := m.lookupClaim(ctx, "", primaryTarget)
	if err != nil {
		countClaim("error")
		return nil, err
	}

	if listed == nil {
		held, claimErr := m.claimPairLocked(ctx, primary, secondary, taskID)
		if claimErr != nil {
			return nil, claimErr
		}
		return &TakeoverResult{
			Key:            held.Key,
			TaskID:         held.TaskID,
			LeaseToken:     held.LeaseToken,
			LeaseUntil:     held.LeaseUntil,
			PreviousTaskID: "",
		}, nil
	}
	if err := takeoverRefusal(now, listed, primary); err != nil {
		return nil, err
	}
	primaryClaim, recoveredPrimary, err := m.acquireForTakeover(
		ctx, primaryTarget, taskID, listed,
	)
	if err != nil {
		return nil, err
	}
	if secondary == "" {
		m.storeClaim(
			primary, primaryTarget, "", ClaimTarget{}, taskID, primaryClaim, nil, now,
		)
		if !recoveredPrimary {
			countClaim("taken_over")
		}
		return &TakeoverResult{
			Key:               primary,
			TaskID:            taskID,
			LeaseToken:        primaryClaim.LeaseToken,
			LeaseUntil:        primaryClaim.LeaseUntil,
			PreviousTaskID:    listed.TaskID,
			PreviousSpawnedAt: listed.SpawnedAt,
		}, nil
	}
	return m.finishTakeoverPair(
		ctx, primary, secondary, primaryTarget, secondaryTarget, taskID,
		primaryClaim, listed, recoveredPrimary, now,
	)
}

// finishTakeoverPair acquires the secondary and stores the pair. The pair is
// never half-held: a failed secondary releases the primary again, so a peer can
// take the task cleanly instead of finding a claim whose partner nobody holds.
func (m *leaseManager) finishTakeoverPair(
	ctx context.Context,
	primary string,
	secondary string,
	primaryTarget ClaimTarget,
	secondaryTarget ClaimTarget,
	taskID string,
	primaryClaim *Claim,
	listed *Claim,
	recoveredPrimary bool,
	now libtime.DateTime,
) (*TakeoverResult, error) {
	secondaryClaim, err := m.claimClient.Acquire(
		ctx,
		secondaryTarget,
		m.cluster,
		claimantTaskID(secondaryTarget, taskID),
		leaseSeconds(),
	)
	if err != nil {
		m.releaseRecovery(ctx, primaryTarget, primaryClaim.LeaseToken)
		if errors.Is(err, ErrClaimHeld) {
			countClaim("conflict")
			return nil, ErrLeaseConflict
		}
		countClaim("error")
		return nil, err
	}
	m.storeClaim(
		primary, primaryTarget, secondary, secondaryTarget, taskID,
		primaryClaim, secondaryClaim, now,
	)
	logDualAcquired(primary, secondary, taskID)
	if !recoveredPrimary {
		countClaim("taken_over")
	}
	return &TakeoverResult{
		Key:               primary,
		TaskID:            taskID,
		LeaseToken:        primaryClaim.LeaseToken,
		LeaseUntil:        primaryClaim.LeaseUntil,
		PreviousTaskID:    listed.TaskID,
		PreviousSpawnedAt: listed.SpawnedAt,
	}, nil
}

// takeoverAllowed reports whether a lease has been over long enough to take
// over. The server takes over the instant a lease expires; this grace window is
// the client's, and it exists so a holder that is one tick late is not
// displaced while it is still renewing.
func takeoverAllowed(now, leaseUntil libtime.DateTime) bool {
	return !now.Before(leaseUntil.Add(TakeoverGrace))
}

// takeoverTargets parses the two keys of a takeover into the addresses they
// name. A key that is not a claim address is an error rather than a silent
// single-claim takeover of the wrong object.
func takeoverTargets(primary, secondary string) (ClaimTarget, ClaimTarget, error) {
	primaryTarget, ok := TargetFromKey(primary)
	if !ok {
		return ClaimTarget{}, ClaimTarget{},
			errors.Errorf(context.Background(), "claim key %q is not a claim address", primary)
	}
	var secondaryTarget ClaimTarget
	if secondary != "" {
		secondaryTarget, ok = TargetFromKey(secondary)
		if !ok {
			return ClaimTarget{}, ClaimTarget{},
				errors.Errorf(
					context.Background(),
					"claim key %q is not a claim address",
					secondary,
				)
		}
	}
	return primaryTarget, secondaryTarget, nil
}

// takeoverRefusal is the client-side half of a takeover: the server takes over
// an expired lease the instant it expires and refuses a live one, so the grace
// window and the unreadable-lease refusal are decided here.
func takeoverRefusal(now libtime.DateTime, listed *Claim, primary string) error {
	if listed.LeaseUnreadable {
		// A lease nobody can read is refused, not taken over: taking it over
		// would displace a holder whose remaining time is unknown, and the
		// caller's own vocabulary for "refused" is this error.
		countClaim("takeover_too_early")
		glog.Warningf("claim takeover: unparseable lease_until key=%s", primary)
		return ErrLeaseNotExpired
	}
	if !takeoverAllowed(now, listed.LeaseUntil) {
		countClaim("takeover_too_early")
		return ErrLeaseNotExpired
	}
	return nil
}

// acquireForTakeover acquires the primary claim and reports whether a failed
// write was recovered by reading it back. A write that failed without a
// conflict may still have landed — the response is what was lost, not the
// write — and reading it back is what keeps a taken-over claim from being
// reported as an error and re-run.
//
// prior is the claim read before the acquire. A read-back that still carries
// the prior token, or a lease no later than the prior's, is the claim that was
// already there, not the write this call made.
func (m *leaseManager) acquireForTakeover(
	ctx context.Context,
	target ClaimTarget,
	taskID string,
	prior *Claim,
) (*Claim, bool, error) {
	claim, err := m.claimClient.Acquire(
		ctx,
		target,
		m.cluster,
		claimantTaskID(target, taskID),
		leaseSeconds(),
	)
	if err == nil {
		return claim, false, nil
	}
	if errors.Is(err, ErrClaimHeld) {
		countClaim("conflict")
		return nil, false, ErrLeaseConflict
	}
	recovered, readErr := m.readBackRecovery(ctx, target)
	if readErr != nil || !m.recoveredOwnClaim(recovered, prior, claimTaskID(target, taskID)) {
		countClaim("error")
		return nil, false, err
	}
	countClaim("recovered")
	return recovered, true, nil
}

// claimTaskID is the TaskID a claim write for target carries and a read-back
// returns: the addressed task for a task claim, the claiming run's task id for
// a repository or per-PR claim.
func claimTaskID(target ClaimTarget, taskID string) string {
	if target.TaskID != "" {
		return target.TaskID
	}
	return taskID
}

// recoveryLeaseSkew is how far a recovered lease may sit from now +
// LeaseDuration and still count as the fresh lease this call wrote.
//
// The server stamps lease_until = write time + LeaseDuration from its own clock,
// and the read-back runs only after the write call has returned: the write may
// have taken up to RequestTimeout before failing on the wire, and the read-back
// itself is bounded by ReadBackTimeout. Add server clock skew and scheduling,
// and the window must cover RequestTimeout + ReadBackTimeout plus a margin — a
// smaller skew rejects a write that landed and only answered slowly.
const recoveryLeaseSkew = RequestTimeout + ReadBackTimeout + 20*libtime.Second

// recoveredOwnClaim reports whether a claim read back after a failed acquire is
// the write this call made, rather than a claim that was already there.
//
// The holder alone proves nothing: this cluster's holder name is shared by every
// executor and every earlier pod of the cluster, so an old claim of this cluster
// reads as ours. Three checks together do:
//
//   - the task: a read-back whose TaskID is not the claimant this call sent is
//     another run's claim, not this write;
//   - the lease: a write that just landed carries a lease ending about now +
//     LeaseDuration, while an older claim's lease ends earlier and an expired
//     one is already past. An unreadable lease is never ours;
//   - the prior claim, when the key held one before the call: a read-back with
//     the prior token, or a lease no later than the prior's, is the old claim
//     unchanged.
//
// A read-back that fails any of these tests is treated as not recovered, so the
// caller reports the original error and no Job starts on a claim this call did
// not create.
func (m *leaseManager) recoveredOwnClaim(
	claim *Claim,
	prior *Claim,
	expectedTaskID string,
) bool {
	if !m.heldByUs(claim) {
		return false
	}
	if claim.TaskID != expectedTaskID {
		return false
	}
	if claim.LeaseUnreadable {
		return false
	}
	now := m.currentDateTime.Now()
	if !claim.LeaseUntil.After(now) {
		return false
	}
	if claim.LeaseUntil.Before(now.Add(LeaseDuration - recoveryLeaseSkew)) {
		return false
	}
	if prior != nil {
		if claim.LeaseToken == prior.LeaseToken {
			return false
		}
		if !claim.LeaseUntil.After(prior.LeaseUntil) {
			return false
		}
	}
	return true
}

// HeldClaims returns a copy of the held claims sorted by key.
func (m *leaseManager) HeldClaims() []HeldClaim {
	m.mu.Lock()
	result := make([]HeldClaim, 0, len(m.held))
	for _, held := range m.held {
		result = append(result, HeldClaim{
			Key:        held.key,
			TaskID:     held.taskID,
			LeaseToken: held.leaseToken,
			LeaseUntil: held.leaseUntil,
		})
		if held.secondKey != "" {
			result = append(result, HeldClaim{
				Key:        held.secondKey,
				TaskID:     held.taskID,
				LeaseToken: held.secondToken,
				LeaseUntil: held.leaseUntil,
			})
		}
	}
	m.mu.Unlock()
	sort.Slice(result, func(i, j int) bool { return result[i].Key < result[j].Key })
	return result
}

// Recover re-adopts, releases or fences the claims this cluster held before a
// restart.
//
// It lists rather than reading key by key, and it never acquires: a claim it
// adopts is adopted exactly as listed, with the lease token the listing
// returned. That token is the whole reason this works — the typed API can only
// renew or release a claim it holds a token for, and a restarted process has
// none of its own. Acquiring instead would be refused, because the server
// answers 409 to a live claim regardless of who asks.
func (m *leaseManager) Recover(ctx context.Context) error {
	claims, err := m.claimClient.List(ctx, m.cluster)
	if err != nil {
		countClaim("error")
		return err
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
	for _, taskID := range taskIDs {
		if err := m.recoverTaskGroup(ctx, byTask[taskID]); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	m.flushRunFailures(ctx)
	return firstErr
}

// recoverTaskGroup splits one task's listed claims into groups. A repository
// claim and a per-PR claim form one pair; any other combination is processed as
// separate single claims in sorted key order.
func (m *leaseManager) recoverTaskGroup(ctx context.Context, claims []Claim) error {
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
			return m.recoverGroup(ctx, *repoClaim, prClaim)
		}
	}
	sorted := make([]Claim, len(claims))
	copy(sorted, claims)
	sort.Slice(sorted, func(i, j int) bool {
		return claimKeyOf(sorted[i]) < claimKeyOf(sorted[j])
	})
	var firstErr error
	for i := range sorted {
		if err := m.recoverGroup(ctx, sorted[i], nil); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// recoverGroup applies the restart rule to one claim, which is either a single
// listed claim or the repository/per-PR pair. It holds the keys' locks for the
// group, so recovery of one claim never races an operation on it.
//
// A claim this manager already holds is left alone. Recovery retries in the
// background, so a later listing can contain claims this process took itself
// after boot, and an earlier attempt may have adopted claims before a later one
// failed; acting on one again would release or fence a claim the process is
// renewing — deleting the Job of a run that just started — or adopt it a second
// time, overwriting the held entry and its pending state.
func (m *leaseManager) recoverGroup(ctx context.Context, primary Claim, secondary *Claim) error {
	unlock := m.keyLocks.lock(claimKeyOf(primary), secondKeyOf(secondary))
	defer unlock()
	if heldKey, held := m.recoverHeldKey(primary, secondary); held {
		glog.V(2).Infof(
			"event=claim_recovery_skipped key=%s task=%s: the claim is held by this process",
			heldKey,
			primary.TaskID,
		)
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

// recoverHeldKey reports whether this manager already holds either claim of the
// recovery group, and returns the held key.
//
// The caller holds the group's key locks, so a concurrent ClaimPair cannot store
// a claim between this check and the action it guards. findHeld matches both the
// primary and the secondary key of a held pair.
func (m *leaseManager) recoverHeldKey(primary Claim, secondary *Claim) (string, bool) {
	key := claimKeyOf(primary)
	if _, held := m.findHeld(key); held {
		return key, true
	}
	if secondary != nil {
		secondKey := claimKeyOf(*secondary)
		if _, held := m.findHeld(secondKey); held {
			return secondKey, true
		}
	}
	return "", false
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
// The re-read is a listing, not a single-claim Read: Read refuses a claim whose
// lease_until cannot be parsed, while the listing returns it as LeaseUnreadable
// — the same view the recovery listing came from. A LeaseUnreadable claim must
// still be fenceable, and a strict Read here would fail on every attempt and
// leave it unfenced while RecoverAtStartup gave up.
func (m *leaseManager) claimUnchanged(ctx context.Context, listed Claim) (bool, error) {
	current, err := m.lookupClaim(ctx, m.cluster, targetFor(listed))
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

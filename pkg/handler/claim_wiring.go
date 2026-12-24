// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	stderrors "errors"
	"strings"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// parkWriteAttempts bounds the retries of the park's phase write. The write is
// what stops a later jobless release from letting the task run again, so a
// single failed send is worth retrying before it is reported as failed.
const parkWriteAttempts = 3

// parkWriteRetryDelay is the pause between park-write attempts. Short: the send
// is a Kafka publish, and a slow retry would stall the reconcile pass.
const parkWriteRetryDelay = 200 * time.Millisecond

// leaseManager returns this process's single lease manager, constructing it on
// first use. Only the two claim-taking modes construct one; lock mode and a
// zero-value or otherwise unparsed mode fail closed instead of building a
// manager nothing asked for.
//
// A construction failure is cached for the process lifetime. That is deliberate:
// the inputs are fixed at startup (the injected factory and the cluster name),
// so a retry would fail identically on every dispatch and only add log noise.
// In `on` the cached error fails closed; in `shadow` it fails open, which is the
// mode's contract.
func (h *taskEventHandler) leaseManager(ctx context.Context) (claim.LeaseManager, error) {
	if h.lockEnabled {
		return nil, errors.Errorf(
			ctx,
			"lock mode takes no claim: no lease manager constructed",
		)
	}
	if !h.claimMode.TakesClaim() {
		return nil, errors.Errorf(
			ctx,
			"claim mode %q takes no claim: no lease manager constructed",
			h.claimMode,
		)
	}
	h.claimManagerOnce.Do(func() {
		h.claimManager, h.claimManagerErr = h.createLeaseManager(ctx)
	})
	return h.claimManager, h.claimManagerErr
}

// createLeaseManager builds the process's lease manager from the injected
// factory. It is called at most once, from leaseManager's sync.Once.
func (h *taskEventHandler) createLeaseManager(
	ctx context.Context,
) (claim.LeaseManager, error) {
	if h.claimRefClientFactory == nil {
		return nil, errors.Errorf(
			ctx,
			"claim ref client factory is nil for claim mode %q",
			h.claimMode,
		)
	}
	refClient := h.claimRefClientFactory()
	if refClient == nil {
		return nil, errors.Errorf(
			ctx,
			"claim ref client factory returned nil for claim mode %q",
			h.claimMode,
		)
	}
	// The lease manager reaches every claim through the typed client. A nil
	// factory, or a factory that builds nothing, is a construction failure: the
	// manager has no fallback, because falling back to the git-rest ref client
	// would put reads on one service and writes on another.
	if h.claimClientFactory == nil {
		return nil, errors.Errorf(
			ctx,
			"claim client factory is nil for claim mode %q",
			h.claimMode,
		)
	}
	claimClient := h.claimClientFactory()
	if claimClient == nil {
		return nil, errors.Errorf(
			ctx,
			"claim client factory returned nil for claim mode %q",
			h.claimMode,
		)
	}
	// The fence and restart recovery act on a Job. A mode that takes a claim must
	// never run them against the loud unmanaged control, so a nil injection is a
	// construction failure rather than a silent no-op.
	jobControl := h.claimJobControl
	if jobControl == nil {
		return nil, errors.Errorf(
			ctx,
			"claim job control is nil for claim mode %q",
			h.claimMode,
		)
	}
	manager, err := claim.NewLeaseManager(
		h.cluster,
		claimClient,
		jobControl,
		h.currentDateTime,
		libtime.NewWaiterDuration(),
		h,
	)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "create claim lease manager")
	}
	// Assigned only after the manager constructed, so a failed construction
	// leaves the fields nil rather than half-wiring the handler. The two stores
	// share refClient but keep separate ref namespaces.
	h.redriveStore = claim.NewRedriveStreakStore(refClient, h.currentDateTime)
	h.redriveReasons = claim.NewRedriveReasonStore(refClient, h.currentDateTime)
	h.claimSchemeGuard = claim.NewSchemeGuard(refClient, h.cluster, h.currentDateTime)
	// Built here, under the same sync.Once as the manager, so a handler that
	// takes no claim never allocates it and every claim failure has one.
	h.claimAbsent = newClaimAbsentTracker()
	return manager, nil
}

// acquireSpawnClaim takes this executor's lease for the task immediately before
// the Job is created. It reports whether the spawn may proceed. Claim failures
// are recorded by the claim package and never returned: the next dispatch pass
// that would have spawned this task retries.
func (h *taskEventHandler) acquireSpawnClaim(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
) bool {
	if h.claimMode == pkg.ClaimModeOff {
		// No claim is attempted at all, so this spawn proceeds without one and
		// must be counted as such — otherwise acquired + unclaimed + fail_open
		// silently under-counts the fleet's spawns by every mode-off instance.
		metrics.CountSpawnClaim(metrics.SpawnClaimResultModeOff, metrics.SpawnClaimStageNone)
		return true
	}
	manager, err := h.leaseManager(ctx)
	if err != nil {
		return h.claimFailureDecision(ctx, task, "lease_manager", err)
	}
	// The scheme guard runs before any ref is derived or written. A mismatch
	// means this cluster derives different key strings from its peers, so a claim
	// it takes would exclude nobody: the peer claims its own ref for the same
	// task and both run. Refusing is the whole point — no claim is written, so a
	// matching cluster is free to take the work.
	//
	// claimFailureDecision, not a bare false, is what keeps shadow honest: shadow
	// takes claims without ever blocking a dispatch, so there the refusal skips
	// the write and lets the spawn through, which is exactly its contract.
	if guard := h.claimSchemeGuard; guard != nil {
		if guardErr := guard.Check(ctx); guardErr != nil {
			return h.claimFailureDecision(ctx, task, "claim_scheme", guardErr)
		}
	}
	primary, secondary, fallback, err := h.spawnClaimKey(ctx, task)
	if err != nil {
		return h.claimFailureDecision(ctx, task, "derive_key", err)
	}
	if fallback {
		metrics.ClaimKeyFallbackTotal.Inc()
		owner, repo := claimOwnerRepo(task)
		glog.Warningf(
			"event=claim_key_fallback task=%s repo=%s/%s",
			task.TaskIdentifier, owner, repo,
		)
	}
	_, claimErr := manager.ClaimPair(ctx, primary, secondary, string(task.TaskIdentifier))
	if claimErr == nil {
		h.noteClaimSuccess(task.TaskIdentifier)
		logClaimAcquired(primary, task.TaskIdentifier)
		return true
	}
	if stderrors.Is(claimErr, claim.ErrLeaseConflict) {
		// One takeover attempt against the listed claim. A live lease (including
		// one inside the takeover grace) and a lost compare-and-swap race both
		// leave the key with its current owner; the claim package has already
		// counted conflict / takeover_too_early / taken_over / error.
		takeover, takeoverErr := manager.TakeoverPair(
			ctx,
			primary,
			secondary,
			string(task.TaskIdentifier),
		)
		if takeoverErr == nil {
			// Another executor owned this task's claim and its lease had lapsed.
			// The Config decides whether that work may run a second time here.
			//
			// Only `on` may park. Shadow's contract is to take claims without
			// ever blocking a dispatch, and parking there would be worse than a
			// violation: the task is written to human_review, this cluster keeps
			// the claim, and the next pass's Takeover fails against its own live
			// lease, so claimFailureDecision proceeds and a Job is created for the
			// task that was just parked.
			// A takeover of a task this cluster never ran is not a second run:
			// rerunOnLostClaim answers "may this agent run a task a previous
			// owner already ran", and a takeover that displaced no claim has no
			// previous owner to ask about. attributablePriorRun owns that test.
			if h.claimMode == pkg.ClaimModeOn &&
				config.LostClaimAction() == agentv1.ParkAfterLostClaim &&
				attributablePriorRun(takeover, task) {
				h.parkAfterLostClaim(ctx, primary, takeoverPreviousHolder(takeover), task)
				return false
			}
			h.noteClaimSuccess(task.TaskIdentifier)
			logClaimAcquired(primary, task.TaskIdentifier)
			return true
		}
		return h.claimFailureDecision(ctx, task, "takeover", takeoverErr)
	}
	return h.claimFailureDecision(ctx, task, "claim", claimErr)
}

// spawnClaimKey derives the claim keys this task lives at. It is one function so
// the claim write and the spawn marker can never disagree about which key the
// task is held under.
func (h *taskEventHandler) spawnClaimKey(
	ctx context.Context,
	task lib.Task,
) (primary string, secondary string, fallback bool, err error) {
	owner, repo := claimOwnerRepo(task)
	return claim.DeriveClaimKeysWithBody(
		ctx,
		string(task.Frontmatter.TaskType()),
		string(task.TaskIdentifier),
		owner,
		repo,
		string(task.Content),
	)
}

// markClaimSpawned records that this holder created the task's Job, so a peer
// that takes the claim over can tell a real run from a holder that only held the
// key — without reading its own vault copy, which may not have absorbed the run
// yet.
//
// Every failure is logged and swallowed: the Job is already running, and losing
// the marker only leaves the peer with the evidence it had before. Failing the
// spawn over it would strand work that is in fact in flight.
func (h *taskEventHandler) markClaimSpawned(ctx context.Context, task lib.Task) {
	if h.lockEnabled || h.claimMode == pkg.ClaimModeOff {
		return
	}
	manager, err := h.leaseManager(ctx)
	if err != nil {
		return
	}
	primary, _, _, err := h.spawnClaimKey(ctx, task)
	if err != nil {
		glog.Warningf(
			"event=claim_marker_failed task=%s error=%v", task.TaskIdentifier, err,
		)
		return
	}
	if err := manager.MarkSpawned(ctx, primary); err != nil {
		glog.Warningf(
			"event=claim_marker_failed key=%s task=%s error=%v", primary, task.TaskIdentifier, err,
		)
	}
}

// claimOwnerRepo reads the task's single `repo` frontmatter key, which carries
// "<owner>/<name>". A missing or malformed value yields empty components;
// DeriveClaimKey ignores them for task types that are not repo-keyed and
// rejects them for the ones that are.
func claimOwnerRepo(task lib.Task) (string, string) {
	// `repo` is the documented source and wins when present.
	if raw, ok := task.Frontmatter.String("repo"); ok {
		if owner, repo, split := splitOwnerRepo(raw); split {
			return owner, repo
		}
	}
	// Every pr-review task the GitHub watcher creates carries `clone_url`
	// instead of `repo` (9,779 of 9,779 in the OpenClaw vault, 2026-10-22), so
	// without this fallback every one of them failed key derivation and, in
	// on mode, would fail closed and never run.
	if raw, ok := task.Frontmatter.String("clone_url"); ok {
		if owner, repo, parsed := ownerRepoFromCloneURL(raw); parsed {
			return owner, repo
		}
	}
	return "", ""
}

// splitOwnerRepo splits "<owner>/<name>", rejecting an empty or partial value.
func splitOwnerRepo(raw string) (string, string, bool) {
	idx := strings.Index(raw, "/")
	if idx <= 0 || idx == len(raw)-1 {
		return "", "", false
	}
	return raw[:idx], raw[idx+1:], true
}

// ownerRepoFromCloneURL extracts owner and repo from an https, ssh:// or
// scp-style (git@host:owner/repo) clone URL, with an optional ".git" suffix and
// trailing slash. Anything else is rejected so the caller keeps failing loudly.
func ownerRepoFromCloneURL(raw string) (string, string, bool) {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimSuffix(raw, "/")
	raw = strings.TrimSuffix(raw, ".git")
	var path string
	switch {
	case strings.Contains(raw, "://"):
		rest := raw[strings.Index(raw, "://")+3:]
		if at := strings.Index(rest, "@"); at >= 0 {
			rest = rest[at+1:]
		}
		slash := strings.Index(rest, "/")
		if slash < 0 {
			return "", "", false
		}
		path = rest[slash+1:]
	case strings.HasPrefix(raw, "git@"):
		colon := strings.Index(raw, ":")
		if colon < 0 {
			return "", "", false
		}
		path = raw[colon+1:]
	default:
		return "", "", false
	}
	return splitOwnerRepo(path)
}

// attributablePriorRun reports whether a lost-claim park is justified: the
// takeover displaced a claim that named a previous holder, and the task carries
// evidence that a Job ran here.
//
// TakeoverResult.PreviousTaskID is non-empty only when TakeoverPair replaced a
// listed claim (pkg/claim/lease_manager.go:859, :912). On its create path it is
// "" because no claim existed to replace (:827, :837), so no previous holder
// exists to have run the task and rerunOnLostClaim has nothing to decide.
//
// The two clauses catch different non-runs. PreviousTaskID catches the takeover
// that displaced nobody — all 9 measured parked_lost_claim records had an empty
// holder beside a stale job_started_at and an empty current_job, which is why the
// guard parked work whose only claim had just been created here.
//
// The second clause prefers the displaced claim's own spawn marker, which the
// previous holder wrote after creating its Job. That is the evidence a peer can
// trust: it travels on the claim, the one artefact both clusters share, while
// taskShowsPriorRun reads this cluster's vault copy — which lags the peer's run
// and made the guard fail open on two measured ids (cd1cd68a, 026edb30).
// taskShowsPriorRun stays as the fallback for claims written before the marker
// existed, and for a marker write that failed.
func attributablePriorRun(takeover *claim.TakeoverResult, task lib.Task) bool {
	return takeoverPreviousHolder(takeover) != "" &&
		(takeoverPreviousSpawnedAt(takeover) != "" || taskShowsPriorRun(task))
}

// takeoverPreviousSpawnedAt reads the displaced claim's spawn marker. A non-empty
// value proves the previous holder created a Job; empty proves nothing, which is
// why it is combined with the task's own evidence rather than trusted alone.
func takeoverPreviousSpawnedAt(takeover *claim.TakeoverResult) string {
	if takeover == nil {
		return ""
	}
	return takeover.PreviousSpawnedAt
}

// taskShowsPriorRun reports whether the task carries evidence that some
// executor already ran it: a non-empty current_job or job_started_at.
//
// It exists because rerunOnLostClaim guards a *second* run. A claim conflict
// proves only that another holder had the key, not that a Job was ever created
// for this task — a non-owning cluster can acquire the claim and then skip the
// spawn, which leaves the key held with nothing behind it. Parking on that
// conflict alone writes human_review onto a task that never ran, and the
// assignee clear the human_review chokepoint applies then makes the task
// permanently unspawnable. Both fields are absent on a task that has never been
// dispatched, so either one present is the evidence that a rerun decision
// actually applies.
func taskShowsPriorRun(task lib.Task) bool {
	if currentJob, ok := task.Frontmatter.String("current_job"); ok && currentJob != "" {
		return true
	}
	if startedAt, ok := task.Frontmatter.String("job_started_at"); ok && startedAt != "" {
		return true
	}
	return false
}

// takeoverPreviousHolder reads the previous holder from a takeover result. A nil
// result is impossible on a nil error today, but the park must never panic on a
// manager that returns one; an unknown holder renders as "unavailable".
func takeoverPreviousHolder(takeover *claim.TakeoverResult) string {
	if takeover == nil {
		return ""
	}
	return takeover.PreviousTaskID
}

// parkAfterLostClaim stops a task whose claim another executor took over, when
// its Config says the agent must not run a second time. The caller returns false
// either way, so no Job is created here.
//
// The phase write is retried, because returning false without it is not
// fail-safe on its own: the takeover left this cluster holding the claim, and
// releaseJoblessClaims drops a held claim whose Job has been absent for
// JoblessGrace (300 s). A task still in a spawnable phase is then claimed fresh
// and runs a second time — exactly what the Config forbids. The success line is
// logged only once the write lands, so the log never reports a park that did
// not happen; a write that never lands is logged as an error and counted.
func (h *taskEventHandler) parkAfterLostClaim(
	ctx context.Context,
	key string,
	previousHolder string,
	task lib.Task,
) {
	var err error
	for attempt := 1; attempt <= parkWriteAttempts; attempt++ {
		if err = h.resultPublisher.PublishParkLostClaim(
			ctx,
			task,
			pkg.ParkReasonLostClaim,
			key,
			previousHolder,
		); err == nil {
			glog.Infof("event=parked_lost_claim key=%s task=%s", key, task.TaskIdentifier)
			metrics.ParkedLostClaimTotal.WithLabelValues("parked").Inc()
			return
		}
		if attempt == parkWriteAttempts {
			break
		}
		select {
		case <-ctx.Done():
			// Cancelled — shutdown, or the reconcile pass timeout. Stop rather
			// than burn the remaining attempts against a dead context and then
			// report a failure that is ours, not the broker's. Not counted as
			// failed: the park did not fail, the pass did.
			glog.Warningf(
				"event=parked_lost_claim_cancelled key=%s task=%s error=%v",
				key, task.TaskIdentifier, err,
			)
			return
		case <-time.After(parkWriteRetryDelay):
		}
	}
	glog.Errorf(
		"event=parked_lost_claim_failed key=%s task=%s attempts=%d error=%v",
		key, task.TaskIdentifier, parkWriteAttempts, err,
	)
	metrics.ParkedLostClaimTotal.WithLabelValues("failed").Inc()
}

// logClaimAcquired records one successful spawn claim, whether it was taken by
// a fresh Claim or by a Takeover after a conflict. The counter is the half that
// makes the log line countable after the log has rotated away.
func logClaimAcquired(key string, taskID lib.TaskIdentifier) {
	metrics.CountSpawnClaim(metrics.SpawnClaimResultAcquired, metrics.SpawnClaimStageNone)
	glog.Infof("event=claim_acquired key=%s task=%s", key, taskID)
}

// claimFailureDecision logs a claim failure and reports whether the spawn may
// proceed: shadow proceeds, on fails closed. The claim package has already
// incremented executor_claim_total for every request it made; this function
// must not increment that, because a second increment would double-count a
// single request.
//
// It does increment executor_spawn_claim_total, which is a different question:
// whether this spawn proceeded holding a claim. The two outcomes are the same
// decision under different modes and are deliberately split, because a
// fail-open spawn is otherwise indistinguishable from one that held a claim.
//
// A repeated non-retryable 404 is the one failure that must not be retried
// forever: the vault is saying the task does not exist, so no later pass will
// change its answer. recordClaimFailure counts the streak and evicts the record
// once the ambiguity of a fresh write has expired.
func (h *taskEventHandler) claimFailureDecision(
	ctx context.Context,
	task lib.Task,
	stage string,
	err error,
) bool {
	glog.Warningf(
		"event=claim_failed stage=%s mode=%s task=%s error=%v",
		stage, h.claimMode, task.TaskIdentifier, err,
	)
	h.recordClaimFailure(ctx, task, err)
	if h.claimMode == pkg.ClaimModeShadow {
		metrics.CountSpawnClaim(metrics.SpawnClaimResultFailOpen, stage)
		return true
	}
	metrics.CountSpawnClaim(metrics.SpawnClaimResultUnclaimed, stage)
	return false
}

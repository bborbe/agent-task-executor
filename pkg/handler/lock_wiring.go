// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	stderrors "errors"
	"net/url"
	"strings"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/vault/pkg/domain"
	"github.com/golang/glog"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

// Lock timing constants. They are not configuration: the start budget and the
// pre-take floor are sized around the 70 s take and its two 15 s resolution
// checks, and the skew margin keeps the lock valid past the Job's deadline.
const (
	lockSkewMargin       = 120 * time.Second
	lockStartBudget      = 240 * time.Second
	lockMinTakeRemaining = 210 * time.Second
	lockResolutionCalls  = 2
	lockReleaseTimeout   = 10 * time.Second
)

// lockTakeResult is the confirmed take of this executor's own lock_id, before
// the post-take status, phase and deadline checks.
type lockTakeResult struct {
	jobName    string
	lockID     string
	validUntil time.Time
	takeStatus string
	takePhase  string
}

// takeTaskFileLockLocked runs takeTaskFileLock under the per-task claim-release
// lock, as the claim path holds it around acquireSpawnClaim.
func (h *taskEventHandler) takeTaskFileLockLocked(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	lockID string,
) *lockTakeResult {
	unlockClaim := h.lockClaimRelease(task.TaskIdentifier)
	defer unlockClaim()
	return h.takeTaskFileLock(ctx, task, config, lockID)
}

// spawnLockedOutcome runs the post-take spawn and disarms the lock release when
// a Job was created. keepReservation and releaseLock are the caller's variables,
// so the caller's defer stays the single release path.
func (h *taskEventHandler) spawnLockedOutcome(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
	lockRes *lockTakeResult,
	lockID string,
	keepReservation *bool,
	releaseLock *bool,
) (spawnOutcome, error) {
	jobName, spawned, err := h.spawnWithTaskFileLock(
		ctx, task, config, claim, lockRes, lockID,
		func(jobName string) {
			*keepReservation = true
			*releaseLock = false
		},
	)
	if jobName != "" {
		*keepReservation = true
		*releaseLock = false
	}
	if err != nil || !spawned {
		return spawnOutcomeSuppressed, err
	}
	return spawnOutcomeSpawned, nil
}

// spawnWithTaskFileLock runs the post-take checks and, when they admit, the
// Job create. It runs after the blanket release defer is armed in
// spawnIfNeededClaimed, so every refusal here releases the lock by id. The
// onJobCreated callback disarms that release as soon as the Job exists, before
// any later step can panic.
func (h *taskEventHandler) spawnWithTaskFileLock(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
	lockRes *lockTakeResult,
	lockID string,
	onJobCreated func(jobName string),
) (string, bool, error) {
	if ctx.Err() != nil {
		h.recordLockTakeShutdown(task, lockID)
		return "", false, nil
	}
	lockInfo := h.finishLockTake(task, config, lockRes)
	if lockInfo == nil {
		return "", false, nil
	}
	if ctx.Err() != nil {
		h.recordLockTakeShutdown(task, lockID)
		return "", false, nil
	}
	return h.spawnWithReservation(ctx, task, config, claim, lockInfo, onJobCreated)
}

// recordLockTakeShutdown logs and counts a take whose start context was
// cancelled before a Job was created. The blanket defer releases the lock.
func (h *taskEventHandler) recordLockTakeShutdown(task lib.Task, lockID string) {
	glog.Warningf(
		"event=lock_take_failed task=%s lock_id=%s reason=context_cancelled",
		task.TaskIdentifier, lockID,
	)
	metrics.LockTotal("failed").Inc()
}

// takeTaskFileLock takes the task-file lock through the manager. It returns a
// result only when this executor's own lock_id is confirmed on the remote; a
// refusal, a failed take or an unresolved take returns nil after logging and
// counting its outcome.
func (h *taskEventHandler) takeTaskFileLock(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	lockID string,
) *lockTakeResult {
	taskID := string(task.TaskIdentifier)
	if ctx.Err() != nil {
		h.recordLockTakeShutdown(task, lockID)
		return nil
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) < lockMinTakeRemaining {
		glog.Warningf(
			"event=lock_take_failed task=%s lock_id=%s reason=start_deadline",
			taskID, lockID,
		)
		metrics.LockTotal("failed").Inc()
		return nil
	}

	takeStarted := h.currentDateTime.Now().Time()
	budget := int64(effectiveLockConfig(config).EffectiveRunDeadlineSeconds())
	validUntil := takeStarted.Add(time.Duration(budget)*time.Second + lockSkewMargin)
	jobName := spawner.JobName(task, takeStarted)

	owner, repo := claimOwnerRepo(task)
	keys, fallback, err := lock.DeriveKeys(
		ctx,
		string(task.Frontmatter.TaskType()),
		taskID,
		owner,
		repo,
		string(task.Content),
	)
	if err != nil {
		glog.Warningf(
			"event=lock_take_failed task=%s lock_id=%s stage=derive_key err=%v",
			taskID, lockID, err,
		)
		metrics.LockTotal("failed").Inc()
		return nil
	}
	if fallback {
		metrics.ClaimKeyFallbackTotal.Inc()
		glog.Warningf(
			"event=lock_key_fallback task=%s repo=%s/%s",
			task.TaskIdentifier, owner, repo,
		)
	}

	takeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lock.TakeTimeout)
	held, err := h.lockManager.Take(takeCtx, taskID, lock.Lock{
		Cluster:    h.cluster,
		Job:        jobName,
		ID:         lockID,
		ValidUntil: validUntil,
		Keys:       keys,
	})
	cancel()
	if err == nil {
		status, phase := "", ""
		if held != nil {
			status, phase = held.TakeStatus, held.TakePhase
		}
		return &lockTakeResult{
			jobName:    jobName,
			lockID:     lockID,
			validUntil: validUntil,
			takeStatus: status,
			takePhase:  phase,
		}
	}

	return h.handleLockTakeError(
		ctx, task, jobName, lockID, takeStarted, validUntil, err,
	)
}

// handleLockTakeError maps a failed take to its outcome: an unavailable take
// is resolved, a held or conflicting take is refused, and every other error is
// a failed take.
func (h *taskEventHandler) handleLockTakeError(
	ctx context.Context,
	task lib.Task,
	jobName string,
	lockID string,
	takeStarted time.Time,
	validUntil time.Time,
	err error,
) *lockTakeResult {
	switch {
	case stderrors.Is(err, lock.ErrLockUnavailable):
		return h.resolveUnavailableLockTake(ctx, task, jobName, lockID, takeStarted, validUntil)
	case stderrors.Is(err, lock.ErrLockHeld), stderrors.Is(err, lock.ErrLockConflict):
		h.recordLockConflict(ctx, task, err)
		return nil
	case stderrors.Is(err, lock.ErrLockBadRequest), stderrors.Is(err, lock.ErrLockNotFound):
		glog.Warningf(
			"event=lock_take_failed task=%s lock_id=%s err=%v",
			task.TaskIdentifier, lockID, err,
		)
		metrics.LockTotal("failed").Inc()
		return nil
	default:
		glog.Warningf(
			"event=lock_take_failed task=%s lock_id=%s err=%v",
			task.TaskIdentifier, lockID, err,
		)
		metrics.LockTotal("failed").Inc()
		return nil
	}
}

// recordLockConflict logs a refused take after reading the holder's lock_job,
// falling back to the HeldError's lock id and keys when the check fails.
func (h *taskEventHandler) recordLockConflict(
	ctx context.Context,
	task lib.Task,
	takeErr error,
) {
	lockJob := ""
	lockID := ""
	var lockKeys []string
	var heldErr *lock.HeldError
	if stderrors.As(takeErr, &heldErr) {
		lockID = heldErr.LockID
		lockKeys = heldErr.LockKeys
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lock.CheckTimeout)
	state, err := h.lockManager.Check(checkCtx, string(task.TaskIdentifier))
	cancel()
	if err == nil && state != nil {
		lockJob = state.LockJob
		if state.LockID != "" {
			lockID = state.LockID
		}
	}
	h.recordLockRefused(task, lockJob, lockID, lockKeys)
}

// recordLockRefused logs one refused lock take and counts it.
func (h *taskEventHandler) recordLockRefused(
	task lib.Task,
	lockJob string,
	lockID string,
	lockKeys []string,
) {
	glog.Warningf(
		"event=lock_refused task=%s lock_job=%s lock_id=%s lock_keys=%s",
		task.TaskIdentifier, lockJob, lockID, strings.Join(lockKeys, ","),
	)
	metrics.LockTotal("refused").Inc()
}

// resolveUnavailableLockTake resolves an unavailable take by re-checking the
// remote lock at most lockResolutionCalls times. Own lock id resolves the take;
// another holder refuses; a clean check or an unresolved result hands the take
// to the manager's cleanup loop and refuses.
func (h *taskEventHandler) resolveUnavailableLockTake(
	ctx context.Context,
	task lib.Task,
	jobName string,
	lockID string,
	takeStarted time.Time,
	validUntil time.Time,
) *lockTakeResult {
	taskID := string(task.TaskIdentifier)
	for attempt := 0; attempt < lockResolutionCalls; attempt++ {
		checkCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			lock.CheckTimeout,
		)
		state, err := h.lockManager.Check(checkCtx, taskID)
		cancel()
		if err != nil {
			continue
		}
		if state == nil {
			state = &lock.State{}
		}
		switch {
		case state.LockID != "" && state.LockID == lockID:
			return &lockTakeResult{
				jobName:    jobName,
				lockID:     lockID,
				validUntil: validUntil,
				takeStatus: state.Status,
				takePhase:  state.Phase,
			}
		case state.LockID != "":
			h.recordLockRefused(task, state.LockJob, state.LockID, nil)
			return nil
		default:
			h.handOffUnresolvedTake(task, lockID, takeStarted, validUntil)
			return nil
		}
	}
	h.handOffUnresolvedTake(task, lockID, takeStarted, validUntil)
	return nil
}

// handOffUnresolvedTake hands an unresolved take to the manager's cleanup loop
// and refuses the spawn. The defer is unarmed, so the cleanup loop owns the
// release rather than this spawn.
func (h *taskEventHandler) handOffUnresolvedTake(
	task lib.Task,
	lockID string,
	takeStarted time.Time,
	validUntil time.Time,
) {
	h.lockManager.AddUnresolved(string(task.TaskIdentifier), lockID, takeStarted, validUntil)
	glog.Warningf(
		"event=lock_take_failed task=%s lock_id=%s reason=unresolved",
		task.TaskIdentifier, lockID,
	)
	metrics.LockTotal("failed").Inc()
}

// finishLockTake applies the post-take status, phase and deadline checks and
// returns the LockInfo passed to SpawnJob, or nil when the spawn must stop.
func (h *taskEventHandler) finishLockTake(
	task lib.Task,
	config *pkg.AgentConfiguration,
	res *lockTakeResult,
) *spawner.LockInfo {
	taskID := string(task.TaskIdentifier)
	if IsTerminalStatus(domain.TaskStatus(res.takeStatus)) {
		glog.Infof(
			"event=lock_stale_task task=%s lock_id=%s status=%s",
			taskID, res.lockID, res.takeStatus,
		)
		metrics.LockTotal("stale_task").Inc()
		return nil
	}
	// The phase the spawn was decided for is the task view's current phase, not
	// trigger_scope: that is the phase the previous Job was started for and lags
	// a task that has advanced past planning. A real change between this
	// decision and the take still differs from the remote phase and is refused.
	expectedPhase := taskPhase(task)
	if res.takePhase != expectedPhase {
		glog.Infof(
			"event=lock_phase_moved task=%s lock_id=%s phase=%s expected_phase=%s",
			taskID, res.lockID, res.takePhase, expectedPhase,
		)
		metrics.LockTotal("phase_moved").Inc()
		return nil
	}
	now := h.currentDateTime.Now().Time()
	deadlineSeconds := h.lockDeadlineSeconds(task, config, res.validUntil, now)
	if deadlineSeconds < lock.MinRunSeconds {
		glog.Warningf(
			"event=lock_expired_before_start task=%s lock_id=%s deadline=%d",
			taskID, res.lockID, deadlineSeconds,
		)
		metrics.LockTotal("expired_before_start").Inc()
		return nil
	}
	return &spawner.LockInfo{
		JobName:         res.jobName,
		ID:              res.lockID,
		ValidUntil:      res.validUntil,
		TakeStatus:      res.takeStatus,
		TakePhase:       res.takePhase,
		CheckURL:        h.lockCheckURL(taskID),
		SecretName:      h.lockSecretName,
		DeadlineSeconds: deadlineSeconds,
	}
}

// lockDeadlineSeconds caps the Job deadline so it ends before the lock does,
// and by the run window that admitted the task when one is configured.
func (h *taskEventHandler) lockDeadlineSeconds(
	task lib.Task,
	config *pkg.AgentConfiguration,
	validUntil time.Time,
	now time.Time,
) int64 {
	effective := effectiveLockConfig(config)
	deadline := int64(effective.EffectiveRunDeadlineSeconds())
	remaining := int64(validUntil.Add(-lockSkewMargin).Sub(now) / time.Second)
	if remaining < deadline {
		deadline = remaining
	}
	if windowRemaining, ok := pkg.SecondsUntilRunWindowClose(
		now,
		pkg.EffectiveRunWindow(task, effective.RunWindow),
	); ok && int64(windowRemaining) < deadline {
		deadline = int64(windowRemaining)
	}
	return deadline
}

// lockCheckURL returns the vault-api lock check endpoint for taskID.
func (h *taskEventHandler) lockCheckURL(taskID string) string {
	return strings.TrimRight(h.lockBaseURL, "/") +
		"/api/v1/tasks/" + url.PathEscape(taskID) + "/lock"
}

// effectiveLockConfig returns config, or a zero configuration when nil, so the
// deadline helpers can use the effective defaults.
func effectiveLockConfig(config *pkg.AgentConfiguration) pkg.AgentConfiguration {
	if config == nil {
		return pkg.AgentConfiguration{}
	}
	return *config
}

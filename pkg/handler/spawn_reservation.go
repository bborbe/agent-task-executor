// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	libk8s "github.com/bborbe/k8s"
	"github.com/golang/glog"
	"github.com/google/uuid"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

// spawnReservation is a place held for one task's start between admission and
// the Job showing up in the active list. It counts toward the assignee's
// concurrency cap while the claim runs outside the per-assignee spawn lock and
// until the created Job is seen in the active list, and it stops a second start
// of the same task from running while the first is in flight.
type spawnReservation struct {
	assignee  string
	namespace libk8s.Namespace
	// admission is the cap decision the reservation was granted under; nil when
	// the assignee is uncapped. The pre-Job re-check compares the fresh active
	// set and reservations against it.
	admission *concurrencyAdmission
	// spawnedAt and jobName are set once SpawnJob returned the Job's name.
	spawnedAt time.Time
	jobName   string
}

// addSpawnReservation records a reservation for task. The caller holds the
// per-assignee spawn lock and has already checked that no reservation exists
// for the task.
func (h *taskEventHandler) addSpawnReservation(
	taskID lib.TaskIdentifier,
	assignee string,
	namespace libk8s.Namespace,
	admission *concurrencyAdmission,
) {
	h.spawnReservationsMu.Lock()
	defer h.spawnReservationsMu.Unlock()
	if h.spawnReservations == nil {
		h.spawnReservations = make(map[lib.TaskIdentifier]*spawnReservation)
	}
	h.spawnReservations[taskID] = &spawnReservation{
		assignee:  assignee,
		namespace: namespace,
		admission: admission,
	}
}

// hasSpawnReservation reports whether task already holds a reservation, i.e. a
// start for it is already in flight. The caller holds the per-assignee spawn
// lock.
func (h *taskEventHandler) hasSpawnReservation(taskID lib.TaskIdentifier) bool {
	h.spawnReservationsMu.Lock()
	defer h.spawnReservationsMu.Unlock()
	_, ok := h.spawnReservations[taskID]
	return ok
}

// releaseSpawnReservation frees the task's reservation. It is a no-op when the
// task holds none (for example after the Job was seen in the active list).
func (h *taskEventHandler) releaseSpawnReservation(taskID lib.TaskIdentifier) {
	h.spawnReservationsMu.Lock()
	defer h.spawnReservationsMu.Unlock()
	delete(h.spawnReservations, taskID)
}

// markSpawnReservationSpawned records the created Job on the task's reservation,
// so a reconcile can read the Job's active state while it is not in the active
// list.
func (h *taskEventHandler) markSpawnReservationSpawned(
	taskID lib.TaskIdentifier,
	jobName string,
) {
	h.spawnReservationsMu.Lock()
	defer h.spawnReservationsMu.Unlock()
	if reservation, ok := h.spawnReservations[taskID]; ok {
		reservation.jobName = jobName
		reservation.spawnedAt = h.currentDateTime.Now().Time()
	}
}

// spawnReservationAdmission returns the cap decision the task's reservation was
// granted under. ok is false when the task holds no reservation.
func (h *taskEventHandler) spawnReservationAdmission(
	taskID lib.TaskIdentifier,
) (*concurrencyAdmission, bool) {
	h.spawnReservationsMu.Lock()
	defer h.spawnReservationsMu.Unlock()
	reservation, ok := h.spawnReservations[taskID]
	if !ok {
		return nil, false
	}
	return reservation.admission, true
}

// reservationCount returns how many reservations are held for assignee in
// namespace. These count as running toward the concurrency cap.
func (h *taskEventHandler) reservationCount(assignee string, namespace libk8s.Namespace) int {
	h.spawnReservationsMu.Lock()
	defer h.spawnReservationsMu.Unlock()
	count := 0
	for _, reservation := range h.spawnReservations {
		if reservation.assignee == assignee && reservation.namespace == namespace {
			count++
		}
	}
	return count
}

// reconcileSpawnReservations frees the reservations for assignee in namespace
// that the active set now accounts for, and those whose Job is no longer
// active. The caller holds the per-assignee spawn lock and passes the fresh
// active set.
//
// A reservation whose claim is still in flight (spawnedAt zero) is owned by its
// goroutine, which releases it on error, panic or timeout, so this function
// never expires it. For a reservation whose Job was created but is not in the
// active list, the Job's active state is read by task id: an active Job keeps
// the reservation (the list may lag), while a Job that is gone or terminal frees
// it at once — a terminal Job retained for ttlSecondsAfterFinished must not pin
// a concurrency slot or block a same-task re-spawn until it is deleted.
func (h *taskEventHandler) reconcileSpawnReservations(
	ctx context.Context,
	namespace libk8s.Namespace,
	assignee string,
	activeSet map[lib.TaskIdentifier]bool,
) {
	type jobToCheck struct {
		taskID  lib.TaskIdentifier
		jobName string
	}

	h.spawnReservationsMu.Lock()
	toCheck := make([]jobToCheck, 0, len(h.spawnReservations))
	for taskID, reservation := range h.spawnReservations {
		if reservation.assignee != assignee || reservation.namespace != namespace {
			continue
		}
		// The active list now accounts for this Job: the reservation has done its
		// job and must be dropped so the Job is not counted twice.
		if activeSet[taskID] {
			delete(h.spawnReservations, taskID)
			continue
		}
		if reservation.spawnedAt.IsZero() {
			continue
		}
		toCheck = append(toCheck, jobToCheck{taskID: taskID, jobName: reservation.jobName})
	}
	h.spawnReservationsMu.Unlock()

	for _, candidate := range toCheck {
		active, err := h.jobSpawner.IsJobActive(ctx, namespace, candidate.taskID)
		if err != nil {
			// Fail closed: an unreadable Job keeps the reservation.
			glog.Warningf(
				"event=spawn_reservation_job_read_failed task=%s job=%s err=%v",
				candidate.taskID, candidate.jobName, err,
			)
			continue
		}
		if active {
			continue
		}
		h.releaseSpawnReservation(candidate.taskID)
	}
}

// stopForActiveJob reports whether the spawn must stop because an active Job
// already exists for the task, or because the active-Job read was denied. The
// error is non-nil only when the read failed for another reason.
func (h *taskEventHandler) stopForActiveJob(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
) (bool, error) {
	active, err := h.isJobActive(ctx, task, config)
	if err != nil {
		if h.handleJobLookupDenied(err) {
			return true, nil
		}
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		return true, err
	}
	if active {
		glog.V(3).Infof("skip task %s: active job exists", task.TaskIdentifier)
		metrics.TaskEventsTotal.WithLabelValues("skipped_active_job").Inc()
		return true, nil
	}
	return false, nil
}

// reserveSpawnSlot runs the pre-claim gates under the per-assignee spawn lock
// and reserves a place for the task when every gate admits. The lock is
// released on return, before the slow claim runs, so one task's claim cannot
// hold up another start of the same assignee. It returns reserved=true only
// when the caller may continue with the reservation held; otherwise outcome and
// err are the result to return.
func (h *taskEventHandler) reserveSpawnSlot(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
) (bool, spawnOutcome, error) {
	if config != nil {
		defer h.lockAssigneeSpawn(config.Assignee)()
	}

	// The active-Job read also reconciles this assignee's reservations against
	// the fresh active set; it must run before the reservation check below so a
	// reservation for a finished Job never blocks a new start of the task.
	if stop, err := h.stopForActiveJob(ctx, task, config); stop || err != nil {
		return false, spawnOutcomeSuppressed, err
	}

	// A reservation already held for this task means another start of it is in
	// flight; a second Job for the same task must never be created.
	if h.hasSpawnReservation(task.TaskIdentifier) {
		glog.V(3).Infof("skip task %s: start already in flight", task.TaskIdentifier)
		metrics.TaskEventsTotal.WithLabelValues("skipped_start_in_flight").Inc()
		return false, spawnOutcomeSuppressed, nil
	}

	// A task waiting for a person is not started again: its latest saved result
	// is needs_input and no operator re-delegation has changed it since. This
	// sits on every spawn path (Kafka event, reconcile, deferred respawn) and
	// before the park matrix, whose needs_input row assumes the cleared assignee
	// alone stops the spawn. See waitingForNeedsInput.
	if waitingForNeedsInput(task) {
		glog.V(2).Infof(
			"event=skip_needs_input task=%s phase=%s trigger_count=%d",
			task.TaskIdentifier,
			taskPhase(task),
			task.Frontmatter.TriggerCount(),
		)
		metrics.TaskEventsTotal.WithLabelValues("skipped_needs_input").Inc()
		return false, spawnOutcomeSuppressed, nil
	}

	// Suppress inside the write-back grace, park past it — one clock, one call.
	if h.suppressOrPark(ctx, task) {
		return false, spawnOutcomeSuppressed, nil
	}

	// The last bound, and the only one that covers every path — see
	// maxConsecutiveRedrives.
	if h.redriveStreakCapped(ctx, task) {
		return false, spawnOutcomeCapped, nil
	}

	admission, capped, err := h.deferIfNotAdmitted(ctx, task, config, claim)
	if err != nil {
		if h.handleJobLookupDenied(err) {
			return false, spawnOutcomeSuppressed, nil
		}
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		return false, spawnOutcomeSuppressed, err
	}
	if capped {
		return false, spawnOutcomeSuppressed, nil
	}

	// Scoped trigger budget: check only. The counter write is published by
	// recordTriggerSpawn after SpawnJob succeeds, so an infrastructure failure
	// cannot burn one of the task's attempts.
	if suppress, err := h.triggerBudgetRefusesSpawn(ctx, task); suppress {
		return false, spawnOutcomeSuppressed, err
	}

	// The last two refusals before the claim, together: the claim epoch and the
	// vault index. See finalSpawnRefusals.
	if h.finalSpawnRefusals(ctx, task, claim) {
		return false, spawnOutcomeSuppressed, nil
	}

	if config != nil && config.Assignee != "" {
		namespace, err := h.jobNamespaceForTask(ctx, config, task.TaskIdentifier)
		if err != nil {
			metrics.TaskEventsTotal.WithLabelValues("error").Inc()
			return false, spawnOutcomeSuppressed, err
		}
		h.addSpawnReservation(task.TaskIdentifier, config.Assignee, namespace, admission)
	}
	return true, spawnOutcomeSpawned, nil
}

// spawnWithReservation re-takes the per-assignee spawn lock after the claim,
// re-checks the active Job and the concurrency cap immediately before the Job
// is created, and creates it. The lock is released before the claim marker and
// the spawn notification, which write to the vault. The caller holds the task's
// reservation; a false return leaves the reservation for the caller to release.
func (h *taskEventHandler) spawnWithReservation(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
	lock *spawner.LockInfo,
	onJobCreated func(jobName string),
) (string, bool, error) {
	// Generated once per spawn and threaded through the Job env and the
	// frontmatter notification.
	sessionID := uuid.NewString()
	spawnAt := h.currentDateTime.Now().Time()

	jobName, spawned, err := h.createJobWithLock(ctx, task, config, claim, sessionID, lock)
	if jobName != "" {
		// The Job exists now; a lock-mode caller disarms its release before any
		// later step (reservation bookkeeping, claim marker, spawn notification)
		// can panic, so a panic cannot delete the lock of a running Job.
		if onJobCreated != nil {
			onJobCreated(jobName)
		}
		h.markSpawnReservationSpawned(task.TaskIdentifier, jobName)
	}
	if err != nil || !spawned {
		return jobName, spawned, err
	}

	// The Job exists from here on, so the claim may carry the marker that tells a
	// peer taking it over that this holder actually ran the task. Deliberately
	// after SpawnJob and before finishSpawn: a marker written at acquisition would
	// claim a Job that does not exist, which is the defect the guard's own
	// evidence rule exists to reject. Both run outside the per-assignee lock,
	// which is held only around the active-Job re-check, the cap re-check and
	// SpawnJob. Lock mode writes no claim ref, so it skips the marker.
	if !h.lockEnabled {
		h.markClaimSpawned(ctx, task)
	}
	if err := h.finishSpawn(ctx, task, config, jobName, sessionID, spawnAt); err != nil {
		return jobName, false, err
	}
	return jobName, true, nil
}

// createJobWithLock runs the pre-Job re-checks and the Job create under the
// per-assignee spawn lock.
func (h *taskEventHandler) createJobWithLock(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
	sessionID string,
	lock *spawner.LockInfo,
) (string, bool, error) {
	if config != nil {
		defer h.lockAssigneeSpawn(config.Assignee)()
	}

	if stop, err := h.stopForActiveJob(ctx, task, config); stop || err != nil {
		return "", false, err
	}

	admitted, err := h.recheckConcurrencyAdmission(ctx, task, config, claim)
	if err != nil {
		if h.handleJobLookupDenied(err) {
			return "", false, nil
		}
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		return "", false, err
	}
	if !admitted {
		return "", false, nil
	}

	return h.createJob(ctx, task, config, sessionID, lock)
}

// releaseSpawnClaim releases the lease claim of a spawn that ended without a
// Job. The caller has taken the claim and did not create a Job (a refused
// re-check, an error, a cancelled context or a panic). The pending marker is
// cleared first so the release is not skipped as spawn-pending, and the release
// runs on a context that survives the caller's cancellation: a cancelled
// reconcile pass must still drop its claim, or the task blocks its own retry
// until the jobless grace expires (300 s).
func (h *taskEventHandler) releaseSpawnClaim(ctx context.Context, taskID lib.TaskIdentifier) {
	if h.claimMode == pkg.ClaimModeOff {
		return
	}
	releaseCtx := context.WithoutCancel(ctx)
	unlockRelease := h.lockClaimRelease(taskID)
	h.clearSpawnPending(taskID)
	h.releaseTaskClaimLocked(releaseCtx, taskID)
	unlockRelease()
}

// createJob creates the K8s Job for a task whose claim is already held. The
// caller holds the in-flight marker across this call and the per-assignee spawn
// lock. A SpawnJob error releases the claim at once: a claim taken for a Job
// that was never created must not stay held.
func (h *taskEventHandler) createJob(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	sessionID string,
	lock *spawner.LockInfo,
) (string, bool, error) {
	// The Job deadline is capped by the window that admitted the task, so a task
	// with its own window is not cut off at the agent's window close.
	spawnConfig := *config
	spawnConfig.RunWindow = pkg.EffectiveRunWindow(task, config.RunWindow)
	jobName, err := h.jobSpawner.SpawnJob(ctx, task, spawnConfig, sessionID, lock)
	if err != nil {
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		// Every SpawnJob error but one precedes the Job create, and an
		// AlreadyExists answer is success; the accepted window is a lost Create
		// response, where the Job exists and this release drops its claim until
		// the lease expires.
		h.releaseSpawnClaim(ctx, task.TaskIdentifier)
		return "", false, errors.Wrapf(
			ctx,
			&spawnJobError{err: err},
			"spawn job for task %s failed",
			task.TaskIdentifier,
		)
	}
	return jobName, true, nil
}

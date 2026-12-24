// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	libk8s "github.com/bborbe/k8s"
	"github.com/golang/glog"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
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
// so a reconcile can read the Job by name while it is not in the active list.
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
// that the active set now accounts for, and those whose Job is gone. The caller
// holds the per-assignee spawn lock and passes the fresh active set.
//
// A reservation whose claim is still in flight (spawnedAt zero) is owned by its
// goroutine, which releases it on error, panic or timeout, so this function
// never expires it. For a reservation whose Job was created but is not in the
// active list, the Job is read by name: it stays held while the Job still
// exists (the list may lag, or the Job may be terminal but not yet deleted) and
// is freed once the Job is gone.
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
		exists, err := h.jobSpawner.JobExists(ctx, namespace, candidate.jobName)
		if err != nil {
			// Fail closed: an unreadable Job keeps the reservation.
			glog.Warningf(
				"event=spawn_reservation_job_read_failed task=%s job=%s err=%v",
				candidate.taskID, candidate.jobName, err,
			)
			continue
		}
		if exists {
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

// spawnWithReservation re-takes the per-assignee spawn lock after the claim and
// re-checks the active Job and the concurrency cap immediately before the Job
// is created, then creates it. The caller holds the task's reservation; a
// false return leaves the reservation for the caller to release.
func (h *taskEventHandler) spawnWithReservation(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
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

	return h.spawnClaimedJob(ctx, task, config)
}

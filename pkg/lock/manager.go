// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock

import (
	"context"
	stderrors "errors"
	"sort"
	"sync"
	"time"

	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/bborbe/vault/pkg/domain"
	"github.com/golang/glog"

	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

//counterfeiter:generate -o ../../mocks/lock_manager.go --fake-name FakeLockManager . Manager

// Manager owns this executor's held locks, the unresolved-take cleanup and the
// release retry loop for one process.
type Manager interface {
	// Take calls Client.Take and records the held lock on 200.
	Take(ctx context.Context, taskID string, lock Lock) (*HeldLock, error)
	// Check calls Client.Check.
	Check(ctx context.Context, taskID string) (*State, error)
	// Release releases the held lock for taskID by its id.
	Release(ctx context.Context, taskID string) error
	// ReleaseByID releases a lock by its id, whether or not the manager holds it
	// (the 503-resolution path and the shutdown release use it).
	ReleaseByID(ctx context.Context, taskID, lockID string) error
	// ReleaseFromJob releases (or holds) a lock using the values from the Job's
	// annotations, so a restarted executor and a Job that ended while it was away
	// release the same way. succeeded=true holds until the result lands or an upper
	// limit; succeeded=false releases immediately by lockID.
	ReleaseFromJob(
		ctx context.Context,
		taskID, lockID string,
		lockValidUntil time.Time,
		takeStatus, takePhase string,
		succeeded bool,
		completedAt time.Time,
	) error
	// AddUnresolved hands a take whose outcome was unknown to the cleanup loop.
	AddUnresolved(taskID, lockID string, takeStarted, validUntil time.Time)
	// Held returns the held lock for taskID, if any.
	Held(taskID string) (HeldLock, bool)
	// Tick runs one pass of the release retry loop, the success hold and the
	// unresolved-take cleanup.
	Tick(ctx context.Context) error
	// Run ticks every PollInterval until ctx is done.
	Run(ctx context.Context) error
}

// HeldLock is the manager's view of a lock it holds.
type HeldLock struct {
	TaskID     string
	LockID     string
	ValidUntil time.Time
	JobName    string
	TakeStatus string
	TakePhase  string
	// Succeeded is set by ReleaseFromJob(succeeded=true); CompletedAt is the Job's
	// completion time.
	Succeeded   bool
	CompletedAt time.Time
}

// heldLockRecord is the manager's internal state for one held or pending lock.
type heldLockRecord struct {
	HeldLock
	releasePending bool
}

// unresolvedTake is one take whose outcome was unknown, waiting for the cleanup
// loop to release or drop it.
type unresolvedTake struct {
	taskID      string
	lockID      string
	takeStarted time.Time
	validUntil  time.Time
}

// NewManager constructs a Manager. waiter is used only by Run; tests pass
// libtime.NewWaiterDuration() or the counterfeiter fake.
func NewManager(
	client Client,
	currentDateTime libtime.CurrentDateTimeGetter,
	waiter libtime.WaiterDuration,
) Manager {
	return &manager{
		client:          client,
		currentDateTime: currentDateTime,
		waiter:          waiter,
		held:            map[string]*heldLockRecord{},
		unresolved:      map[string]*unresolvedTake{},
		released:        map[string]time.Time{},
		pending:         map[string]*pendingRelease{},
		successHolds:    map[string]*HeldLock{},
		releasing:       map[string]struct{}{},
	}
}

// pendingRelease is one failed release kept for Tick's retry loop, keyed by
// its own lock id so a newer lock held for the same task never hides it.
type pendingRelease struct {
	taskID     string
	lockID     string
	validUntil time.Time
}

// releasedZeroRetention bounds how long a released lock id with no known end
// time stays in the released map, so the map cannot grow for the process
// lifetime when the release came through ReleaseByID.
const releasedZeroRetention = time.Hour

type manager struct {
	// mu guards the held, unresolved, released, pending, successHolds and
	// releasing maps and every field of the values in them. It is a state lock
	// only and is never held across a network call: a 70 s release must not
	// block Take or another Release.
	mu              sync.Mutex
	client          Client
	currentDateTime libtime.CurrentDateTimeGetter
	waiter          libtime.WaiterDuration
	held            map[string]*heldLockRecord
	unresolved      map[string]*unresolvedTake
	// released remembers lock ids already released until their ValidUntil passes
	// (or the bounded retention when the end time is unknown), so a re-delivered
	// Job event does not send a second DELETE.
	released map[string]time.Time
	// pending holds failed releases keyed by lock id, independent of the held
	// record, so a newer lock for the same task never hides an older one.
	pending map[string]*pendingRelease
	// successHolds holds succeeded Jobs' locks keyed by lock id, so a success
	// hold never overwrites a different lock currently held for the task.
	successHolds map[string]*HeldLock
	// releasing marks lock ids with a DELETE in flight, so concurrent callers do
	// not send a second DELETE for the same lock id.
	releasing map[string]struct{}
}

// Take calls Client.Take and records the held lock on success.
func (m *manager) Take(ctx context.Context, taskID string, lock Lock) (*HeldLock, error) {
	state, err := m.client.Take(ctx, taskID, lock)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "take lock for task %s", taskID)
	}
	if state == nil {
		state = &State{}
	}
	record := &heldLockRecord{HeldLock: HeldLock{
		TaskID:     taskID,
		LockID:     lock.ID,
		ValidUntil: lock.ValidUntil,
		JobName:    lock.Job,
		TakeStatus: state.Status,
		TakePhase:  state.Phase,
	}}
	m.mu.Lock()
	m.held[taskID] = record
	result := record.HeldLock
	m.mu.Unlock()
	glog.Infof("event=lock_taken task=%s lock_id=%s job=%s", taskID, lock.ID, lock.Job)
	metrics.LockTotal("taken").Inc()
	return &result, nil
}

// Check calls Client.Check.
func (m *manager) Check(ctx context.Context, taskID string) (*State, error) {
	state, err := m.client.Check(ctx, taskID)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "check lock for task %s", taskID)
	}
	return state, nil
}

// beginRelease marks lockID as having a DELETE in flight. It returns false when
// the id is already released or another DELETE for it is in flight, so a
// concurrent caller never sends a second DELETE for the same lock id.
func (m *manager) beginRelease(lockID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.released[lockID]; ok {
		return false
	}
	if _, ok := m.releasing[lockID]; ok {
		return false
	}
	m.releasing[lockID] = struct{}{}
	return true
}

// endRelease clears the in-flight marker set by beginRelease.
func (m *manager) endRelease(lockID string) {
	m.mu.Lock()
	delete(m.releasing, lockID)
	m.mu.Unlock()
}

// isRetryableReleaseError reports whether a release error keeps the release
// pending for retry. A wrong id, a bad request or a missing lock is terminal.
func isRetryableReleaseError(err error) bool {
	return err != nil &&
		!stderrors.Is(err, ErrLockIDMismatch) &&
		!stderrors.Is(err, ErrLockBadRequest) &&
		!stderrors.Is(err, ErrLockNotFound)
}

// Release releases the held lock for taskID by its id. An unknown taskID is a
// no-op.
func (m *manager) Release(ctx context.Context, taskID string) error {
	m.mu.Lock()
	record, ok := m.held[taskID]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	lockID := record.LockID
	validUntil := record.ValidUntil
	m.mu.Unlock()
	if lockID == "" {
		return nil
	}
	if !m.beginRelease(lockID) {
		return nil
	}
	err := m.client.Release(ctx, taskID, lockID)
	m.applyReleaseOutcome(taskID, lockID, validUntil, err)
	m.endRelease(lockID)
	return nil
}

// ReleaseByID releases a lock by its id without consulting the held map. An
// empty lockID sends nothing.
func (m *manager) ReleaseByID(ctx context.Context, taskID, lockID string) error {
	if lockID == "" {
		return nil
	}
	if !m.beginRelease(lockID) {
		return nil
	}
	err := m.client.Release(ctx, taskID, lockID)
	m.applyReleaseOutcome(taskID, lockID, time.Time{}, err)
	m.endRelease(lockID)
	return nil
}

// ReleaseFromJob releases or holds a lock using the Job's annotation values.
func (m *manager) ReleaseFromJob(
	ctx context.Context,
	taskID, lockID string,
	lockValidUntil time.Time,
	takeStatus, takePhase string,
	succeeded bool,
	completedAt time.Time,
) error {
	if lockID == "" {
		return nil
	}
	m.mu.Lock()
	if _, released := m.released[lockID]; released {
		m.mu.Unlock()
		return nil
	}
	if succeeded && !completedAt.IsZero() {
		m.storeSuccessHoldLocked(taskID, lockID, lockValidUntil, takeStatus, takePhase, completedAt)
		m.mu.Unlock()
		return nil
	}
	m.mu.Unlock()
	if !m.beginRelease(lockID) {
		return nil
	}
	err := m.client.Release(ctx, taskID, lockID)
	m.applyReleaseOutcome(taskID, lockID, lockValidUntil, err)
	m.endRelease(lockID)
	return nil
}

// storeSuccessHoldLocked records a succeeded Job's lock for the success hold.
// The hold is keyed by its own lock id, and it updates the per-task held record
// only when that record is absent or names the same lock id, so it never
// overwrites a different lock currently held for the task. The caller holds
// m.mu.
func (m *manager) storeSuccessHoldLocked(
	taskID, lockID string,
	lockValidUntil time.Time,
	takeStatus, takePhase string,
	completedAt time.Time,
) {
	if _, pending := m.pending[lockID]; pending {
		return
	}
	jobName := ""
	if existing, ok := m.held[taskID]; ok && existing.LockID == lockID {
		jobName = existing.JobName
	}
	hold := &HeldLock{
		TaskID:      taskID,
		LockID:      lockID,
		ValidUntil:  lockValidUntil,
		JobName:     jobName,
		TakeStatus:  takeStatus,
		TakePhase:   takePhase,
		Succeeded:   true,
		CompletedAt: completedAt,
	}
	m.successHolds[lockID] = hold
	if existing, ok := m.held[taskID]; !ok || existing.LockID == lockID {
		m.held[taskID] = &heldLockRecord{HeldLock: *hold}
	}
}

// AddUnresolved hands a take whose outcome was unknown to the cleanup loop.
func (m *manager) AddUnresolved(taskID, lockID string, takeStarted, validUntil time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unresolved[unresolvedKey(taskID, lockID)] = &unresolvedTake{
		taskID:      taskID,
		lockID:      lockID,
		takeStarted: takeStarted,
		validUntil:  validUntil,
	}
}

func unresolvedKey(taskID, lockID string) string {
	return taskID + "\x00" + lockID
}

// Held returns the held lock for taskID, if any.
func (m *manager) Held(taskID string) (HeldLock, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	record, ok := m.held[taskID]
	if !ok {
		return HeldLock{}, false
	}
	return record.HeldLock, true
}

// applyReleaseOutcome maps one Release result to the held state, logs it and
// counts it. It returns nil for every outcome; a retryable failure is kept for
// Tick's pending-release loop.
func (m *manager) applyReleaseOutcome(
	taskID, lockID string,
	fallbackValidUntil time.Time,
	releaseErr error,
) {
	m.mu.Lock()
	record, hasRecord := m.held[taskID]
	matching := hasRecord && record.LockID == lockID
	jobName := ""
	validUntil := fallbackValidUntil
	if matching {
		jobName = record.JobName
		if !record.ValidUntil.IsZero() {
			validUntil = record.ValidUntil
		}
	}
	if hold, ok := m.successHolds[lockID]; ok && jobName == "" {
		jobName = hold.JobName
	}
	if p, ok := m.pending[lockID]; ok && validUntil.IsZero() {
		validUntil = p.validUntil
	}
	switch {
	case releaseErr == nil:
		if matching {
			delete(m.held, taskID)
		}
		delete(m.pending, lockID)
		delete(m.successHolds, lockID)
		if validUntil.IsZero() {
			validUntil = m.currentDateTime.Now().Time().Add(releasedZeroRetention)
		}
		m.released[lockID] = validUntil
		m.mu.Unlock()
		glog.Infof("event=lock_released task=%s lock_id=%s job=%s", taskID, lockID, jobName)
		metrics.LockTotal("released").Inc()
		return
	case stderrors.Is(releaseErr, ErrLockIDMismatch),
		stderrors.Is(releaseErr, ErrLockBadRequest),
		stderrors.Is(releaseErr, ErrLockNotFound):
		if matching {
			delete(m.held, taskID)
		}
		delete(m.pending, lockID)
		delete(m.successHolds, lockID)
		m.mu.Unlock()
		glog.Warningf(
			"event=lock_release_mismatch task=%s lock_id=%s job=%s", taskID, lockID, jobName,
		)
		metrics.LockTotal("release_mismatch").Inc()
		return
	default:
		m.markReleasePendingLocked(taskID, lockID, validUntil, matching, record)
		delete(m.successHolds, lockID)
		m.mu.Unlock()
		glog.Warningf(
			"event=lock_release_pending task=%s lock_id=%s job=%s", taskID, lockID, jobName,
		)
		metrics.LockTotal("release_pending").Inc()
		return
	}
}

// markReleasePendingLocked keeps the entry for Tick's pending-release loop. The
// pending map is keyed by lock id, so a failed release is retried even when a
// newer lock is held for the same task; the held record is updated only when it
// is absent or names the same lock id. The caller holds m.mu.
func (m *manager) markReleasePendingLocked(
	taskID, lockID string,
	validUntil time.Time,
	matching bool,
	record *heldLockRecord,
) {
	pendingValidUntil := validUntil
	if pendingValidUntil.IsZero() {
		pendingValidUntil = m.currentDateTime.Now().Time().Add(releasedZeroRetention)
	}
	m.pending[lockID] = &pendingRelease{
		taskID:     taskID,
		lockID:     lockID,
		validUntil: pendingValidUntil,
	}
	if matching && record != nil {
		record.releasePending = true
		if record.ValidUntil.IsZero() && !validUntil.IsZero() {
			record.ValidUntil = validUntil
		}
		return
	}
	if existing, exists := m.held[taskID]; exists {
		if existing.LockID == lockID {
			existing.releasePending = true
			if existing.ValidUntil.IsZero() && !validUntil.IsZero() {
				existing.ValidUntil = validUntil
			}
		}
		// A different lock is held for this task; leave it untouched. The
		// pending map still owns the retry of this lock id.
		return
	}
	m.held[taskID] = &heldLockRecord{
		HeldLock: HeldLock{
			TaskID:     taskID,
			LockID:     lockID,
			ValidUntil: validUntil,
		},
		releasePending: true,
	}
}

// Tick runs one pass of the pending-release retry, the success hold and the
// unresolved-take cleanup. It always returns nil; per-entry failures are logged,
// counted and kept pending.
func (m *manager) Tick(ctx context.Context) error {
	m.pruneReleased()
	if ctx.Err() != nil {
		return nil
	}
	m.retryPendingReleases(ctx)
	if ctx.Err() != nil {
		return nil
	}
	m.processSuccessHolds(ctx)
	if ctx.Err() != nil {
		return nil
	}
	m.processUnresolved(ctx)
	return nil
}

// pruneReleased forgets released lock ids whose ValidUntil has passed. A zero
// ValidUntil is kept until process end.
func (m *manager) pruneReleased() {
	now := m.currentDateTime.Now().Time()
	m.mu.Lock()
	defer m.mu.Unlock()
	for lockID, validUntil := range m.released {
		if !validUntil.IsZero() && !now.Before(validUntil) {
			delete(m.released, lockID)
		}
	}
}

// retryPendingReleases retries the DELETE of entries whose release failed.
func (m *manager) retryPendingReleases(ctx context.Context) {
	m.mu.Lock()
	lockIDs := sortedPendingLockIDs(m.pending)
	m.mu.Unlock()
	for _, lockID := range lockIDs {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		pending, ok := m.pending[lockID]
		if !ok {
			m.mu.Unlock()
			continue
		}
		snapshot := *pending
		m.mu.Unlock()
		now := m.currentDateTime.Now().Time()
		if !snapshot.validUntil.IsZero() && !now.Before(snapshot.validUntil) {
			m.dropExpiredLock(snapshot.taskID, snapshot.lockID)
			continue
		}
		if !m.beginRelease(snapshot.lockID) {
			continue
		}
		err := m.client.Release(ctx, snapshot.taskID, snapshot.lockID)
		m.applyReleaseOutcome(snapshot.taskID, snapshot.lockID, snapshot.validUntil, err)
		m.endRelease(snapshot.lockID)
	}
}

// dropExpiredLock removes an expired held, pending or success-hold entry
// without sending a DELETE.
func (m *manager) dropExpiredLock(taskID, lockID string) {
	m.mu.Lock()
	dropped := false
	jobName := ""
	if record, ok := m.held[taskID]; ok && record.LockID == lockID {
		jobName = record.JobName
		delete(m.held, taskID)
		dropped = true
	}
	if _, ok := m.pending[lockID]; ok {
		delete(m.pending, lockID)
		dropped = true
	}
	if _, ok := m.successHolds[lockID]; ok {
		delete(m.successHolds, lockID)
		dropped = true
	}
	m.mu.Unlock()
	if !dropped {
		return
	}
	glog.Infof("event=lock_expired task=%s lock_id=%s job=%s", taskID, lockID, jobName)
	metrics.LockTotal("expired").Inc()
}

// processSuccessHolds evaluates the success hold of every succeeded lock.
func (m *manager) processSuccessHolds(ctx context.Context) {
	m.mu.Lock()
	lockIDs := sortedSuccessHoldIDs(m.successHolds)
	m.mu.Unlock()
	for _, lockID := range lockIDs {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		hold, ok := m.successHolds[lockID]
		if !ok {
			m.mu.Unlock()
			continue
		}
		snapshot := *hold
		m.mu.Unlock()
		m.processSuccessHold(ctx, snapshot)
	}
}

// terminalStatuses and terminalPhases are the task states after which no
// cluster spawns the task again. They mirror the executor's own terminal sets
// (pkg/handler/task_event_handler.go terminalStatuses and
// pkg/handler/task_event_handler_phases.go terminalPhases).
//
// A succeeded Job's lock is released only when the fetched task state is one of
// these, never on an arbitrary status or phase change: an intermediate result
// write (e.g. phase ai_review while status is still in_progress) is not the
// Job's last write, and releasing there let another cluster start the task
// again before the final verdict landed (2026-12-29, bborbe/agent-task-executor
// #342: release 08:46:28Z, final verdict 08:46:37Z, sun's next lock 08:46:47Z).
var terminalStatuses = map[domain.TaskStatus]struct{}{
	domain.TaskStatusCompleted: {},
	domain.TaskStatusAborted:   {},
}

var terminalPhases = map[domain.TaskPhase]struct{}{
	domain.TaskPhaseHumanReview: {},
	domain.TaskPhaseDone:        {},
}

// isTerminalTaskState reports whether the fetched task state is one the
// executor never spawns again: a terminal status or a terminal phase.
func isTerminalTaskState(state *State) bool {
	if _, ok := terminalStatuses[domain.TaskStatus(state.Status)]; ok {
		return true
	}
	_, ok := terminalPhases[domain.TaskPhase(state.Phase)]
	return ok
}

// processSuccessHold evaluates one succeeded lock's hold. It releases the lock
// only once the fetched task state is terminal (the Job's last result write is
// on the remote), or when the SuccessGrace or ValidUntil upper limit is reached.
func (m *manager) processSuccessHold(ctx context.Context, snapshot HeldLock) {
	now := m.currentDateTime.Now().Time()
	if !snapshot.ValidUntil.IsZero() && !now.Before(snapshot.ValidUntil) {
		m.dropExpiredLock(snapshot.TaskID, snapshot.LockID)
		return
	}
	if !now.Before(snapshot.CompletedAt.Add(SuccessGrace)) {
		m.releaseSnapshot(ctx, snapshot)
		return
	}
	state, err := m.client.Check(ctx, snapshot.TaskID)
	if err != nil {
		glog.V(2).Infof(
			"event=lock_success_check_failed task=%s lock_id=%s error=%v",
			snapshot.TaskID, snapshot.LockID, err,
		)
		return
	}
	if state == nil {
		return
	}
	if isTerminalTaskState(state) {
		m.releaseSnapshot(ctx, snapshot)
	}
}

// releaseSnapshot releases a snapshot's lock and applies the outcome mapping.
func (m *manager) releaseSnapshot(ctx context.Context, snapshot HeldLock) {
	if !m.beginRelease(snapshot.LockID) {
		return
	}
	err := m.client.Release(ctx, snapshot.TaskID, snapshot.LockID)
	m.applyReleaseOutcome(snapshot.TaskID, snapshot.LockID, snapshot.ValidUntil, err)
	m.endRelease(snapshot.LockID)
}

// processUnresolved cleans up takes whose outcome was unknown.
func (m *manager) processUnresolved(ctx context.Context) {
	m.mu.Lock()
	keys := sortedUnresolvedKeys(m.unresolved)
	m.mu.Unlock()
	for _, key := range keys {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		entry, ok := m.unresolved[key]
		if !ok {
			m.mu.Unlock()
			continue
		}
		snapshot := *entry
		m.mu.Unlock()
		m.processUnresolvedEntry(ctx, key, snapshot)
	}
}

// processUnresolvedEntry polls one unresolved take once.
func (m *manager) processUnresolvedEntry(ctx context.Context, key string, entry unresolvedTake) {
	now := m.currentDateTime.Now().Time()
	if !entry.validUntil.IsZero() && !now.Before(entry.validUntil) {
		m.dropUnresolved(key, entry)
		return
	}
	state, err := m.client.Check(ctx, entry.taskID)
	if err != nil {
		glog.V(2).Infof(
			"event=lock_unresolved_check_failed task=%s lock_id=%s error=%v",
			entry.taskID, entry.lockID, err,
		)
		return
	}
	if state == nil {
		state = &State{}
	}
	switch {
	case entry.lockID != "" && state.LockID == entry.lockID:
		if !m.beginRelease(entry.lockID) {
			// Another DELETE for this lock id is in flight; keep the unresolved
			// entry for the next tick so the outcome is still observed.
			return
		}
		releaseErr := m.client.Release(ctx, entry.taskID, entry.lockID)
		if releaseErr == nil {
			m.applyReleaseOutcome(entry.taskID, entry.lockID, entry.validUntil, nil)
			m.endRelease(entry.lockID)
			if m.removeUnresolved(key) {
				glog.Infof(
					"event=lock_unresolved_released task=%s lock_id=%s",
					entry.taskID, entry.lockID,
				)
				metrics.LockTotal("unresolved_released").Inc()
			}
			return
		}
		if isRetryableReleaseError(releaseErr) {
			m.endRelease(entry.lockID)
			// Keep the unresolved entry: the next tick re-checks the remote and
			// retries the release, even when another lock is held for the task.
			glog.Warningf(
				"event=lock_release_pending task=%s lock_id=%s job=",
				entry.taskID, entry.lockID,
			)
			metrics.LockTotal("release_pending").Inc()
			return
		}
		m.applyReleaseOutcome(entry.taskID, entry.lockID, entry.validUntil, releaseErr)
		m.endRelease(entry.lockID)
		m.removeUnresolved(key)
	case state.LockID != "":
		m.dropUnresolved(key, entry)
	case !now.Before(entry.takeStarted.Add(CleanCheckTrustAfter)):
		m.dropUnresolved(key, entry)
	}
}

// dropUnresolved removes an unresolved entry and counts it as dropped.
func (m *manager) dropUnresolved(key string, entry unresolvedTake) {
	if !m.removeUnresolved(key) {
		return
	}
	glog.Infof("event=lock_unresolved_dropped task=%s lock_id=%s", entry.taskID, entry.lockID)
	metrics.LockTotal("unresolved_dropped").Inc()
}

func (m *manager) removeUnresolved(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.unresolved[key]; !ok {
		return false
	}
	delete(m.unresolved, key)
	return true
}

// Run ticks every PollInterval until ctx is done. It starts no goroutine.
func (m *manager) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := m.Tick(ctx); err != nil {
			glog.Warningf("lock manager tick failed: %v", err)
		}
		if err := m.waiter.Wait(ctx, PollInterval); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func sortedPendingLockIDs(pending map[string]*pendingRelease) []string {
	ids := make([]string, 0, len(pending))
	for id := range pending {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func sortedSuccessHoldIDs(holds map[string]*HeldLock) []string {
	ids := make([]string, 0, len(holds))
	for id := range holds {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func sortedUnresolvedKeys(unresolved map[string]*unresolvedTake) []string {
	keys := make([]string, 0, len(unresolved))
	for key := range unresolved {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

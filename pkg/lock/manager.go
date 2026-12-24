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
	}
}

type manager struct {
	// mu guards the held, unresolved and released maps and every field of the
	// values in them. It is a state lock only and is never held across a network
	// call: a 70 s release must not block Take or another Release.
	mu              sync.Mutex
	client          Client
	currentDateTime libtime.CurrentDateTimeGetter
	waiter          libtime.WaiterDuration
	held            map[string]*heldLockRecord
	unresolved      map[string]*unresolvedTake
	// released remembers lock ids already released until their ValidUntil passes
	// (or until process end when ValidUntil is zero), so a re-delivered Job event
	// does not send a second DELETE.
	released map[string]time.Time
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
	err := m.client.Release(ctx, taskID, lockID)
	m.applyReleaseOutcome(taskID, lockID, validUntil, err)
	return nil
}

// ReleaseByID releases a lock by its id without consulting the held map. An
// empty lockID sends nothing.
func (m *manager) ReleaseByID(ctx context.Context, taskID, lockID string) error {
	if lockID == "" {
		return nil
	}
	err := m.client.Release(ctx, taskID, lockID)
	m.applyReleaseOutcome(taskID, lockID, time.Time{}, err)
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
	err := m.client.Release(ctx, taskID, lockID)
	m.applyReleaseOutcome(taskID, lockID, lockValidUntil, err)
	return nil
}

// storeSuccessHoldLocked records a succeeded Job's lock for the success hold.
// The caller holds m.mu.
func (m *manager) storeSuccessHoldLocked(
	taskID, lockID string,
	lockValidUntil time.Time,
	takeStatus, takePhase string,
	completedAt time.Time,
) {
	jobName := ""
	releasePending := false
	if existing, ok := m.held[taskID]; ok && existing.LockID == lockID {
		jobName = existing.JobName
		releasePending = existing.releasePending
	}
	m.held[taskID] = &heldLockRecord{
		HeldLock: HeldLock{
			TaskID:      taskID,
			LockID:      lockID,
			ValidUntil:  lockValidUntil,
			JobName:     jobName,
			TakeStatus:  takeStatus,
			TakePhase:   takePhase,
			Succeeded:   true,
			CompletedAt: completedAt,
		},
		releasePending: releasePending,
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
	switch {
	case releaseErr == nil:
		if matching {
			delete(m.held, taskID)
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
		m.mu.Unlock()
		glog.Warningf(
			"event=lock_release_mismatch task=%s lock_id=%s job=%s", taskID, lockID, jobName,
		)
		metrics.LockTotal("release_mismatch").Inc()
		return
	default:
		m.markReleasePendingLocked(taskID, lockID, validUntil, matching, record)
		m.mu.Unlock()
		glog.Warningf(
			"event=lock_release_pending task=%s lock_id=%s job=%s", taskID, lockID, jobName,
		)
		metrics.LockTotal("release_pending").Inc()
		return
	}
}

// markReleasePendingLocked keeps the entry for Tick's pending-release loop. The
// caller holds m.mu.
func (m *manager) markReleasePendingLocked(
	taskID, lockID string,
	validUntil time.Time,
	matching bool,
	record *heldLockRecord,
) {
	if matching {
		record.releasePending = true
		if record.ValidUntil.IsZero() && !validUntil.IsZero() {
			record.ValidUntil = validUntil
		}
		return
	}
	if _, exists := m.held[taskID]; exists {
		// A different lock is held for this task; leave it untouched rather than
		// overwriting it with this stale pending release.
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
	taskIDs := sortedHeldTaskIDs(m.held)
	m.mu.Unlock()
	for _, taskID := range taskIDs {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		record, ok := m.held[taskID]
		if !ok || !record.releasePending || record.LockID == "" {
			m.mu.Unlock()
			continue
		}
		lockID := record.LockID
		validUntil := record.ValidUntil
		m.mu.Unlock()
		now := m.currentDateTime.Now().Time()
		if !validUntil.IsZero() && !now.Before(validUntil) {
			m.dropExpiredHeld(taskID, lockID)
			continue
		}
		err := m.client.Release(ctx, taskID, lockID)
		m.applyReleaseOutcome(taskID, lockID, validUntil, err)
	}
}

// dropExpiredHeld removes an expired held entry without sending a DELETE.
func (m *manager) dropExpiredHeld(taskID, lockID string) {
	m.mu.Lock()
	record, ok := m.held[taskID]
	dropped := false
	jobName := ""
	if ok && record.LockID == lockID {
		jobName = record.JobName
		delete(m.held, taskID)
		dropped = true
	}
	m.mu.Unlock()
	if !dropped {
		return
	}
	glog.Infof("event=lock_expired task=%s lock_id=%s job=%s", taskID, lockID, jobName)
	metrics.LockTotal("expired").Inc()
}

// processSuccessHolds evaluates the success hold of every held succeeded lock.
func (m *manager) processSuccessHolds(ctx context.Context) {
	m.mu.Lock()
	taskIDs := sortedHeldTaskIDs(m.held)
	m.mu.Unlock()
	for _, taskID := range taskIDs {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		record, ok := m.held[taskID]
		if !ok || !record.Succeeded || record.releasePending {
			m.mu.Unlock()
			continue
		}
		snapshot := record.HeldLock
		m.mu.Unlock()
		m.processSuccessHold(ctx, snapshot)
	}
}

// processSuccessHold evaluates one succeeded lock's hold.
func (m *manager) processSuccessHold(ctx context.Context, snapshot HeldLock) {
	now := m.currentDateTime.Now().Time()
	if !snapshot.ValidUntil.IsZero() && !now.Before(snapshot.ValidUntil) {
		m.dropExpiredHeld(snapshot.TaskID, snapshot.LockID)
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
	if state.Status != snapshot.TakeStatus || state.Phase != snapshot.TakePhase {
		m.releaseSnapshot(ctx, snapshot)
	}
}

// releaseSnapshot releases a snapshot's lock and applies the outcome mapping.
func (m *manager) releaseSnapshot(ctx context.Context, snapshot HeldLock) {
	err := m.client.Release(ctx, snapshot.TaskID, snapshot.LockID)
	m.applyReleaseOutcome(snapshot.TaskID, snapshot.LockID, snapshot.ValidUntil, err)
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
		releaseErr := m.client.Release(ctx, entry.taskID, entry.lockID)
		m.applyReleaseOutcome(entry.taskID, entry.lockID, entry.validUntil, releaseErr)
		if m.removeUnresolved(key) && releaseErr == nil {
			glog.Infof(
				"event=lock_unresolved_released task=%s lock_id=%s",
				entry.taskID, entry.lockID,
			)
			metrics.LockTotal("unresolved_released").Inc()
		}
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

func sortedHeldTaskIDs(held map[string]*heldLockRecord) []string {
	ids := make([]string, 0, len(held))
	for id := range held {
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

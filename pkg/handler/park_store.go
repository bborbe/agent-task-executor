// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// parkStore returns the shared park marker, constructing it on first use.
//
// It is built only in the modes that take a claim, matching successStore: claim
// mode off builds no ref client, so there is nothing here to build over. In
// claim mode off the park dedup is in-memory only, which is that configuration's
// stated limitation.
func (h *taskEventHandler) parkStore() claim.ParkStore {
	h.parkStoreOnce.Do(func() {
		// An injected store wins, so a caller can supply a fake without the factory.
		//
		// Both checks live INSIDE the Once for the same reason successStore's do:
		// reading the field before Do and writing it inside has no happens-before
		// edge, and the reconcile, the Kafka consumer and the deferred-respawn loop
		// can all reach this method for the first time concurrently.
		if h.parkRecordStore != nil {
			return
		}
		if h.lockEnabled || !h.claimMode.TakesClaim() || h.claimRefClientFactory == nil {
			return
		}
		refClient := h.claimRefClientFactory()
		if refClient == nil {
			return
		}
		h.parkRecordStore = claim.NewParkStore(
			refClient,
			h.currentDateTime,
			libtime.Duration(successRecordRetention),
		)
	})
	return h.parkRecordStore
}

// parkPublishedAt returns when a park for the success completed at completedAt
// went out, and whether one is recorded.
//
// The shared marker is the authority, because it survives a restart and a peer
// cluster; the per-pod map is the floor. A failed read is logged and falls
// through to memory: a store that cannot be read is not evidence that no park
// went out, and treating it as one would re-publish the park the marker exists
// to suppress.
//
// The later of the two wins, for the same reason latestParkPublishedAt takes the
// later: a re-publish for the same completion cannot move the shared marker —
// Record is keyed by the completion and an existing key is a lease conflict it
// ignores — so the shared store keeps the FIRST publish time while memory holds
// the newer one. Returning the shared hit alone would release the re-published
// park's write-back window immediately and re-publish on every reconcile pass.
func (h *taskEventHandler) parkPublishedAt(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	completedAt time.Time,
) (time.Time, bool) {
	var shared time.Time
	sharedOK := false
	if store := h.parkStore(); store != nil {
		at, ok, err := store.PublishedAt(ctx, string(taskID), libtime.DateTime(completedAt))
		if err != nil {
			glog.Warningf("event=park_marker_read_failed task=%s error=%v", taskID, err)
		} else if ok {
			shared = at.Time()
			sharedOK = true
		}
	}
	memory, memoryOK := h.taskStore.ParkPublishedAt(taskID, completedAt)
	switch {
	case sharedOK && memoryOK:
		if memory.After(shared) {
			return memory, true
		}
		return shared, true
	case sharedOK:
		return shared, true
	case memoryOK:
		return memory, true
	}
	return time.Time{}, false
}

// latestParkPublishedAt returns when the task's most recent park went out, from
// the shared marker and the per-pod floor, taking the LATER of the two.
//
// It is parkPublishedAt's sibling with one difference that matters: it keys on
// the task alone, not on a completion. A caller that must hold a grace after a
// park needs the park's AGE, and the completion-keyed lookup misses exactly when
// the view has caught the terminal phase the park wrote while the re-armed task
// is at a non-terminal one.
//
// The later-of-two rule is load-bearing, not defensive. markParkPublished writes
// memory first and the shared store best-effort, so a failed shared write for a
// second park leaves the shared store holding only the OLDER marker while memory
// holds the newer one. Returning the shared hit alone would then release the
// grace early and re-admit the spawn — the exact fail-open this guard exists to
// close. A peer's newer shared marker wins the same way, so the later value is
// the honest answer either way. A read failure is logged and contributes
// nothing, never re-enabling a spawn this pod already parked.
func (h *taskEventHandler) latestParkPublishedAt(
	ctx context.Context,
	taskID lib.TaskIdentifier,
) (time.Time, bool) {
	var shared time.Time
	sharedOK := false
	if store := h.parkStore(); store != nil {
		at, ok, err := store.LatestPublishedAt(ctx, string(taskID))
		if err != nil {
			glog.Warningf("event=park_marker_read_failed task=%s error=%v", taskID, err)
		} else if ok {
			shared = at.Time()
			sharedOK = true
		}
	}
	memory, memoryOK := h.taskStore.LatestParkPublishedAt(taskID)
	switch {
	case sharedOK && memoryOK:
		if memory.After(shared) {
			return memory, true
		}
		return shared, true
	case sharedOK:
		return shared, true
	case memoryOK:
		return memory, true
	}
	return time.Time{}, false
}

// markParkPublished records that a park went out, in memory first and then in
// the shared store.
//
// The memory write is first so a failed shared write still suppresses a repeat
// on this pod. The shared write is best-effort: a marker failure is logged and
// never propagated, and it never re-enables the write-back path — the publish is
// what the caller has already decided, and the write-back is the irreversible
// step.
func (h *taskEventHandler) markParkPublished(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	phase string,
	completedAt time.Time,
	publishedAt time.Time,
) {
	h.taskStore.MarkParkPublished(taskID, completedAt, publishedAt)
	store := h.parkStore()
	if store == nil {
		return
	}
	if err := store.Record(
		ctx,
		string(taskID),
		phase,
		libtime.DateTime(completedAt),
		libtime.DateTime(publishedAt),
	); err != nil {
		glog.Warningf("event=park_marker_write_failed task=%s error=%v", taskID, err)
	}
}

// parkLandedAt reports whether the park published for the success completed at
// completedAt was observed to have landed: memory first, then the shared
// marker, which survives a pod restart and is shared with a peer cluster.
//
// A failed shared read is logged and falls through to memory: the memory record
// is this pod's own observation, so a store that cannot be read cannot make a
// landed park read as unlanded on the pod that saw it land.
func (h *taskEventHandler) parkLandedAt(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	completedAt time.Time,
) bool {
	if h.taskStore.ParkLanded(taskID, completedAt) {
		return true
	}
	store := h.parkStore()
	if store == nil {
		return false
	}
	landed, err := store.Landed(ctx, string(taskID), libtime.DateTime(completedAt))
	if err != nil {
		glog.Warningf("event=park_landed_marker_read_failed task=%s error=%v", taskID, err)
		return false
	}
	if landed {
		h.taskStore.MarkParkLanded(taskID, completedAt)
	}
	return landed
}

// markParkLanded records that the park for the success completed at completedAt
// was observed to have landed, in memory first and then in the shared store.
//
// Memory first so a failed shared write still remembers the observation on this
// pod; the shared write is best-effort and never re-enables a spawn by itself.
func (h *taskEventHandler) markParkLanded(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	phase string,
	completedAt time.Time,
) {
	h.taskStore.MarkParkLanded(taskID, completedAt)
	store := h.parkStore()
	if store == nil {
		return
	}
	// Both outcomes log the marker, so the attempts per marker can be counted.
	marker := claim.ParkLandedKey(string(taskID), phase, libtime.DateTime(completedAt))
	writeCtx, cancel := context.WithTimeout(ctx, landedMarkerWriteTimeout)
	defer cancel()
	if err := store.RecordLanded(
		writeCtx, string(taskID), phase, libtime.DateTime(completedAt),
	); err != nil {
		glog.Warningf(
			"event=park_landed_marker_write_failed task=%s marker=%s error=%v",
			taskID, marker, err,
		)
		return
	}
	glog.Infof("event=park_landed_marker_written task=%s marker=%s", taskID, marker)
}

// parkReleasedCompletion returns the success completion a complete-gate release
// was recorded for, whether one is live, and whether that answer is known, from
// the shared store and the per-pod floor (the later wins).
//
// A failed shared read falls back to the per-pod floor: if the floor carries an
// entry the answer is known from it. With no floor entry the answer is UNKNOWN
// (known=false), and the caller holds the pass without publishing anything — a
// timeout must neither release again (an unbounded re-run) nor park the task at
// human_review before its one re-drive. The read is bounded so a saturated ref
// store cannot hold the reconcile pass open.
func (h *taskEventHandler) parkReleasedCompletion(
	ctx context.Context,
	taskID lib.TaskIdentifier,
) (time.Time, bool, bool) {
	memory, memoryOK := h.taskStore.ParkReleasedAt(taskID)
	shared, sharedOK, known := h.sharedParkReleasedCompletion(ctx, taskID)
	if !known {
		if memoryOK {
			return memory, true, true
		}
		return time.Time{}, false, false
	}
	switch {
	case sharedOK && memoryOK:
		if memory.After(shared) {
			return memory, true, true
		}
		return shared, true, true
	case sharedOK:
		return shared, true, true
	case memoryOK:
		return memory, true, true
	}
	return time.Time{}, false, true
}

// sharedParkReleasedCompletion reads the shared release marker for taskID and
// returns (completion, found, known). known=false means the read failed; the
// caller then falls back to the per-pod floor or holds the pass.
func (h *taskEventHandler) sharedParkReleasedCompletion(
	ctx context.Context,
	taskID lib.TaskIdentifier,
) (time.Time, bool, bool) {
	store := h.parkStore()
	if store == nil {
		return time.Time{}, false, true
	}
	readCtx, cancel := context.WithTimeout(ctx, landedMarkerWriteTimeout)
	at, ok, err := store.Released(readCtx, string(taskID))
	cancel()
	if err != nil {
		glog.Warningf(
			"event=park_release_marker_read_failed task=%s error=%v", taskID, err,
		)
		return time.Time{}, false, false
	}
	if !ok {
		return time.Time{}, false, true
	}
	return at.Time(), true, true
}

// markParkReleased records that the complete-gate refusal for the success that
// completed at completedAt released the spawn once, in memory first and then in
// the shared store. The shared write is best-effort: a failed write leaves the
// per-pod floor in place and is logged, never propagated.
func (h *taskEventHandler) markParkReleased(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	phase string,
	completedAt time.Time,
) {
	h.taskStore.MarkParkReleased(taskID, completedAt)
	store := h.parkStore()
	if store == nil {
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, landedMarkerWriteTimeout)
	defer cancel()
	if err := store.RecordReleased(
		writeCtx, string(taskID), phase, libtime.DateTime(completedAt),
	); err != nil {
		glog.Warningf(
			"event=park_release_marker_write_failed task=%s error=%v", taskID, err,
		)
	}
}

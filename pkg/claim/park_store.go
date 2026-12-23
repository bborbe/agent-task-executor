// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"context"
	stderrors "errors"
	"strconv"
	"strings"
	"time"

	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

const (
	// ParkRecordPrefix is the frozen key prefix of every park marker.
	// Changing it strands every existing marker.
	ParkRecordPrefix = "claims/park/"
	// ParkLandedPrefix is the frozen key prefix of the landed marker: a park
	// that was observed to have landed (the task read a terminal phase after
	// the park went out). It travels beside the park record under its own
	// prefix so it cannot collide with a park, success, streak or claim ref.
	ParkLandedPrefix = "claims/park-landed/"
	// ParkReleasedPrefix is the frozen key prefix of the release marker: a park
	// the complete gate refused was released once (the spawn was let through so
	// the agent could re-drive the task). It travels beside the park and landed
	// markers under its own prefix so it cannot collide with a park, success,
	// streak or claim ref.
	ParkReleasedPrefix = "claims/park-released/"
	// ParkRecordCluster is the sentinel cluster field on every park ref.
	// git-rest refuses an empty cluster, and this value must never equal a
	// real executor cluster name.
	ParkRecordCluster = "park-record"
)

// ParkStore persists "a park for this success was already published" in the
// shared git-rest claim store, keyed by the success completion, so a restarted
// pod — or a peer cluster — reads the same marker.
//
// It exists because the park dedup was per-pod memory while the success record
// it dedups against lives in the shared claim store: a fresh pod sees a day-old
// success with no publish record and re-publishes the park, rewriting a
// deliberate re-arm back to completed. The marker travels beside the success
// record, under its own frozen prefix, so it cannot collide with a dispatch
// claim, a redrive-streak ref or a success record.
//
// Ref shape: `claims/park/<taskid>/<phase component>/<completed unix seconds>`.
// The completion time rides in the key rather than in a body because the
// git-rest ref API carries no free-text payload. The publish time rides in
// `lease_until`, which Record sets to publishedAt+retention and PublishedAt
// recovers by subtracting the same retention; both writer and reader use the
// store's one retention value, so the recovery is exact.
//
//counterfeiter:generate -o ../../mocks/park_store.go --fake-name FakeParkStore . ParkStore

type ParkStore interface {
	// Record stores that a park for the success completed at completedAt was
	// published at publishedAt, keyed by the completion, and deletes the task's
	// strictly older park refs.
	//
	// Recording the same completion twice is not an error: two clusters can
	// publish one park, and the second write is a conflict that means "already
	// recorded".
	Record(
		ctx context.Context,
		taskID string,
		phase string,
		completedAt libtime.DateTime,
		publishedAt libtime.DateTime,
	) error
	// PublishedAt returns when the park for the success completed at completedAt
	// was published, and whether one is recorded.
	PublishedAt(
		ctx context.Context,
		taskID string,
		completedAt libtime.DateTime,
	) (libtime.DateTime, bool, error)
	// LatestPublishedAt returns when the task's most recent park was published,
	// and whether any marker is recorded.
	//
	// The completion is deliberately not part of the question: a caller holding a
	// grace after a park needs WHEN the last park went out, not which success it
	// named. That is what makes the hold survive the one-behind lag — the park is
	// keyed to the completion it acted on, while a re-drive can record a newer
	// completion the key does not cover.
	LatestPublishedAt(
		ctx context.Context,
		taskID string,
	) (libtime.DateTime, bool, error)
	// RecordLanded stores that the park published for the success completed at
	// completedAt was observed to have landed (the task read a terminal phase
	// after the publish), keyed by the completion, so a restarted pod or a peer
	// cluster reads the same signal instead of re-parking a re-armed task.
	RecordLanded(
		ctx context.Context,
		taskID string,
		phase string,
		completedAt libtime.DateTime,
	) error
	// Landed reports whether a live landed marker exists for the success
	// completed at completedAt.
	Landed(
		ctx context.Context,
		taskID string,
		completedAt libtime.DateTime,
	) (bool, error)
	// RecordReleased stores that the complete-gate refusal of the park for the
	// success completed at completedAt released the spawn once, so the agent can
	// re-drive the task. The lease carries now+retention; Released only accepts a
	// live marker.
	RecordReleased(
		ctx context.Context,
		taskID string,
		phase string,
		completedAt libtime.DateTime,
	) error
	// Released returns the completion time of the task's most recent release
	// marker and whether one is live. A caller compares that completion with the
	// success it is judging: the same success keeps the one release open (a
	// deferred or repeated retry of that release), a later success parks
	// terminally instead of releasing a second time.
	Released(
		ctx context.Context,
		taskID string,
	) (libtime.DateTime, bool, error)
	// Snapshot returns every live park marker as taskID → completion unix
	// seconds → marker, from ONE list over the park prefix. The reconcile pass
	// uses it to see which terminal tasks were parked by an earlier pod, whose
	// per-pod memory is gone.
	Snapshot(ctx context.Context) (map[string]map[int64]ParkMarker, error)
}

// ParkMarker is one live park marker: the phase component it was recorded at
// and when the park was published.
type ParkMarker struct {
	Phase       string
	PublishedAt libtime.DateTime
}

// NewParkStore creates a ParkStore over refClient. retention is how long a
// marker is kept; it also encodes the publish time in the ref's lease, so both
// halves of the encoding use this one value. The injected clock supplies the
// expiry comparison; no wall clock is read.
func NewParkStore(
	refClient ClaimRefClient,
	currentDateTime libtime.CurrentDateTimeGetter,
	retention libtime.Duration,
) ParkStore {
	return &parkStore{
		refClient:       refClient,
		currentDateTime: currentDateTime,
		retention:       retention,
	}
}

type parkStore struct {
	refClient       ClaimRefClient
	currentDateTime libtime.CurrentDateTimeGetter
	retention       libtime.Duration
}

// parseParkRef parses a full ref
// ("refs/claims/park/<taskid>/<phase>/<unix>"). ok is false for any key that is
// not exactly five segments under the frozen prefix, or whose last segment is
// not a positive integer.
func parseParkRef(ref string) (taskID string, phase string, at libtime.DateTime, ok bool) {
	key := strings.TrimPrefix(ref, "refs/")
	parts := strings.Split(key, "/")
	if len(parts) != 5 || parts[0] != "claims" || parts[1] != "park" {
		return "", "", libtime.DateTime{}, false
	}
	unix, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil || unix < 1 {
		return "", "", libtime.DateTime{}, false
	}
	return parts[2], parts[3], libtime.DateTime(time.Unix(unix, 0).UTC()), true
}

// parseParkLandedRef parses a full ref
// ("refs/claims/park-landed/<taskid>/<phase>/<unix>"). Same shape as
// parseParkRef under the landed prefix.
func parseParkLandedRef(ref string) (taskID string, phase string, at libtime.DateTime, ok bool) {
	key := strings.TrimPrefix(ref, "refs/")
	parts := strings.Split(key, "/")
	if len(parts) != 5 || parts[0] != "claims" || parts[1] != "park-landed" {
		return "", "", libtime.DateTime{}, false
	}
	unix, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil || unix < 1 {
		return "", "", libtime.DateTime{}, false
	}
	return parts[2], parts[3], libtime.DateTime(time.Unix(unix, 0).UTC()), true
}

// Record stores one park marker and drops the task's strictly older markers.
func (s *parkStore) Record(
	ctx context.Context,
	taskID string,
	phase string,
	completedAt libtime.DateTime,
	publishedAt libtime.DateTime,
) error {
	component := RedriveStreakPhaseComponent(phase)
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return err
	}
	if err := validateClaimComponent(ctx, "phase", component); err != nil {
		return err
	}
	key := ParkRecordPrefix + taskID + "/" + component + "/" +
		strconv.FormatInt(completedAt.Time().Unix(), 10)
	_, err := s.refClient.Put(
		ctx,
		key,
		"",
		ParkRecordCluster,
		taskID,
		publishedAt.Add(s.retention),
	)
	if err != nil {
		if !stderrors.Is(err, ErrLeaseConflict) {
			return errors.Wrapf(
				ctx, err, "record park for task %s at phase %s", taskID, component,
			)
		}
		// The same completion is already recorded: a re-delivery, or two
		// clusters publishing one park. Idempotent by construction.
		glog.V(3).Infof(
			"event=park_record_exists task=%s phase=%s completed=%s",
			taskID, component, completedAt.Time().UTC().Format(time.RFC3339),
		)
	}
	s.keepOnly(ctx, taskID, key)
	return nil
}

// PublishedAt returns the publish time recorded for the success that completed
// at completedAt.
//
// The completion second is the match, not the phase: a completion is unique per
// task, and a marker written at a phase the task has since left still answers
// for the completion it names.
func (s *parkStore) PublishedAt(
	ctx context.Context,
	taskID string,
	completedAt libtime.DateTime,
) (libtime.DateTime, bool, error) {
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return libtime.DateTime{}, false, err
	}
	refs, err := redriveListForTask(ctx, s.refClient, ParkRecordPrefix, taskID)
	if err != nil {
		return libtime.DateTime{}, false, errors.Wrapf(
			ctx, err, "list park records for task %s", taskID,
		)
	}
	now := s.currentDateTime.Now()
	for _, ref := range refs {
		refTaskID, refPhase, at, ok := parseParkRef(ref.Ref)
		if !ok || refTaskID != taskID {
			continue
		}
		if at.Time().Unix() != completedAt.Time().Unix() {
			continue
		}
		leaseUntil, parseErr := libtime.ParseDateTime(ctx, ref.LeaseUntil)
		if parseErr != nil {
			glog.Warningf(
				"event=park_record_lease_unparsed ref=%s phase=%s lease_until=%q error=%v",
				ref.Ref,
				refPhase,
				ref.LeaseUntil,
				parseErr,
			)
			continue
		}
		if !now.Time().Before(leaseUntil.Time()) {
			continue
		}
		return libtime.DateTime(leaseUntil.Time().Add(-s.retention.Duration())), true, nil
	}
	return libtime.DateTime{}, false, nil
}

// LatestPublishedAt returns when the task's most recent park was published.
//
// It reads the same refs as PublishedAt but keys on the task alone, not the
// completion: the caller wants the park's age, which is what a grace is measured
// against. Record prunes a task to one marker, so this is normally a single ref;
// the maximum is taken anyway so a missed prune cannot make the park read older
// than it is and release a grace early.
func (s *parkStore) LatestPublishedAt(
	ctx context.Context,
	taskID string,
) (libtime.DateTime, bool, error) {
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return libtime.DateTime{}, false, err
	}
	refs, err := redriveListForTask(ctx, s.refClient, ParkRecordPrefix, taskID)
	if err != nil {
		return libtime.DateTime{}, false, errors.Wrapf(
			ctx, err, "list park records for task %s", taskID,
		)
	}
	now := s.currentDateTime.Now()
	var latest libtime.DateTime
	found := false
	for _, ref := range refs {
		refTaskID, refPhase, _, ok := parseParkRef(ref.Ref)
		if !ok || refTaskID != taskID {
			continue
		}
		leaseUntil, parseErr := libtime.ParseDateTime(ctx, ref.LeaseUntil)
		if parseErr != nil {
			glog.Warningf(
				"event=park_record_lease_unparsed ref=%s phase=%s lease_until=%q error=%v",
				ref.Ref,
				refPhase,
				ref.LeaseUntil,
				parseErr,
			)
			continue
		}
		if !now.Time().Before(leaseUntil.Time()) {
			continue
		}
		published := leaseUntil.Time().Add(-s.retention.Duration())
		if !found || published.After(latest.Time()) {
			latest = libtime.DateTime(published)
			found = true
		}
	}
	return latest, found, nil
}

// Snapshot returns every live park marker, one list over the park prefix.
func (s *parkStore) Snapshot(ctx context.Context) (map[string]map[int64]ParkMarker, error) {
	refs, err := s.refClient.List(ctx, ParkRecordPrefix)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "list park markers")
	}
	now := s.currentDateTime.Now()
	out := map[string]map[int64]ParkMarker{}
	for _, ref := range refs {
		taskID, phase, at, ok := parseParkRef(ref.Ref)
		if !ok {
			continue
		}
		leaseUntil, parseErr := libtime.ParseDateTime(ctx, ref.LeaseUntil)
		if parseErr != nil {
			glog.Warningf(
				"event=park_record_lease_unparsed ref=%s lease_until=%q error=%v",
				ref.Ref, ref.LeaseUntil, parseErr,
			)
			continue
		}
		if !now.Time().Before(leaseUntil.Time()) {
			continue
		}
		if out[taskID] == nil {
			out[taskID] = map[int64]ParkMarker{}
		}
		out[taskID][at.Time().Unix()] = ParkMarker{
			Phase:       phase,
			PublishedAt: libtime.DateTime(leaseUntil.Time().Add(-s.retention.Duration())),
		}
	}
	return out, nil
}

// ParkLandedKey returns the ref key of the landed marker for the success of a
// task completed at completedAt at the given phase.
func ParkLandedKey(taskID string, phase string, completedAt libtime.DateTime) string {
	return ParkLandedPrefix + taskID + "/" + RedriveStreakPhaseComponent(phase) + "/" +
		strconv.FormatInt(completedAt.Time().Unix(), 10)
}

// RecordLanded stores one landed marker for the success completed at
// completedAt. The lease carries now+retention; Landed only accepts a live one.
func (s *parkStore) RecordLanded(
	ctx context.Context,
	taskID string,
	phase string,
	completedAt libtime.DateTime,
) error {
	component := RedriveStreakPhaseComponent(phase)
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return err
	}
	if err := validateClaimComponent(ctx, "phase", component); err != nil {
		return err
	}
	key := ParkLandedKey(taskID, phase, completedAt)
	_, err := s.refClient.Put(
		ctx,
		key,
		"",
		ParkRecordCluster,
		taskID,
		s.currentDateTime.Now().Add(s.retention),
	)
	if err != nil && !stderrors.Is(err, ErrLeaseConflict) {
		return errors.Wrapf(
			ctx, err, "record park landed for task %s at phase %s", taskID, component,
		)
	}
	return nil
}

// Landed reports whether a live landed marker exists for the success completed
// at completedAt.
func (s *parkStore) Landed(
	ctx context.Context,
	taskID string,
	completedAt libtime.DateTime,
) (bool, error) {
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return false, err
	}
	refs, err := redriveListForTask(ctx, s.refClient, ParkLandedPrefix, taskID)
	if err != nil {
		return false, errors.Wrapf(
			ctx, err, "list park landed records for task %s", taskID,
		)
	}
	now := s.currentDateTime.Now()
	for _, ref := range refs {
		refTaskID, _, at, ok := parseParkLandedRef(ref.Ref)
		if !ok || refTaskID != taskID {
			continue
		}
		if at.Time().Unix() != completedAt.Time().Unix() {
			continue
		}
		leaseUntil, parseErr := libtime.ParseDateTime(ctx, ref.LeaseUntil)
		if parseErr != nil {
			glog.Warningf(
				"event=park_landed_lease_unparsed ref=%s lease_until=%q error=%v",
				ref.Ref,
				ref.LeaseUntil,
				parseErr,
			)
			continue
		}
		if !now.Time().Before(leaseUntil.Time()) {
			continue
		}
		return true, nil
	}
	return false, nil
}

// keepOnly removes the park markers of taskID whose completion is strictly
// older than keep's, so the task holds one marker and a stale completion can no
// longer re-emit a park.
//
// Only a STRICTLY OLDER completion is deleted: two clusters recording the same
// completion must not delete each other's ref, and a stale writer recording an
// older completion must not wipe the live marker.
//
// Best-effort: a failed delete is logged and never fails the Record, because the
// park it records has already gone out and the read side filters expired refs if
// a delete is ever missed.
func (s *parkStore) keepOnly(ctx context.Context, taskID string, keep string) {
	_, _, keepAt, keepOK := parseParkRef(keep)
	if !keepOK {
		return
	}
	refs, err := redriveListForTask(ctx, s.refClient, ParkRecordPrefix, taskID)
	if err != nil {
		glog.Warningf(
			"event=park_record_prune_failed task=%s error=%v", taskID, err,
		)
		return
	}
	for _, ref := range refs {
		refTaskID, _, refAt, ok := parseParkRef(ref.Ref)
		if !ok || refTaskID != taskID {
			continue
		}
		if strings.TrimPrefix(ref.Ref, "refs/") == keep {
			continue
		}
		if !refAt.Time().Before(keepAt.Time()) {
			continue
		}
		redriveDeleteRef(ctx, s.refClient, "park_record_prune_failed", taskID, ref)
	}
}

// ParkReleasedKey returns the ref key of the release marker for the success of
// a task completed at completedAt at the given phase.
func ParkReleasedKey(taskID string, phase string, completedAt libtime.DateTime) string {
	return ParkReleasedPrefix + taskID + "/" + RedriveStreakPhaseComponent(phase) + "/" +
		strconv.FormatInt(completedAt.Time().Unix(), 10)
}

// parseParkReleasedRef parses a full ref
// ("refs/claims/park-released/<taskid>/<phase>/<unix>"). Same shape as
// parseParkRef under the released prefix.
func parseParkReleasedRef(ref string) (taskID string, phase string, at libtime.DateTime, ok bool) {
	key := strings.TrimPrefix(ref, "refs/")
	parts := strings.Split(key, "/")
	if len(parts) != 5 || parts[0] != "claims" || parts[1] != "park-released" {
		return "", "", libtime.DateTime{}, false
	}
	unix, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil || unix < 1 {
		return "", "", libtime.DateTime{}, false
	}
	return parts[2], parts[3], libtime.DateTime(time.Unix(unix, 0).UTC()), true
}

// RecordReleased stores one release marker for the success completed at
// completedAt. The lease carries now+retention; Released only accepts a live
// one.
func (s *parkStore) RecordReleased(
	ctx context.Context,
	taskID string,
	phase string,
	completedAt libtime.DateTime,
) error {
	component := RedriveStreakPhaseComponent(phase)
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return err
	}
	if err := validateClaimComponent(ctx, "phase", component); err != nil {
		return err
	}
	key := ParkReleasedKey(taskID, phase, completedAt)
	_, err := s.refClient.Put(
		ctx,
		key,
		"",
		ParkRecordCluster,
		taskID,
		s.currentDateTime.Now().Add(s.retention),
	)
	if err != nil && !stderrors.Is(err, ErrLeaseConflict) {
		return errors.Wrapf(
			ctx, err, "record park release for task %s at phase %s", taskID, component,
		)
	}
	return nil
}

// Released returns the completion time of the task's most recent live release
// marker and whether one is found.
func (s *parkStore) Released(
	ctx context.Context,
	taskID string,
) (libtime.DateTime, bool, error) {
	if err := validateClaimComponent(ctx, "task id", taskID); err != nil {
		return libtime.DateTime{}, false, err
	}
	refs, err := redriveListForTask(ctx, s.refClient, ParkReleasedPrefix, taskID)
	if err != nil {
		return libtime.DateTime{}, false, errors.Wrapf(
			ctx, err, "list park release records for task %s", taskID,
		)
	}
	now := s.currentDateTime.Now()
	var latest libtime.DateTime
	found := false
	for _, ref := range refs {
		refTaskID, _, at, ok := parseParkReleasedRef(ref.Ref)
		if !ok || refTaskID != taskID {
			continue
		}
		leaseUntil, parseErr := libtime.ParseDateTime(ctx, ref.LeaseUntil)
		if parseErr != nil {
			glog.Warningf(
				"event=park_released_lease_unparsed ref=%s lease_until=%q error=%v",
				ref.Ref,
				ref.LeaseUntil,
				parseErr,
			)
			continue
		}
		if !now.Time().Before(leaseUntil.Time()) {
			continue
		}
		if !found || at.Time().After(latest.Time()) {
			latest = at
			found = true
		}
	}
	return latest, found, nil
}

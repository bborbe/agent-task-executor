// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"sync"
	"time"

	lib "github.com/bborbe/agent"
)

// TaskPhaseAnnotationKey records on a spawned Job the task phase it was spawned
// for, so the job watcher can tell which phase a succeeded Job completed. An
// annotation rather than a label: nothing selects on it.
const TaskPhaseAnnotationKey = "agent.benjamin-borbe.de/task-phase"

// Lock annotation keys stamped onto a Job created under lock mode. The spawner
// writes them and the job watcher reads them, so both use these shared
// constants rather than repeating the strings.
const (
	LockIDAnnotationKey         = "agent.benjamin-borbe.de/lock-id"
	LockValidUntilAnnotationKey = "agent.benjamin-borbe.de/lock-valid-until"
	LockTakeStatusAnnotationKey = "agent.benjamin-borbe.de/lock-take-status"
	LockTakePhaseAnnotationKey  = "agent.benjamin-borbe.de/lock-take-phase"
)

// TaskStore is a thread-safe map from TaskIdentifier to Task.
// It is populated when the executor spawns a Job and consumed by the job
// informer when publishing synthetic failure results.
//
// It also remembers when each task's latest Job succeeded. That record outlives
// the task entry (which the watcher evicts on success) so the spawn path can
// tell "a result is in flight to the vault" from "the agent never ran".
type TaskStore struct {
	mu        sync.RWMutex
	tasks     map[lib.TaskIdentifier]lib.Task
	succeeded map[lib.TaskIdentifier]SucceededJob
	// spawned records that this executor created a Job for the task, and when.
	// It is deliberately not cleared by Delete: the job watcher evicts the task
	// entry on success, seconds after completion, while the succeeded-task park
	// only runs after the write-back grace and still needs the evidence.
	spawned map[lib.TaskIdentifier]time.Time
	// parked records the last park published for a task: which success it was
	// for, and when it went out. Keyed by the success's completion time because
	// that is the only part a re-mark by the informer cannot change.
	parked map[lib.TaskIdentifier]parkRecord
	// parkLanded records every completion whose park was observed to have landed:
	// the task was seen at a terminal phase after the park went out. Only a
	// landed park can be re-armed by an operator; a park that never landed (the
	// controller's frontmatter patch refused, the write lost) must be
	// re-published rather than read as a re-arm. A task can carry several shared
	// park markers, so this is a set: remembering only the latest made each
	// reconcile pass write the others again.
	parkLanded map[lib.TaskIdentifier]map[int64]struct{}
	// parkRefused records the completion whose park vault-api's complete gate
	// refused: the park's status: completed write can never land while the gate
	// is open, so the terminal refusal is recorded once per success and the park
	// is not republished.
	parkRefused map[lib.TaskIdentifier]time.Time
	// parkReleased records the success completion for which a complete-gate
	// refusal released the spawn once (so the agent could re-drive the task).
	// It is the per-pod floor of the shared release marker: a restart loses it
	// and the shared store answers instead.
	parkReleased map[lib.TaskIdentifier]time.Time
}

// parkRecord is one published park: the success it acted on and when the
// publish went out.
type parkRecord struct {
	CompletedAt time.Time
	PublishedAt time.Time
}

// SucceededJob is the latest successful Job of a task: the phase it was spawned
// for (empty for a Job spawned before the phase annotation existed) and when it
// completed.
type SucceededJob struct {
	Phase       string
	CompletedAt time.Time
}

// NewTaskStore creates an empty TaskStore.
func NewTaskStore() *TaskStore {
	return &TaskStore{
		tasks:        make(map[lib.TaskIdentifier]lib.Task),
		succeeded:    make(map[lib.TaskIdentifier]SucceededJob),
		spawned:      make(map[lib.TaskIdentifier]time.Time),
		parked:       make(map[lib.TaskIdentifier]parkRecord),
		parkLanded:   make(map[lib.TaskIdentifier]map[int64]struct{}),
		parkRefused:  make(map[lib.TaskIdentifier]time.Time),
		parkReleased: make(map[lib.TaskIdentifier]time.Time),
	}
}

// MarkSucceeded records that a Job for the task, spawned for the given phase,
// completed successfully at the given time. Only a later completion replaces
// the record, so the informer's periodic re-delivery of an old terminal Job
// cannot move it.
func (s *TaskStore) MarkSucceeded(id lib.TaskIdentifier, phase string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, ok := s.succeeded[id]; ok && !at.After(prev.CompletedAt) {
		return
	}
	s.succeeded[id] = SucceededJob{Phase: phase, CompletedAt: at}
}

// ClearSucceeded drops the task's in-memory success record. A fenced or lost
// run produced no result, so the older success must not be read as its outcome
// on this pod even when the shared failure record is still landing.
func (s *TaskStore) ClearSucceeded(id lib.TaskIdentifier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.succeeded, id)
}

// MarkParkPublished records that a park for the success that completed at
// completedAt went out at publishedAt.
//
// The publish time is what the caller needs, not just the fact: the phase only
// becomes human_review once the controller applies the write, so between the
// publish and that write-back the task still reads the phase it succeeded at.
// A caller that saw only "a park was published" could not tell that window apart
// from an operator re-arming the task to the same phase — and treating the
// former as a re-arm re-spawns the very work the park exists to stop.
//
// Keyed by completion time because the Job informer re-stamps the identical
// success record on every resync for the Job's whole TTL; a deletion-based
// marker would be undone within minutes.
func (s *TaskStore) MarkParkPublished(
	id lib.TaskIdentifier,
	completedAt time.Time,
	publishedAt time.Time,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.parked[id] = parkRecord{CompletedAt: completedAt, PublishedAt: publishedAt}
	delete(s.parkLanded, id)
	delete(s.parkRefused, id)
}

// MarkParkRefused records that the complete gate refused the park for the
// success that completed at completedAt, so the terminal refusal is recorded
// once per success and the park is not republished.
func (s *TaskStore) MarkParkRefused(id lib.TaskIdentifier, completedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.parkRefused[id] = completedAt
}

// ParkRefused reports whether the complete gate refusal was already recorded
// for the success that completed at completedAt.
func (s *TaskStore) ParkRefused(id lib.TaskIdentifier, completedAt time.Time) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	at, ok := s.parkRefused[id]
	return ok && at.Equal(completedAt)
}

// MarkParkReleased records that the complete-gate refusal for the success that
// completed at completedAt released the spawn once, so the same success stays
// released and a later success parks terminally instead of releasing again.
func (s *TaskStore) MarkParkReleased(id lib.TaskIdentifier, completedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.parkReleased[id] = completedAt
}

// ParkReleasedAt returns the success completion a complete-gate release was
// recorded for, and whether one is recorded.
func (s *TaskStore) ParkReleasedAt(id lib.TaskIdentifier) (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	at, ok := s.parkReleased[id]
	return at, ok
}

// MarkParkLanded records that the park published for the success that completed
// at completedAt was observed to have landed: the task was seen at a terminal
// phase after the park went out.
//
// This is the signal that separates a park that landed and was re-armed by an
// operator from one that never landed — the task body's "## Parked" section is
// not that signal, because the controller writes the body before the frontmatter
// patch and a refused patch leaves the section behind on a task that is still at
// the succeeded phase.
//
// Marks accumulate per task until the next MarkParkPublished clears them.
func (s *TaskStore) MarkParkLanded(id lib.TaskIdentifier, completedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	landed, ok := s.parkLanded[id]
	if !ok {
		landed = make(map[int64]struct{})
		s.parkLanded[id] = landed
	}
	landed[completedAt.UnixNano()] = struct{}{}
}

// ParkLanded reports whether the park for the success that completed at
// completedAt was observed to have landed.
func (s *TaskStore) ParkLanded(id lib.TaskIdentifier, completedAt time.Time) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.parkLanded[id][completedAt.UnixNano()]
	return ok
}

// ParkPublishedAt returns when the park for the success that completed at
// completedAt went out, and whether such a park is recorded.
func (s *TaskStore) ParkPublishedAt(
	id lib.TaskIdentifier,
	completedAt time.Time,
) (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.parked[id]
	if !ok || !record.CompletedAt.Equal(completedAt) {
		return time.Time{}, false
	}
	return record.PublishedAt, true
}

// LatestParkCompletedAt returns the completion time of the park most recently
// published for the task, and whether one is recorded.
func (s *TaskStore) LatestParkCompletedAt(id lib.TaskIdentifier) (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.parked[id]
	if !ok {
		return time.Time{}, false
	}
	return record.CompletedAt, true
}

// LatestParkPublishedAt returns when the task's most recent park went out,
// regardless of which success it acted on, and whether one is recorded.
//
// MarkParkPublished keeps one record per task, so this is that record's publish
// time. The completion-keyed ParkPublishedAt stays for the branch that must
// match a specific success; this answers the grace question, which is about the
// park's age, not its subject.
func (s *TaskStore) LatestParkPublishedAt(id lib.TaskIdentifier) (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.parked[id]
	if !ok {
		return time.Time{}, false
	}
	return record.PublishedAt, true
}

// LastSucceeded returns the task's latest successful Job, if one is recorded.
func (s *TaskStore) LastSucceeded(id lib.TaskIdentifier) (SucceededJob, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.succeeded[id]
	return job, ok
}

// PruneSucceededBefore drops success records that completed before the cutoff,
// bounding the map to the tasks whose result may still be in flight.
func (s *TaskStore) PruneSucceededBefore(cutoff time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, job := range s.succeeded {
		if job.CompletedAt.Before(cutoff) {
			delete(s.succeeded, id)
		}
	}
}

// MarkSpawned records that this executor created a Job for the task at at.
// The record is not cleared by Delete, because the job watcher evicts the task
// entry on success while the park still needs the spawn evidence after the grace.
func (s *TaskStore) MarkSpawned(id lib.TaskIdentifier, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spawned[id] = at
}

// WasSpawnedHere reports whether a spawn record exists for the task.
func (s *TaskStore) WasSpawnedHere(id lib.TaskIdentifier) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.spawned[id]
	return ok
}

// PruneSpawnedBefore drops spawn records whose time is before the cutoff,
// bounding the map to the tasks whose park may still need the evidence.
func (s *TaskStore) PruneSpawnedBefore(cutoff time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, at := range s.spawned {
		if at.Before(cutoff) {
			delete(s.spawned, id)
		}
	}
}

// Store saves the task for the given identifier (called on job spawn).
func (s *TaskStore) Store(id lib.TaskIdentifier, task lib.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[id] = task
}

// Load retrieves the task for the given identifier.
func (s *TaskStore) Load(id lib.TaskIdentifier) (lib.Task, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	return t, ok
}

// Delete removes the task for the given identifier (called on job termination).
func (s *TaskStore) Delete(id lib.TaskIdentifier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, id)
}

// DeleteIfCurrentJob removes the entry only while it still names jobName, and
// reports whether it did.
//
// A caller that decides an entry is stale has read it, done I/O (a cluster
// lookup), and only then deletes. In that window a spawn can store a NEW entry
// for a new Job; an unconditional delete would drop it, leaving that Job
// unclaimed and invisible to the release path — the duplicate this whole
// mechanism exists to prevent. Comparing the Job name closes that window.
func (s *TaskStore) DeleteIfCurrentJob(id lib.TaskIdentifier, jobName string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[id]
	if !ok || task.Frontmatter.CurrentJob() != jobName {
		return false
	}
	delete(s.tasks, id)
	return true
}

// Snapshot returns a shallow copy of the current task map for read-only iteration.
// Safe to call concurrently with Store/Delete; the returned map is owned by the caller.
func (s *TaskStore) Snapshot() map[lib.TaskIdentifier]lib.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[lib.TaskIdentifier]lib.Task, len(s.tasks))
	for k, v := range s.tasks {
		out[k] = v
	}
	return out
}

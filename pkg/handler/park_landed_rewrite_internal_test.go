// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"context"
	stderrors "errors"
	"testing"
	"testing/synctest"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
)

// countingParkStore counts the landed-marker writes per completion and can hang
// each of them until the caller gives up, as a saturated ref store does.
type countingParkStore struct {
	*fakeParkStore
	writes map[int64]int
	hang   bool
}

func newCountingParkStore() *countingParkStore {
	return &countingParkStore{fakeParkStore: newFakeParkStore(), writes: map[int64]int{}}
}

func (s *countingParkStore) RecordLanded(
	ctx context.Context,
	taskID string,
	phase string,
	completedAt libtime.DateTime,
) error {
	s.writes[completedAt.Time().Unix()]++
	if s.hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.fakeParkStore.RecordLanded(ctx, taskID, phase, completedAt)
}

// seedParks seeds count shared park markers, one minute apart, and returns
// their completion times.
func seedParks(store *countingParkStore, task lib.Task, now time.Time, count int) []time.Time {
	completions := make([]time.Time, 0, count)
	for i := range count {
		completedAt := now.Add(-longAgo - time.Duration(i)*time.Minute)
		store.seed(string(task.TaskIdentifier), completedAt, completedAt)
		completions = append(completions, completedAt)
	}
	return completions
}

// A terminal task can carry several shared park markers. Each pass must
// remember all of them: remembering only the last one written makes the next
// pass write the others again, forever.
func TestNoteParkLandedWritesEachOfSeveralMarkersOnce(t *testing.T) {
	store := newCountingParkStore()
	h, _, task, now := newParkMarkerHandler(t, store)
	completions := seedParks(store, task, now, 4)
	task.Frontmatter["phase"] = "done"

	for range 5 {
		h.noteParkLanded(context.Background(), []lib.Task{task})
	}

	for _, completedAt := range completions {
		if got := store.writes[completedAt.Unix()]; got != 1 {
			t.Errorf("writes for marker %d = %d; want 1", completedAt.Unix(), got)
		}
	}
}

// A failed write is not repeated by the same pod, but a fresh pod still sees
// the shared park marker and records the landed one.
func TestNoteParkLandedFreshPodRecordsMarkersWhoseWriteFailed(t *testing.T) {
	store := newCountingParkStore()
	h, _, task, now := newParkMarkerHandler(t, store)
	completions := seedParks(store, task, now, 3)
	task.Frontmatter["phase"] = "done"

	store.writeErr = stderrors.New("ref store down")
	for range 3 {
		h.noteParkLanded(context.Background(), []lib.Task{task})
	}
	for _, completedAt := range completions {
		if got := store.writes[completedAt.Unix()]; got != 1 {
			t.Errorf("failed writes for marker %d = %d; want 1", completedAt.Unix(), got)
		}
	}

	store.writeErr = nil
	fresh, _, _, _ := newParkMarkerHandler(t, store)
	fresh.noteParkLanded(context.Background(), []lib.Task{task})
	for _, completedAt := range completions {
		if !store.landed[string(task.TaskIdentifier)][completedAt.Unix()] {
			t.Errorf("marker %d not recorded by the fresh pod", completedAt.Unix())
		}
	}
}

// One task's markers alone must not overrun the pass budget when every write
// hangs. The bound is the budget plus the write already in flight.
func TestNoteParkLandedStopsAtTheBudgetInsideOneTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingParkStore()
		store.hang = true
		h, _, task, now := newParkMarkerHandler(t, store)
		seedParks(store, task, now, 10)
		task.Frontmatter["phase"] = "done"

		start := time.Now()
		h.noteParkLanded(context.Background(), []lib.Task{task})

		if got, limit := time.Since(start), landedNoteBudget+landedMarkerWriteTimeout; got > limit {
			t.Fatalf("noteParkLanded took %s; want at most %s", got, limit)
		}
		if len(store.writes) == 0 {
			t.Fatal("no marker write attempted; the hanging store was not exercised")
		}
	})
}

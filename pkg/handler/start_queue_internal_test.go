// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"context"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	"github.com/prometheus/client_golang/prometheus/testutil"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

func startTask(id, content string) lib.Task {
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier(id),
		Content:        lib.TaskContent(content),
	}
}

func TestStartQueueCoalescesToNewestSnapshotPerTask(t *testing.T) {
	q := newStartQueue(libtime.NewCurrentDateTime())
	cfg := &pkg.AgentConfiguration{Assignee: "a"}

	q.enqueue(startTask("t1", "old"), cfg, nil, false)
	q.enqueue(startTask("t1", "new"), cfg, nil, false)

	if got := len(q.pending); got != 1 {
		t.Fatalf("pending entries = %d, want 1 (coalesced by task id)", got)
	}
	entry, ok := q.next(context.Background())
	if !ok {
		t.Fatal("next returned false")
	}
	if string(entry.task.Content) != "new" {
		t.Fatalf("content = %q, want newest snapshot %q", entry.task.Content, "new")
	}
}

func TestStartQueueInFlightBlocksSecondStarterAndRequeuesNewest(t *testing.T) {
	q := newStartQueue(libtime.NewCurrentDateTime())
	cfg := &pkg.AgentConfiguration{Assignee: "a"}

	q.enqueue(startTask("t1", "first"), cfg, nil, false)
	first, ok := q.next(context.Background())
	if !ok {
		t.Fatal("first next returned false")
	}
	if string(first.task.Content) != "first" {
		t.Fatalf("first content = %q", first.task.Content)
	}

	// A second starter must not pick the in-flight task.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, ok := q.next(ctx); ok {
		t.Fatal("second starter picked an in-flight task")
	}

	// A newer snapshot arriving while the task is in flight is kept and queued
	// again once the starter finishes (the first start did not start a Job).
	q.enqueue(startTask("t1", "second"), cfg, nil, false)
	q.done(lib.TaskIdentifier("t1"), false)

	next, ok := q.next(context.Background())
	if !ok {
		t.Fatal("next after done returned false")
	}
	if string(next.task.Content) != "second" {
		t.Fatalf("content after re-queue = %q, want %q", next.task.Content, "second")
	}
}

func TestStartQueueNextReturnsFalseWhenContextCancelled(t *testing.T) {
	q := newStartQueue(libtime.NewCurrentDateTime())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := q.next(ctx); ok {
		t.Fatal("next returned true with a cancelled context")
	}
}

func TestStartQueueMetricsReportLengthAndOldestAge(t *testing.T) {
	parse := func(value string) libtime.DateTime {
		d, err := libtime.ParseDateTime(context.Background(), value)
		if err != nil {
			t.Fatalf("parse %s: %v", value, err)
		}
		return *d
	}
	now := libtime.NewCurrentDateTime()
	now.SetNow(parse("2026-12-23T10:00:00Z"))
	q := newStartQueue(now)
	q.enqueue(startTask("t1", "x"), nil, nil, false)
	if got := testutil.ToFloat64(metrics.StartQueueLength); got != 1 {
		t.Fatalf("executor_start_queue_length = %v, want 1", got)
	}
	now.SetNow(parse("2026-12-23T10:00:05Z"))
	q.refreshMetrics()
	if got := testutil.ToFloat64(metrics.StartQueueOldestAgeSeconds); got != 5 {
		t.Fatalf("executor_start_queue_oldest_age_seconds = %v, want 5", got)
	}
	if _, ok := q.next(context.Background()); !ok {
		t.Fatal("next returned false")
	}
	q.refreshMetrics()
	if got := testutil.ToFloat64(metrics.StartQueueOldestAgeSeconds); got != 0 {
		t.Fatalf("executor_start_queue_oldest_age_seconds after dequeue = %v, want 0", got)
	}
	q.done(lib.TaskIdentifier("t1"), true)
	if got := testutil.ToFloat64(metrics.StartQueueLength); got != 0 {
		t.Fatalf("executor_start_queue_length after drain = %v, want 0", got)
	}
}

func TestStartQueueOldestAgeRefreshesWhileBacklogIsWorked(t *testing.T) {
	parse := func(value string) libtime.DateTime {
		d, err := libtime.ParseDateTime(context.Background(), value)
		if err != nil {
			t.Fatalf("parse %s: %v", value, err)
		}
		return *d
	}
	now := libtime.NewCurrentDateTime()
	now.SetNow(parse("2026-12-23T10:00:00Z"))
	q := newStartQueue(now)
	q.enqueue(startTask("t1", "first"), nil, nil, false)
	q.enqueue(startTask("t2", "second"), nil, nil, false)

	// While a backlog exists next() returns immediately with the next entry, so
	// the idle metrics tick never runs. The oldest-age gauge must still refresh
	// as the backlog is worked, or it reads 0 under backlog (measured 2026-12-24
	// on nuke prod: the gauge stayed at 0 with 165 tasks queued).
	now.SetNow(parse("2026-12-23T10:00:06Z"))
	if _, ok := q.next(context.Background()); !ok {
		t.Fatal("next returned false")
	}
	if got := testutil.ToFloat64(metrics.StartQueueOldestAgeSeconds); got != 6 {
		t.Fatalf("executor_start_queue_oldest_age_seconds under backlog = %v, want 6", got)
	}
}

func TestStartQueueIdenticalRepeatsLeaveNoOrderEntries(t *testing.T) {
	q := newStartQueue(libtime.NewCurrentDateTime())
	cfg := &pkg.AgentConfiguration{Assignee: "a"}
	q.enqueue(startTask("t1", "x"), cfg, nil, false)
	if _, ok := q.next(context.Background()); !ok {
		t.Fatal("next returned false")
	}
	for i := 0; i < 1000; i++ {
		q.enqueue(startTask("t1", "x"), cfg, nil, false)
	}
	q.done(lib.TaskIdentifier("t1"), true)
	q.mu.Lock()
	orderLen := len(q.order)
	pendingLen := len(q.pending)
	q.mu.Unlock()
	if orderLen != 0 {
		t.Fatalf("len(order) = %d after 1000 identical repeats, want 0", orderLen)
	}
	if pendingLen != 0 {
		t.Fatalf("len(pending) = %d after 1000 identical repeats, want 0", pendingLen)
	}
}

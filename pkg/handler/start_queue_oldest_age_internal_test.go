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

	libtime "github.com/bborbe/time"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// TestStartQueueOldestAgeRefreshesWhileEntriesWait pins the fault seen on nuke
// prod on 2026-12-24: executor_start_queue_oldest_age_seconds read 0 while 212
// entries waited, because the gauge was only refreshed from next()'s idle
// select, which next() never reaches while entries are pending.
func TestStartQueueOldestAgeRefreshesWhileEntriesWait(t *testing.T) {
	parse := func(value string) libtime.DateTime {
		d, err := libtime.ParseDateTime(context.Background(), value)
		if err != nil {
			t.Fatalf("parse %s: %v", value, err)
		}
		return *d
	}
	previous := startQueueMetricsInterval
	startQueueMetricsInterval = 5 * time.Millisecond
	defer func() { startQueueMetricsInterval = previous }()

	now := libtime.NewCurrentDateTime()
	now.SetNow(parse("2026-12-24T10:00:00Z"))
	q := newStartQueue(now)
	q.enqueue(startTask("t1", "x"), nil, nil, false)
	now.SetNow(parse("2026-12-24T10:00:30Z"))

	// next() is deliberately not called: with a pending entry it returns at
	// once, so the gauge only moves if the refresh runs on its own ticker.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.refreshMetricsLoop(ctx)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := testutil.ToFloat64(metrics.StartQueueOldestAgeSeconds); got == 30 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf(
		"executor_start_queue_oldest_age_seconds = %v while an entry waited 30s, want 30",
		testutil.ToFloat64(metrics.StartQueueOldestAgeSeconds),
	)
}

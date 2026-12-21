// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
)

// IsWithinRunWindow reports whether now falls inside the run window,
// together with the next time the window opens. A nil window admits everything.
// A window whose times cannot be parsed admits nothing, so a typo fails closed
// rather than silently disabling the constraint.
func IsWithinRunWindow(now time.Time, window *agentv1.RunWindow) (bool, time.Time) {
	if window == nil {
		return true, time.Time{}
	}
	local := now.In(runWindowLocation(window.Timezone))
	if inRunWindowAt(local, window) {
		return true, time.Time{}
	}
	return false, NextRunWindowOpen(local, window)
}

// NextRunWindowOpen returns the first minute after now at which the window
// opens. The scan is bounded to eight days, which covers every weekly shape, so
// a malformed window cannot spin.
func NextRunWindowOpen(now time.Time, window *agentv1.RunWindow) time.Time {
	if window == nil {
		return now
	}
	local := now.In(runWindowLocation(window.Timezone))
	t := local.Truncate(time.Minute).Add(time.Minute)
	for i := 0; i < 8*24*60; i++ {
		if inRunWindowAt(t, window) {
			return t
		}
		t = t.Add(time.Minute)
	}
	return now.Add(7 * 24 * time.Hour)
}

// CurrentRunWindowStart returns the instant the current run window opened. It is
// the lower bound for a per-window token sum: only runs that completed at or after
// it count toward the current window. ok is false when window is nil or now is
// outside the window — there is no current window to sum.
func CurrentRunWindowStart(now time.Time, window *agentv1.RunWindow) (time.Time, bool) {
	if window == nil {
		return time.Time{}, false
	}
	local := now.In(runWindowLocation(window.Timezone))
	if !inRunWindowAt(local, window) {
		return time.Time{}, false
	}
	// Walk back a minute at a time to the first minute outside the window; the
	// minute after it is the window's opening. Bounded to eight days, matching
	// NextRunWindowOpen, so a malformed window cannot spin.
	probe := local.Truncate(time.Minute)
	for i := 0; i < 8*24*60; i++ {
		prev := probe.Add(-time.Minute)
		if !inRunWindowAt(prev, window) {
			return probe, true
		}
		probe = prev
	}
	return time.Time{}, false
}

// TokenWindowTailGrace is how long after the agent's window closes a run that
// completes still belongs to that window. A Job admitted near the close is
// stopped by its deadline at the close, and its completed_at lands seconds to
// minutes later; without the grace that night's last runs would be charged to
// the next night. metrics_runs records no start time, so the grace is the
// line between such a tail run and a run a task's own window admitted after
// the close.
const TokenWindowTailGrace = 30 * time.Minute

// TokenWindowStart returns the lower bound for the per-window token sum: the
// agent's previous window close plus TokenWindowTailGrace. A run that
// completed between two windows — admitted outside the agent's window by a
// task's own window — is therefore charged to the next window rather than to
// none. ok is false when there is no current window to sum.
func TokenWindowStart(now time.Time, window *agentv1.RunWindow) (time.Time, bool) {
	start, ok := CurrentRunWindowStart(now, window)
	if !ok {
		return time.Time{}, false
	}
	// Walk back through the gap before the current window to the last minute
	// inside the previous one; the minute after it is the previous close.
	// Bounded to eight days like every other scan here.
	probe := start.Add(-time.Minute)
	for i := 0; i < 8*24*60; i++ {
		if inRunWindowAt(probe, window) {
			since := probe.Add(time.Minute).Add(TokenWindowTailGrace)
			// A gap shorter than the grace has no room for a gap run.
			if since.After(start) {
				return start, true
			}
			return since, true
		}
		probe = probe.Add(-time.Minute)
	}
	// Defensive: every weekly shape with a gap has an open minute within eight
	// days, and an always-open window never reaches here (CurrentRunWindowStart
	// reports no current window for it).
	return start, true
}

// SecondsUntilRunWindowClose returns how long the window stays open from now.
// The caller caps a Job's deadline with it so a run admitted near the end of the
// window is stopped when the window closes rather than running into business
// hours. ok is false when there is no window, or when the window never closes
// within the eight-day scan (a permanently open configuration).
func SecondsUntilRunWindowClose(now time.Time, window *agentv1.RunWindow) (int32, bool) {
	if window == nil {
		return 0, false
	}
	local := now.In(runWindowLocation(window.Timezone))
	if !inRunWindowAt(local, window) {
		return 0, false
	}
	probe := local.Truncate(time.Minute)
	for i := 0; i < 8*24*60; i++ {
		probe = probe.Add(time.Minute)
		if !inRunWindowAt(probe, window) {
			remaining := int32(probe.Sub(local).Seconds())
			// Seconds() truncates, so a start in the window's final second yields
			// 0 — and JobSpec rejects a non-positive ActiveDeadlineSeconds, which
			// would turn a valid spawn into a failed one. One second is the
			// smallest deadline that is still a deadline.
			if remaining < 1 {
				remaining = 1
			}
			return remaining, true
		}
	}
	return 0, false
}

func runWindowLocation(name string) *time.Location {
	if name == "" {
		return time.UTC
	}
	location, err := time.LoadLocation(name)
	if err != nil {
		return time.UTC
	}
	return location
}

// inRunWindowAt decides one instant. A window that crosses midnight is
// attributed to the day it opened on, so a Friday 20:00–06:00 window admits
// Saturday 05:00 without needing WeekendAllDay.
func inRunWindowAt(t time.Time, window *agentv1.RunWindow) bool {
	weekday := t.Weekday()
	isWeekend := weekday == time.Saturday || weekday == time.Sunday
	if window.WeekendAllDay && isWeekend {
		return true
	}
	start, startOK := parseClock(window.WeekdayStart)
	end, endOK := parseClock(window.WeekdayEnd)
	if !startOK || !endOK {
		return false
	}
	minute := t.Hour()*60 + t.Minute()
	if start == end {
		return !isWeekend
	}
	if start < end {
		return !isWeekend && minute >= start && minute < end
	}
	// The window crosses midnight: the evening half belongs to today, the
	// morning half belongs to the previous day.
	if minute >= start {
		return !isWeekend
	}
	if minute < end {
		previous := time.Weekday((int(weekday) + 6) % 7)
		return previous != time.Saturday && previous != time.Sunday
	}
	return false
}

func parseClock(value string) (int, bool) {
	parts := strings.SplitN(strings.TrimSpace(value), ":", 2)
	if len(parts) != 2 {
		return 0, false
	}
	hour, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || hour < 0 || hour > 23 {
		return 0, false
	}
	minute, err := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err != nil || minute < 0 || minute > 59 {
		return 0, false
	}
	return hour*60 + minute, true
}

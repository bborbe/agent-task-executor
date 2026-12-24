// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock

import (
	"time"

	libtime "github.com/bborbe/time"
)

// Lock is the five values written into the task file's frontmatter by a take.
type Lock struct {
	Cluster    string
	Job        string
	ID         string
	ValidUntil time.Time
	Keys       []string
}

// State is the task file's lock and task state as read from the remote head.
type State struct {
	TaskID         string
	Path           string
	LockID         string
	LockValidUntil string // raw RFC3339 as returned; empty when no lock
	LockJob        string
	Status         string
	Phase          string
	HeadSHA        string
}

// ValidUntil parses LockValidUntil as RFC3339 UTC and reports whether it parsed.
func (s State) ValidUntil() (time.Time, bool) {
	if s.LockValidUntil == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339, s.LockValidUntil)
	if err != nil {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

// MinRunSeconds is the least activeDeadlineSeconds a Job is started with.
const MinRunSeconds = 60

// CleanCheckTrustAfter is how long after the take start a clean check (no
// lock) is trusted to mean the push did not land.
const CleanCheckTrustAfter = 300 * time.Second

// PollInterval is the release/hold/cleanup tick.
const PollInterval = 10 * libtime.Second

// TakeTimeout bounds one vault-api take or release call.
const TakeTimeout = 70 * time.Second

// CheckTimeout bounds one vault-api lock check call.
const CheckTimeout = 15 * time.Second

// SuccessGrace is how long a succeeded Job's lock is held after completion
// when the result never lands in the remote task file.
const SuccessGrace = 900 * time.Second

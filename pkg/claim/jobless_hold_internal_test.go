// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"context"
	"testing"
	"time"

	libtime "github.com/bborbe/time"
)

// notRunningJobControl answers that no Job is running and counts the calls.
type notRunningJobControl struct {
	calls int
}

func (c *notRunningJobControl) IsJobRunning(context.Context, string) (bool, error) {
	c.calls++
	return false, nil
}

func (c *notRunningJobControl) DeleteJob(context.Context, string) error { return nil }

// recordingClaimClient counts releases so a test can tell whether the claim's
// refs were deleted.
type recordingClaimClient struct {
	releases int
}

func (c *recordingClaimClient) Acquire(
	context.Context,
	ClaimTarget,
	string,
	string,
	int,
) (*Claim, error) {
	return nil, nil
}

func (c *recordingClaimClient) Renew(
	context.Context,
	ClaimTarget,
	string,
	string,
	string,
	string,
	int,
) (*Claim, error) {
	return nil, nil
}

func (c *recordingClaimClient) List(context.Context, string) ([]Claim, error) {
	return nil, nil
}

func (c *recordingClaimClient) Release(context.Context, ClaimTarget, string) error {
	c.releases++
	return nil
}

func (c *recordingClaimClient) Read(context.Context, ClaimTarget) (*Claim, error) {
	return nil, ErrClaimFree
}

// TestReleaseJoblessForKeyKeepsSuccessHold pins that a claim put on its
// success hold between the jobless due-key snapshot and the per-key check is
// not released by the jobless pass: the hold is what keeps a peer from running
// a finished task again.
func TestReleaseJoblessForKeyKeepsSuccessHold(t *testing.T) {
	clock := &stepClock{now: time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)}
	job := &notRunningJobControl{}
	client := &recordingClaimClient{}
	m := &leaseManager{
		cluster:         "self",
		claimClient:     client,
		jobControl:      job,
		currentDateTime: clock,
		keyLocks:        newKeyLocks(),
		held:            map[string]*heldClaim{},
	}
	key := "claims/task/hold-race"
	now := libtime.DateTime(clock.get())
	held := &heldClaim{
		key:        key,
		taskID:     "t-hold",
		leaseUntil: libtime.DateTime(clock.get().Add(300 * time.Second)),
		// The grace has already elapsed, so without the eligibility re-check
		// the pass would release the claim.
		joblessSince: libtime.DateTime(clock.get().Add(-JoblessGrace.Duration())),
		// ReleaseAfterSuccess set the hold after the due-key snapshot.
		holdUntil: libtime.DateTime(clock.get().Add(SuccessGracePeriod)),
	}
	m.held[key] = held

	m.releaseJoblessForKey(context.Background(), key, held, now)

	if client.releases != 0 {
		t.Fatalf(
			"jobless pass released a claim under its success hold: releases = %d",
			client.releases,
		)
	}
	if _, ok := m.held[key]; !ok {
		t.Fatal("jobless pass dropped a claim under its success hold")
	}
}

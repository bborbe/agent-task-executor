// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	libtime "github.com/bborbe/time"

	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/claim/claimtest"
)

// runningJobControl reports every Job as still running.
type runningJobControl struct{ finishedJobControl }

func (runningJobControl) IsJobRunning(context.Context, string) (bool, error) {
	return true, nil
}

const handoverPRKey = "claims/pr/bborbe/attention-controller/716"

func newHandoverManager(
	t *testing.T,
	cluster string,
	client *successHoldRefClient,
	job claim.JobControl,
	clock *stepClock,
) claim.LeaseManager {
	t.Helper()
	mgr, err := claim.NewLeaseManager(
		cluster,
		claimtest.NewClient(client, clock.Now),
		job,
		clock,
		libtime.NewWaiterDuration(),
	)
	if err != nil {
		t.Fatalf("NewLeaseManager(%s) returned %v", cluster, err)
	}
	return mgr
}

func holdAfterSuccess(
	t *testing.T,
	mgr claim.LeaseManager,
	key string,
	taskID string,
	completedAt time.Time,
) {
	t.Helper()
	ctx := context.Background()
	if _, err := mgr.Claim(ctx, key, taskID); err != nil {
		t.Fatalf("claim for %s returned %v; want success", taskID, err)
	}
	if err := mgr.ReleaseAfterSuccess(ctx, key, libtime.DateTime(completedAt)); err != nil {
		t.Fatalf("ReleaseAfterSuccess returned %v; want nil", err)
	}
}

// TestSuccessHoldHandsAPRClaimToTheNextHead is the regression for the review
// start delay measured 2026-12-21: a push to a pull request whose previous head
// had just been reviewed waited out the previous review's success hold, up to
// 15 minutes, with free slots. The claim must move to the new head's task and
// must still refuse a peer.
func TestSuccessHoldHandsAPRClaimToTheNextHead(t *testing.T) {
	ctx := context.Background()
	client := newSuccessHoldRefClient()
	clock := &stepClock{now: time.Date(2026, 12, 21, 19, 5, 0, 0, time.UTC)}
	mgr := newHandoverManager(t, "nukeprod", client, finishedJobControl{}, clock)
	peer := newHandoverManager(t, "sun", client, finishedJobControl{}, clock)
	holdAfterSuccess(t, mgr, handoverPRKey, "head-1", clock.get())

	clock.set(clock.get().Add(time.Minute))
	held, err := mgr.Claim(ctx, handoverPRKey, "head-2")
	if err != nil || held == nil || held.TaskID != "head-2" {
		t.Fatalf("claim for the next head = (%v, %v); want it held by head-2", held, err)
	}
	if got := mgr.HeldClaims(); len(got) != 1 || got[0].TaskID != "head-2" {
		t.Fatalf("held claims = %v; want exactly head-2", got)
	}
	// The peer still cannot run the finished head: the key is held by its successor.
	if _, err := peer.Claim(ctx, handoverPRKey, "head-1"); !stderrors.Is(
		err,
		claim.ErrLeaseConflict,
	) {
		t.Fatalf("peer claim for the finished head returned %v; want ErrLeaseConflict", err)
	}
	// The finished head's hold must not follow the claim to its successor: a plain
	// release inside the old window ends the new claim at once.
	if err := mgr.Release(ctx, handoverPRKey); err != nil {
		t.Fatalf("Release returned %v; want nil", err)
	}
	if got := len(mgr.HeldClaims()); got != 0 {
		t.Fatalf("held claims after release = %d; want 0 — the hold moved to head-2", got)
	}
}

// TestSuccessHoldIsKept pins every case that must still conflict.
func TestSuccessHoldIsKept(t *testing.T) {
	start := time.Date(2026, 12, 21, 19, 5, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		key   string
		next  string
		job   claim.JobControl
		holds bool
	}{
		{"same task", handoverPRKey, "head-1", finishedJobControl{}, true},
		{"previous job still running", handoverPRKey, "head-2", runningJobControl{}, true},
		{"claim without a success hold", handoverPRKey, "head-2", finishedJobControl{}, false},
		{"repository claim", "claims/repo/bborbe/nuke", "head-2", finishedJobControl{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clock := &stepClock{now: start}
			mgr := newHandoverManager(t, "nukeprod", newSuccessHoldRefClient(), tc.job, clock)
			if tc.holds {
				holdAfterSuccess(t, mgr, tc.key, "head-1", start)
			} else if _, err := mgr.Claim(ctx, tc.key, "head-1"); err != nil {
				t.Fatalf("claim returned %v; want success", err)
			}
			clock.set(start.Add(time.Minute))
			if _, err := mgr.Claim(ctx, tc.key, tc.next); !stderrors.Is(
				err,
				claim.ErrLeaseConflict,
			) {
				t.Fatalf("claim returned %v; want ErrLeaseConflict", err)
			}
			if got := mgr.HeldClaims(); len(got) != 1 || got[0].TaskID != "head-1" {
				t.Fatalf("held claims = %v; want head-1 to keep the claim", got)
			}
		})
	}
}

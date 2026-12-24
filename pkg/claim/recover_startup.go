// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"context"
	"time"

	"github.com/golang/glog"
)

// recoverStartupRetryBasePause is the pause before the first retry of a failed
// startup recovery. The pause doubles per failed attempt up to
// recoverStartupRetryMaxPause.
//
// It is a var, not a const, so a test can shrink the pause.
var recoverStartupRetryBasePause = 2 * time.Second

// recoverStartupRetryMaxPause caps the growing pause between failed startup
// recovery attempts.
var recoverStartupRetryMaxPause = 30 * time.Second

// recoverStartupRetryPause returns the pause after attempts failed attempts: the
// base pause doubled per attempt, capped at recoverStartupRetryMaxPause.
func recoverStartupRetryPause(attempts int) time.Duration {
	pause := recoverStartupRetryBasePause
	for i := 1; i < attempts; i++ {
		if pause >= recoverStartupRetryMaxPause {
			return recoverStartupRetryMaxPause
		}
		pause *= 2
	}
	if pause > recoverStartupRetryMaxPause {
		return recoverStartupRetryMaxPause
	}
	return pause
}

// recoverStartupViewWait bounds how long recovery waits for the task view to
// finish replaying before it decides any claim's fate.
//
// The wait is load-bearing for correctness. A claim's Job may live outside the
// executor's namespace, and the fence finds it through the task's assignee —
// read from the view. Deciding against a view that has not caught up reads "no
// task, no Job" for a Job that is running and releases its claim: the duplicate
// the claims exist to prevent. A boot that outlasts the bound proceeds and logs
// it, so a view that never becomes ready (Kafka down) cannot stop recovery.
const recoverStartupViewWait = 60 * time.Second

// recoverStartupViewPollInterval is how often the readiness gate re-checks. A
// var, not a const, so a test can shrink the gate's latency.
var recoverStartupViewPollInterval = 500 * time.Millisecond

// RecoverAtStartup re-adopts, releases or fences the claims this cluster held
// before a restart. It retries until the first success or the end of the
// context, with a growing pause up to recoverStartupRetryMaxPause.
//
// It exists because the held set is in memory: a replaced pod starts with it
// empty, so without this step nothing renews and nothing fences the Jobs that
// pod was running. Their leases lapse, another cluster's takeover is legitimate,
// and the original Job runs on to its natural end. Every rollout replaces a pod,
// so that is not a rare path.
//
// The retry is unbounded on purpose. The claim listing fails for one to two
// minutes after a start — a restart write burst times out a claim-ref delete,
// git-rest drops its local claim mirror, and the live-origin listing of the
// whole claims prefix cannot finish inside vault-api's ten-second git-rest
// bound (measured on nuke dev 2026-12-24 10:07-10:08Z: openclaw's five attempts
// in five seconds all failed, the mirror was back at 10:08:44Z). A fixed
// handful of one-second attempts gives up inside exactly that window and leaves
// the claims unheld until they lapse. RunClaimRecovery runs as one of the
// service's concurrent run funcs, so a long retry does not hold up the boot:
// the other components start and serve while it keeps trying.
//
// It never returns an error. A git-rest outage at boot must not crash-loop an
// executor that can still process tasks.
func RecoverAtStartup(
	ctx context.Context,
	manager LeaseManager,
	viewReady func() bool,
) error {
	waitForTaskView(ctx, viewReady)
	for attempt := 1; ; attempt++ {
		err := manager.Recover(ctx)
		if err == nil {
			if attempt > 1 {
				glog.Infof("claim recovery succeeded after %d attempts", attempt)
			}
			return nil
		}
		pause := recoverStartupRetryPause(attempt)
		glog.Errorf(
			"claim recovery attempt %d failed: %v; retrying in %s",
			attempt,
			err,
			pause,
		)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(pause):
		}
	}
}

// recoverHeldKey reports whether this manager already holds either claim of a
// recovery group, and returns the held key. A held claim is left alone by
// recovery: retries run in the background, so a later listing can contain claims
// this process took itself after boot, and acting on one again would release or
// fence a claim the process is renewing (deleting the Job of a run that just
// started) or adopt it a second time. The caller holds the group's key locks, so
// a concurrent ClaimPair cannot store a claim between this check and the action
// it guards; findHeld matches both the primary and the secondary key of a pair.
func (m *leaseManager) recoverHeldKey(primary Claim, secondary *Claim) (string, bool) {
	key := claimKeyOf(primary)
	if _, held := m.findHeld(key); held {
		return key, true
	}
	if secondary != nil {
		secondKey := claimKeyOf(*secondary)
		if _, held := m.findHeld(secondKey); held {
			return secondKey, true
		}
	}
	return "", false
}

// waitForTaskView blocks until the task view has replayed, the bound expires or
// ctx is done. A nil check function means the caller has no view and every
// namespace lookup is the executor's own, so there is nothing to wait for.
func waitForTaskView(ctx context.Context, viewReady func() bool) {
	if viewReady == nil || viewReady() {
		return
	}
	glog.Infof("claim recovery: waiting up to %s for the task view replay", recoverStartupViewWait)
	deadline := time.NewTimer(recoverStartupViewWait)
	defer deadline.Stop()
	ticker := time.NewTicker(recoverStartupViewPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			glog.Warningf(
				"claim recovery: task view not ready after %s; a claim whose Job lives outside this namespace may be released",
				recoverStartupViewWait,
			)
			return
		case <-ticker.C:
			if viewReady() {
				return
			}
		}
	}
}

// RunClaimRecovery is RecoverAtStartup as a run-group member: it recovers once,
// then holds until the context is cancelled.
//
// The hold is load-bearing, not tidiness. service.Run wraps every run func in
// run.CancelOnFirstFinishWait, which cancels all the others as soon as ANY one
// returns. A recovery step that returned once it had recovered therefore ends
// the whole service a few seconds after boot — v0.30.2 did exactly that on nuke
// dev, nuke prod and sun, exiting 0 with `claim lease tick failed: context
// canceled` while every other component was still healthy. Recovering is a
// startup action, not a component with a lifetime, so it waits on the same
// context everything else waits on.
func RunClaimRecovery(
	ctx context.Context,
	manager LeaseManager,
	viewReady func() bool,
) error {
	_ = RecoverAtStartup(ctx, manager, viewReady) // never returns an error; see above
	<-ctx.Done()
	return nil
}

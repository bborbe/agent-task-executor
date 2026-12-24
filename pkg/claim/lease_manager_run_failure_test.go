// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	stderrors "errors"
	"net/http"
	"sync"

	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// recordingRunFailureRecorder records the run-failure notifications it
// receives and can fail the first N attempts, so a spec can pin the retry.
type recordingRunFailureRecorder struct {
	mu        sync.Mutex
	failFirst int
	calls     []runFailureCall
}

type runFailureCall struct {
	taskID string
	reason string
}

func (r *recordingRunFailureRecorder) RecordRunFailure(
	_ context.Context,
	taskID string,
	reason string,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, runFailureCall{taskID: taskID, reason: reason})
	if r.failFirst > 0 {
		r.failFirst--
		return stderrors.New("vault-api unavailable")
	}
	return nil
}

func (r *recordingRunFailureRecorder) snapshot() []runFailureCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]runFailureCall, len(r.calls))
	copy(result, r.calls)
	return result
}

var _ = Describe("LeaseManager run-failure recording", func() {
	var (
		ctx    context.Context
		fake   *fakeGitRest
		clock  libtime.CurrentDateTime
		job    *fakeJobControl
		record *recordingRunFailureRecorder
		mgr    claim.LeaseManager
	)

	BeforeEach(func() {
		ctx = context.Background()
		fake = newFakeGitRest()
		clock = newTestClock(leaseTestT0)
		job = newFakeJobControl(clock)
		record = &recordingRunFailureRecorder{}
		mgr = newTestManager(
			"self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock, record,
		)
	})

	AfterEach(func() {
		fake.Close()
	})

	It("records a fenced run as claim_fenced when the fence deletes the Job", func() {
		_, err := mgr.Claim(ctx, tickKey, tickTask)
		Expect(err).NotTo(HaveOccurred())
		job.SetRunning(map[string]bool{tickTask: true})
		fake.SetFault(func(fakeRequest) *fakeFault {
			return &fakeFault{Status: http.StatusInternalServerError}
		})
		fenceOffset := fenceTickOffset(0)

		clock.SetNow(leaseTestT0.Add(libtime.Duration(fenceOffset) * libtime.Second))
		Expect(mgr.Tick(ctx)).To(Succeed())

		calls := record.snapshot()
		Expect(calls).To(Equal([]runFailureCall{{
			taskID: tickTask,
			reason: claim.RunFailureReasonFenced,
		}}))
	})

	It("records a lost claim as claim_lost when the Job is deleted", func() {
		_, err := mgr.Claim(ctx, tickKey, tickTask)
		Expect(err).NotTo(HaveOccurred())
		fake.Seed(
			"refs/"+tickKey,
			"S-other",
			"other",
			"t-other",
			rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		)

		clock.SetNow(leaseTestT0.Add(claim.RenewInterval))
		Expect(mgr.Tick(ctx)).To(Succeed())

		calls := record.snapshot()
		Expect(calls).To(Equal([]runFailureCall{{
			taskID: tickTask,
			reason: claim.RunFailureReasonClaimLost,
		}}))
	})

	It("retries a failed run-failure record on later ticks until it lands", func() {
		_, err := mgr.Claim(ctx, tickKey, tickTask)
		Expect(err).NotTo(HaveOccurred())
		job.SetRunning(map[string]bool{tickTask: true})
		fake.SetFault(func(fakeRequest) *fakeFault {
			return &fakeFault{Status: http.StatusInternalServerError}
		})
		record.failFirst = 1
		fenceOffset := fenceTickOffset(0)

		clock.SetNow(leaseTestT0.Add(libtime.Duration(fenceOffset) * libtime.Second))
		Expect(mgr.Tick(ctx)).To(Succeed())
		Expect(record.snapshot()).To(HaveLen(1))

		// The recording failed, so the next tick retries it.
		clock.SetNow(
			leaseTestT0.Add(libtime.Duration(fenceOffset+10) * libtime.Second),
		)
		Expect(mgr.Tick(ctx)).To(Succeed())
		calls := record.snapshot()
		Expect(calls).To(HaveLen(2))
		Expect(calls[1]).To(Equal(calls[0]))

		// Once it landed the queue is empty and no further attempt is made.
		clock.SetNow(
			leaseTestT0.Add(libtime.Duration(fenceOffset+20) * libtime.Second),
		)
		Expect(mgr.Tick(ctx)).To(Succeed())
		Expect(record.snapshot()).To(HaveLen(2))
	})

	It("grows the pause between failed run-failure retries and caps it", func() {
		Expect(claim.RunFailureRetryBasePause).To(Equal(claim.TickInterval))
		Expect(claim.RunFailureRetryMaxPause).To(Equal(10 * libtime.Minute))

		_, err := mgr.Claim(ctx, tickKey, tickTask)
		Expect(err).NotTo(HaveOccurred())
		job.SetRunning(map[string]bool{tickTask: true})
		fake.SetFault(func(fakeRequest) *fakeFault {
			return &fakeFault{Status: http.StatusInternalServerError}
		})
		record.failFirst = 100
		fenceOffset := fenceTickOffset(0)

		tick := func(offset int) {
			clock.SetNow(leaseTestT0.Add(libtime.Duration(offset) * libtime.Second))
			Expect(mgr.Tick(ctx)).To(Succeed())
		}
		// First failure: the next attempt waits one base pause (10 s = one tick).
		tick(fenceOffset)
		Expect(record.snapshot()).To(HaveLen(1))
		// Second failure: the pause doubles to 20 s, so the tick at +10 s is
		// skipped and the one at +20 s retries.
		tick(fenceOffset + 10)
		Expect(record.snapshot()).To(HaveLen(2))
		tick(fenceOffset + 20)
		Expect(record.snapshot()).To(HaveLen(2))
		// Third failure at +30 s: the pause is 40 s, so +40, +50 and +60 s are
		// skipped and +70 s retries.
		tick(fenceOffset + 30)
		Expect(record.snapshot()).To(HaveLen(3))
		for _, offset := range []int{40, 50, 60} {
			tick(fenceOffset + offset)
		}
		Expect(record.snapshot()).To(HaveLen(3))
		tick(fenceOffset + 70)
		Expect(record.snapshot()).To(HaveLen(4))
		// Fourth failure at +70 s: the pause is 80 s, so +150 s retries.
		tick(fenceOffset + 150)
		Expect(record.snapshot()).To(HaveLen(5))
		// Fifth failure at +150 s: the pause is 160 s, so +310 s retries.
		tick(fenceOffset + 310)
		Expect(record.snapshot()).To(HaveLen(6))
		// Sixth failure at +310 s: the pause is 320 s, so +630 s retries.
		tick(fenceOffset + 630)
		Expect(record.snapshot()).To(HaveLen(7))
		// Seventh failure at +630 s: the pause would double to 640 s, but the cap
		// holds it at RunFailureRetryMaxPause (600 s), so +1230 s retries and
		// every tick before it is skipped.
		for _, offset := range []int{640, 700, 900, 1100, 1220} {
			tick(fenceOffset + offset)
		}
		Expect(record.snapshot()).To(HaveLen(7))
		tick(fenceOffset + 1230)
		Expect(record.snapshot()).To(HaveLen(8))
		// Eighth failure at +1230 s: still capped at 600 s, so +1830 s retries.
		tick(fenceOffset + 1500)
		Expect(record.snapshot()).To(HaveLen(8))
		tick(fenceOffset + 1830)
		Expect(record.snapshot()).To(HaveLen(9))
	})

	It("keeps a healthy running Job alive through 15 minutes of failed renewals", func() {
		// The stated bound: an outage starting just before a due renewal still
		// leaves LeaseDuration - FenceMargin - FenceLead - RenewInterval of
		// failed renewals before the fence fires.
		worstCase := claim.LeaseDuration - claim.FenceMargin - claim.FenceLead -
			claim.RenewInterval
		Expect(int(worstCase / libtime.Second)).To(BeNumerically(">=", 15*60))

		_, err := mgr.Claim(ctx, tickKey, tickTask)
		Expect(err).NotTo(HaveOccurred())
		job.SetRunning(map[string]bool{tickTask: true})
		fake.SetFault(func(fakeRequest) *fakeFault {
			return &fakeFault{Status: http.StatusInternalServerError}
		})

		for offset := 10; offset <= 900; offset += 10 {
			clock.SetNow(leaseTestT0.Add(libtime.Duration(offset) * libtime.Second))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(job.DeleteCallCount(tickTask)).To(Equal(0))
		}
		Expect(mgr.HeldClaims()).To(HaveLen(1))
	})
})

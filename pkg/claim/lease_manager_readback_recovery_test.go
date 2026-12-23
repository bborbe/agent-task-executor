// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	stderrors "errors"
	"net/http"

	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

var _ = Describe("LeaseManager read-back recovery", func() {
	var (
		ctx   context.Context
		fake  *fakeGitRest
		clock libtime.CurrentDateTime
		job   *fakeJobControl
	)

	BeforeEach(func() {
		ctx = context.Background()
		fake = newFakeGitRest()
		clock = newTestClock(leaseTestT0)
		job = newFakeJobControl(clock)
	})

	AfterEach(func() {
		fake.Close()
	})

	// The defect: the read-back after a non-conflict error ran on the caller's
	// context. A caller whose deadline expired mid-Put therefore killed the
	// recovery exactly when it was needed, and a push that had in fact landed was
	// recorded as an error — leaving a lease nobody owned until it expired.
	It("recovers the claim when the caller's context is cancelled mid-Put", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		callerCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		fake.SetFault(func(req fakeRequest) *fakeFault {
			if req.Method != http.MethodPut {
				return nil
			}
			// The write is stored first, then the caller's context is cancelled
			// before the response reaches it: the cancelled-request case, with the
			// stored state guaranteed observable to the read-back.
			return &fakeFault{
				Status:     http.StatusInternalServerError,
				Apply:      true,
				AfterApply: cancel,
			}
		})

		before := snapshotClaims()
		held, err := mgr.Claim(callerCtx, "claims/task/cancel", "t-cancel")
		Expect(err).NotTo(HaveOccurred())
		Expect(held).NotTo(BeNil())
		Expect(held.Key).To(Equal("claims/task/cancel"))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		stored, ok := fake.Ref("refs/claims/task/cancel")
		Expect(ok).To(BeTrue())
		Expect(held.LeaseToken).To(Equal(stored.Sha))
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"recovered": 1})
	})

	// Negative control: a 409 is a conflict, never a recovery. If the conflict
	// path reached the read-back at all, the counter delta would read `error`
	// rather than `conflict`, and the listing request below would appear.
	It("treats a 409 as a conflict and never reads the claim back", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		fake.Seed(
			"refs/claims/task/taken",
			"0000000000000000000000000000000000000001",
			"other",
			"t-other",
			rfc3339(clock.Now().Add(claim.LeaseDuration)),
		)

		before := snapshotClaims()
		held, err := mgr.Claim(ctx, "claims/task/taken", "t-taken")
		Expect(held).To(BeNil())
		Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeTrue())
		// The typed acquire reads the claim before it writes, so one GET is
		// expected. What must not happen is a read AFTER the failed write: a
		// conflict is final and is never recovered by reading it back.
		Expect(requestsMatching(fake.Requests(), http.MethodGet, "")).To(HaveLen(1))
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"conflict": 1})
	})

	// The recovery is only for our own write. A read-back that shows another
	// writer must return the original error and leave the claim unheld — adopting
	// it would hand us a lease someone else holds.
	It("does not recover a read-back that shows another writer", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		fake.SetFault(func(req fakeRequest) *fakeFault {
			if req.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{
				Status: http.StatusInternalServerError,
				Apply:  true,
				// Overwrite our write with another cluster's triple once it is stored,
				// so the read-back sees a writer that is not us.
				AfterApply: func() {
					fake.Seed(
						"refs/claims/task/other",
						"0000000000000000000000000000000000000003",
						"other",
						"t-other",
						rfc3339(clock.Now().Add(claim.LeaseDuration)),
					)
				},
			}
		})

		before := snapshotClaims()
		held, err := mgr.Claim(ctx, "claims/task/other", "t-mine")
		Expect(held).To(BeNil())
		Expect(err).To(HaveOccurred())
		Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeFalse())
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"error": 1})
	})

	// The other half of the fix: only the post-error read-back escapes the
	// caller's cancellation. A pre-check listing is not recovery — an
	// already-expired caller must still be refused, so widening the escape to it
	// would be a bug. If this listing moved onto the recovery context it would
	// succeed and answer `takeover_too_early` for the live seeded lease, not
	// `error`.
	It("keeps a pre-check listing on the caller's context", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		fake.Seed(
			"refs/claims/task/precheck",
			"0000000000000000000000000000000000000002",
			"other",
			"t-other",
			rfc3339(clock.Now().Add(claim.LeaseDuration)),
		)
		callerCtx, cancel := context.WithCancel(ctx)
		cancel()

		before := snapshotClaims()
		_, err := mgr.Takeover(callerCtx, "claims/task/precheck", "t-mine")
		Expect(err).To(HaveOccurred())
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"error": 1})
	})

	// A renew that landed but whose 409 response was lost must not be read as a
	// lost lease: the read-back shows this holder with a new token, so the listed
	// token and lease are adopted and the running Job stays alive.
	It("recovers a renew whose 409 response was lost after the write landed", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		held, err := mgr.Claim(ctx, "claims/task/renew-lost", "t-renew-lost")
		Expect(err).NotTo(HaveOccurred())
		fake.SetFault(func(req fakeRequest) *fakeFault {
			if req.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{Status: http.StatusConflict, Apply: true}
		})
		clock.SetNow(leaseTestT0.Add(claim.RenewInterval))
		before := snapshotClaims()
		Expect(mgr.Tick(ctx)).To(Succeed())
		stored, ok := fake.Ref("refs/claims/task/renew-lost")
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).NotTo(Equal(held.LeaseToken))
		Expect(job.DeleteCallCount("t-renew-lost")).To(Equal(0))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		Expect(mgr.HeldClaims()[0].LeaseToken).To(Equal(stored.Sha))
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"recovered": 1})
	})

	// A 409 on the holder's own renewal is not proof of a takeover: a git-rest
	// conflict while the claim still names this holder must keep the Job. The
	// claim is re-read before fencing and, because it still names us with the
	// same token, the interval is a failed renew — not a lost lease.
	It("keeps the Job when a 409 renew finds the claim still naming this holder", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		_, err := mgr.Claim(ctx, "claims/task/renew-same-holder", "t-renew-same-holder")
		Expect(err).NotTo(HaveOccurred())
		fake.SetFault(func(req fakeRequest) *fakeFault {
			if req.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{Status: http.StatusConflict}
		})
		clock.SetNow(leaseTestT0.Add(claim.RenewInterval))
		before := snapshotClaims()
		Expect(mgr.Tick(ctx)).To(Succeed())
		Expect(job.DeleteCallCount("t-renew-same-holder")).To(Equal(0))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"renew_failed": 1})
	})

	// A genuine lost lease still loses the claim: the seeded claim names another
	// holder, so the read-back deletes the Job and drops the claim.
	It("loses the claim when the renew read-back shows another holder", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		_, err := mgr.Claim(ctx, "claims/task/renew-other", "t-renew-other")
		Expect(err).NotTo(HaveOccurred())
		fake.Seed(
			"refs/claims/task/renew-other",
			"S-other",
			"other",
			"t-other",
			rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		)
		clock.SetNow(leaseTestT0.Add(claim.RenewInterval))
		before := snapshotClaims()
		Expect(mgr.Tick(ctx)).To(Succeed())
		Expect(job.DeleteCallCount("t-renew-other")).To(Equal(1))
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"claim_lost": 1})
	})

	// MarkSpawned is covered by the same read-back: a marker write that landed
	// but lost its response adopts the listed token, and the next renew uses it.
	It("adopts the listed token when a MarkSpawned response is lost", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		held, err := mgr.Claim(ctx, "claims/task/mark-lost", "t-mark-lost")
		Expect(err).NotTo(HaveOccurred())
		fake.SetFault(func(req fakeRequest) *fakeFault {
			if req.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{Status: http.StatusInternalServerError, Apply: true}
		})
		Expect(mgr.MarkSpawned(ctx, "claims/task/mark-lost")).To(Succeed())
		stored, ok := fake.Ref("refs/claims/task/mark-lost")
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).NotTo(Equal(held.LeaseToken))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		Expect(mgr.HeldClaims()[0].LeaseToken).To(Equal(stored.Sha))

		fake.SetFault(nil)
		fake.ResetRequests()
		clock.SetNow(leaseTestT0.Add(claim.RenewInterval))
		before := snapshotClaims()
		Expect(mgr.Tick(ctx)).To(Succeed())
		puts := requestsMatching(fake.Requests(), http.MethodPut, "claims/task/mark-lost")
		Expect(puts).To(HaveLen(1))
		Expect(putExpectedSha(puts[0])).To(Equal(stored.Sha))
		Expect(puts[0].Status).To(Equal(http.StatusOK))
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"renewed": 1})
	})

	// A marker write that failed without landing must not adopt anything: the
	// read-back lists the unchanged token, so the error is returned and the held
	// token stays as it was.
	It("returns the error when a failed MarkSpawned write did not land", func() {
		mgr := newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
		held, err := mgr.Claim(ctx, "claims/task/mark-failed", "t-mark-failed")
		Expect(err).NotTo(HaveOccurred())
		fake.SetFault(func(req fakeRequest) *fakeFault {
			if req.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{Status: http.StatusInternalServerError}
		})
		Expect(mgr.MarkSpawned(ctx, "claims/task/mark-failed")).To(HaveOccurred())
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		Expect(mgr.HeldClaims()[0].LeaseToken).To(Equal(held.LeaseToken))
	})
})

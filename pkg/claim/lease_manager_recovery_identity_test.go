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

// A read-back after a failed acquire counts as recovered only when it is this
// call's write. The holder is shared by every executor and every earlier pod of
// the cluster, and a create has no prior token to compare, so the task id and a
// fresh lease carry the proof: a claim for another run, or one whose lease does
// not end about now + LeaseDuration, is not this call's write.
var _ = Describe("LeaseManager read-back identity after a failed acquire", func() {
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

	It("does not recover a read-back whose task id is another run's", func() {
		key := "claims/repo/bborbe/nuke"
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodPut {
				return nil
			}
			// The write fails without landing; the read-back shows a fresh claim
			// this cluster holds for another run.
			fake.Seed(
				"refs/"+key,
				"S-other",
				"self",
				"t-other",
				rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
			)
			return &fakeFault{Status: http.StatusInternalServerError}
		})

		before := snapshotClaims()
		held, err := mgr.Claim(ctx, key, "t-mine")
		Expect(held).To(BeNil())
		Expect(err).To(HaveOccurred())
		Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeFalse())
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"error": 1})
	})

	It("does not recover a read-back whose lease is not fresh", func() {
		key := "claims/task/fresh"
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodPut {
				return nil
			}
			// Our own task and holder, a live lease, but one that ends two minutes
			// before a write made now would: an older claim of this cluster. The
			// task id is the one the address carries, so the read-back clears the
			// task check and is rejected by the lease-freshness check alone.
			fake.Seed(
				"refs/"+key,
				"S-old",
				"self",
				"fresh",
				rfc3339(leaseTestT0.Add(claim.LeaseDuration-120*libtime.Second)),
			)
			return &fakeFault{Status: http.StatusInternalServerError}
		})

		before := snapshotClaims()
		held, err := mgr.Claim(ctx, key, "t-fresh")
		Expect(held).To(BeNil())
		Expect(err).To(HaveOccurred())
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"error": 1})
	})

	// A write that landed but answered only after RequestTimeout, whose read-back
	// then ran for up to ReadBackTimeout, is still this call's write: the lease it
	// shows is up to both bounds older than now + LeaseDuration, and the skew
	// must cover them or a slow recovery is falsely rejected.
	It("recovers a read-back whose lease aged by the write and read-back bounds", func() {
		key := "claims/task/slow"
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{
				Status: http.StatusInternalServerError,
				Apply:  true,
				AfterApply: func() {
					clock.SetNow(
						leaseTestT0.Add(claim.RequestTimeout + claim.ReadBackTimeout),
					)
				},
			}
		})

		before := snapshotClaims()
		held, err := mgr.Claim(ctx, key, "t-slow")
		Expect(err).NotTo(HaveOccurred())
		Expect(held).NotTo(BeNil())
		Expect(held.Key).To(Equal(key))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"recovered": 1})
	})

	// A read-back that still carries the prior claim's token is that prior
	// claim, not the write this call made — even when the lease it shows is
	// fresh and every other check passes.
	It("does not recover a read-back that still carries the prior token", func() {
		key := "claims/task/prior"
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)
		fake.Seed(
			"refs/"+key,
			"S-prior",
			"self",
			"prior",
			rfc3339(leaseTestT0.Add(-claim.TakeoverGrace-libtime.Minute)),
		)
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodPut {
				return nil
			}
			return &fakeFault{
				Status: http.StatusInternalServerError,
				Apply:  true,
				// The write landed, but the read-back shows the prior claim's token
				// with a fresh lease: the token proves it is not this call's write.
				AfterApply: func() {
					fake.Seed(
						"refs/"+key,
						"S-prior",
						"self",
						"prior",
						rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
					)
				},
			}
		})

		before := snapshotClaims()
		result, err := mgr.Takeover(ctx, key, "t-new")
		Expect(result).To(BeNil())
		Expect(err).To(HaveOccurred())
		Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeFalse())
		Expect(mgr.HeldClaims()).To(BeEmpty())
		expectClaimDelta(before, snapshotClaims(), map[string]float64{"error": 1})
	})
})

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
			// before a write made now would: an older claim of this cluster.
			fake.Seed(
				"refs/"+key,
				"S-old",
				"self",
				"t-fresh",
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
})

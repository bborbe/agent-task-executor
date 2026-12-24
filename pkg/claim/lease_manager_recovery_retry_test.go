// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	"net/http"
	"sync"

	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// Startup recovery retries in the background until the first success, so a
// later attempt's listing can contain claims this process took itself after
// boot — and an earlier attempt may have adopted claims before a later one
// failed. Recovery must leave a claim this process already holds alone:
// releasing it, fencing its Job, or adopting it a second time would act on a
// claim the process is actively renewing.
var _ = Describe("LeaseManager recovery retry against a claim it took itself", func() {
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

	// The adopt/release branch: a claim held by this process whose Job is not
	// running would be released by a recovery that does not check the held set.
	It("leaves a claim it took itself between two recovery attempts alone", func() {
		key := "claims/task/taken"
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)
		var mu sync.Mutex
		listFails := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet || request.RawQuery != "prefix=claims%2F" {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if listFails {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})

		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		mu.Lock()
		listFails = false
		mu.Unlock()
		_, err := mgr.Claim(ctx, key, "t-taken")
		Expect(err).NotTo(HaveOccurred())

		Expect(mgr.Recover(ctx)).To(Succeed())
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		stored, ok := fake.Ref("refs/" + key)
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal(mgr.HeldClaims()[0].LeaseToken))
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, key)).To(BeEmpty())
	})

	// The fence branch: a claim held by this process whose lease reaches the
	// fence point would be fenced by a recovery that does not check the held
	// set — deleting the Job of the run it is renewing.
	It("does not fence a claim it holds when its lease reaches the fence point", func() {
		key := "claims/task/taken"
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)
		job.SetRunning(map[string]bool{"t-taken": true})
		_, err := mgr.Claim(ctx, key, "t-taken")
		Expect(err).NotTo(HaveOccurred())

		clock.SetNow(leaseTestT0.Add(claim.LeaseDuration - 30*libtime.Second))
		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-taken")).To(Equal(0))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		_, ok := fake.Ref("refs/" + key)
		Expect(ok).To(BeTrue())
	})
})

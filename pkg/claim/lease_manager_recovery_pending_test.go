// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"sync"

	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// getRefsRequests returns the GET refs requests whose prefix is exactly prefix.
// A full List uses prefix "claims/"; the single-ref Read of a task claim uses
// its own key as the prefix.
func getRefsRequests(fake *fakeGitRest, prefix string) []fakeRequest {
	want := "prefix=" + url.QueryEscape(prefix)
	result := make([]fakeRequest, 0)
	for _, request := range fake.Requests() {
		if request.Method == http.MethodGet && request.RawQuery == want {
			result = append(result, request)
		}
	}
	return result
}

// Startup recovery retries after a failed walk must not re-list every claim or
// re-read every claim with a full listing: during a claim-store stall each full
// listing times out, and the old retry put one listing per claim on a store
// that was already saturated (measured on nuke dev 2026-12-24: openclaw issued
// 10 listings per attempt). A retry walks only the pending claims, each with
// the single-ref Read, and the pending set ends for a claim that is gone, taken
// over by a peer, already held, or whose lease has lapsed past TakeoverGrace.
var _ = Describe("LeaseManager pending-only recovery retry", func() {
	var (
		ctx   context.Context
		fake  *fakeGitRest
		clock libtime.CurrentDateTime
		job   *fakeJobControl
		mgr   claim.LeaseManager
	)

	far := func() string {
		return rfc3339(leaseTestT0.Add(1000 * libtime.Second))
	}

	seedTask := func(taskID, sha string) {
		fake.Seed("refs/claims/task/"+taskID, sha, "self", taskID, far())
	}

	BeforeEach(func() {
		ctx = context.Background()
		fake = newFakeGitRest()
		clock = newTestClock(leaseTestT0)
		job = newFakeJobControl(clock)
		mgr = newTestManager("self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock)
	})

	AfterEach(func() {
		fake.Close()
	})

	It("re-reads each listed claim with the single-ref Read and lists only once", func() {
		seedTask("t-a", "SA")
		seedTask("t-b", "SB")
		seedTask("t-c", "SC")
		job.SetRunning(map[string]bool{"t-a": true, "t-b": true, "t-c": true})

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(getRefsRequests(fake, "claims/")).To(HaveLen(1))
		Expect(getRefsRequests(fake, "claims/task/t-a")).To(HaveLen(1))
		Expect(getRefsRequests(fake, "claims/task/t-b")).To(HaveLen(1))
		Expect(getRefsRequests(fake, "claims/task/t-c")).To(HaveLen(1))
		Expect(mgr.HeldClaims()).To(HaveLen(3))
	})

	It("retries only the pending claims, with no initial List", func() {
		seedTask("t-a", "SA")
		seedTask("t-b", "SB")
		seedTask("t-c", "SC")
		job.SetRunning(map[string]bool{"t-a": true, "t-b": true, "t-c": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})

		Expect(mgr.Recover(ctx)).To(HaveOccurred())
		Expect(mgr.HeldClaims()).To(HaveLen(2))

		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(getRefsRequests(fake, "claims/")).To(BeEmpty())
		Expect(getRefsRequests(fake, "claims/task/t-b")).To(HaveLen(1))
		Expect(getRefsRequests(fake, "claims/task/t-a")).To(BeEmpty())
		Expect(getRefsRequests(fake, "claims/task/t-c")).To(BeEmpty())
		Expect(mgr.HeldClaims()).To(HaveLen(3))
	})

	It("leaves a pending claim taken over by a peer meanwhile untouched", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		// A peer took the claim over while it was pending.
		fake.Seed("refs/claims/task/t-b", "S-PEER", "sun", "t-b", far())
		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(mgr.HeldClaims()).To(BeEmpty())
		Expect(requestsMatching(fake.Requests(), http.MethodPut, "")).To(BeEmpty())
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(BeEmpty())
		stored, ok := fake.Ref("refs/claims/task/t-b")
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal("S-PEER"))

		// The pending set ended: the next Recover starts from a fresh List.
		fake.ResetRequests()
		Expect(mgr.Recover(ctx)).To(Succeed())
		Expect(getRefsRequests(fake, "claims/")).To(HaveLen(1))
	})

	It("fences the own Job when a pending claim's lease lapses past TakeoverGrace", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		// The lease was 1000 s; past its end plus TakeoverGrace a peer may take
		// the claim over, so the retry ends — but this cluster's Job is still
		// running and is fenced first, as recoverFenceGroup would.
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))
		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-b")).To(Equal(1))
		Expect(mgr.HeldClaims()).To(BeEmpty())
		Expect(getRefsRequests(fake, "claims/")).To(BeEmpty())
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(HaveLen(1))
	})

	It("drops a pending claim whose lease lapsed past TakeoverGrace and Job is gone", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		job.SetRunning(map[string]bool{"t-b": false})
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))
		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-b")).To(Equal(0))
		Expect(mgr.HeldClaims()).To(BeEmpty())
		Expect(getRefsRequests(fake, "claims/")).To(BeEmpty())
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(HaveLen(1))
	})

	It("does not fence a lapsed pending claim's Job when this holder re-acquired it", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		// After TakeoverGrace this same holder takes the claim again for a new
		// run and starts a new Job. The stale pending snapshot must not fence it.
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))
		mu.Lock()
		failB = false
		mu.Unlock()
		_, err := mgr.Takeover(ctx, "claims/task/t-b", "t-b")
		Expect(err).NotTo(HaveOccurred())
		held := mgr.HeldClaims()
		Expect(held).To(HaveLen(1))
		newToken := held[0].LeaseToken
		Expect(newToken).NotTo(Equal("SB"))
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-b")).To(Equal(0))
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(BeEmpty())
		stored, ok := fake.Ref("refs/claims/task/t-b")
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal(newToken))
		Expect(mgr.HeldClaims()).To(HaveLen(1))
	})

	It("stops the own Job when a peer took the lapsed pending claim over", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		fake.Seed("refs/claims/task/t-b", "S-PEER", "sun", "t-b", far())
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))
		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		// The own Job from before the restart is stopped; the peer's claim is
		// never touched (no DELETE, ref still the peer's).
		Expect(job.DeleteCallCount("t-b")).To(Equal(1))
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(BeEmpty())
		stored, ok := fake.Ref("refs/claims/task/t-b")
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal("S-PEER"))
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	It("stops the own Job when the lapsed pending claim is free", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		fake.DeleteRef("refs/claims/task/t-b")
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))
		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-b")).To(Equal(1))
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(BeEmpty())
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	It("drops a lapsed pending claim whose claim is free and Job already finished", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		fake.DeleteRef("refs/claims/task/t-b")
		job.SetRunning(map[string]bool{"t-b": false})
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))
		mu.Lock()
		failB = false
		mu.Unlock()
		fake.ResetRequests()

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-b")).To(Equal(0))
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(BeEmpty())
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	It("keeps a lapsed pending claim for the fence when the Job check fails", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": true})
		var mu sync.Mutex
		failB := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet ||
				request.RawQuery != "prefix="+url.QueryEscape("claims/task/t-b") {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if failB {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		Expect(mgr.Recover(ctx)).To(HaveOccurred())

		job.SetRunningFn(func(string, int) (bool, error) {
			return false, errors.New("kube api unavailable")
		})
		clock.SetNow(leaseTestT0.Add(1000*libtime.Second + claim.TakeoverGrace + libtime.Second))

		// The Job check failed, so the claim stays pending for the fence only;
		// the store read still fails too, so the retry continues and no Job is
		// deleted yet.
		Expect(mgr.Recover(ctx)).To(HaveOccurred())
		Expect(job.DeleteCallCount("t-b")).To(Equal(0))

		mu.Lock()
		failB = false
		mu.Unlock()
		job.SetRunning(map[string]bool{"t-b": true})
		Expect(mgr.Recover(ctx)).To(Succeed())
		Expect(job.DeleteCallCount("t-b")).To(Equal(1))
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	It("releases a claim whose Job is gone and does not retry it", func() {
		seedTask("t-b", "SB")
		job.SetRunning(map[string]bool{"t-b": false})

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(requestsMatching(fake.Requests(), http.MethodDelete, "")).To(HaveLen(1))
		Expect(mgr.HeldClaims()).To(BeEmpty())

		fake.ResetRequests()
		Expect(mgr.Recover(ctx)).To(Succeed())
		Expect(getRefsRequests(fake, "claims/")).To(HaveLen(1))
	})

	It("falls back to the listing for a claim whose lease cannot be parsed", func() {
		fake.Seed("refs/claims/task/t-bad", "SBAD", "self", "t-bad", "not-a-date")
		job.SetRunning(map[string]bool{"t-bad": true})

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-bad")).To(Equal(1))
		Expect(getRefsRequests(fake, "claims/task/t-bad")).To(HaveLen(1))
		Expect(getRefsRequests(fake, "claims/")).To(HaveLen(2))
	})
})

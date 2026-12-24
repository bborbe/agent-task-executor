// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"

	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// The clean-up at startup reads the listing once and walks it claim by claim.
// On a long listing that walk takes tens of minutes, and a claim this executor
// took for a new Job in the meantime still appears in the old listing with its
// old lease. Recovery must read each claim again before it acts, and leave a
// claim that changed alone.
var _ = Describe("LeaseManager startup recovery against a stale listing", func() {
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

	It("leaves a claim taken during the clean-up alone and does not delete its Job", func() {
		key := "claims/task/old"
		// The claim the executor holds now for a new Job: a fresh token and a
		// live lease. The listing below still shows the old expired claim.
		fake.Seed(
			"refs/"+key,
			"S-new",
			"self",
			"t-old",
			rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		)
		job.SetRunning(map[string]bool{"t-old": true})
		oldListing, err := json.Marshal([]claim.ClaimRef{{
			Ref:        "refs/" + key,
			Sha:        "S-old",
			Cluster:    "self",
			TaskID:     "t-old",
			LeaseUntil: rfc3339(leaseTestT0),
		}})
		Expect(err).NotTo(HaveOccurred())
		var mu sync.Mutex
		gets := 0
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			gets++
			if gets == 1 {
				return &fakeFault{Status: http.StatusOK, Body: string(oldListing)}
			}
			return nil
		})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-old")).To(Equal(0))
		stored, ok := fake.Ref("refs/" + key)
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal("S-new"))
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	// A transient re-read error must not leave the claim unfenced: the error is
	// returned so RecoverAtStartup retries the whole recovery, and the claim is
	// still fenced once the read succeeds.
	It("returns a re-read error so the retry fences the claim", func() {
		key := "claims/task/old"
		fake.Seed("refs/"+key, "S-old", "self", "t-old", rfc3339(leaseTestT0))
		job.SetRunning(map[string]bool{"t-old": true})
		var mu sync.Mutex
		gets := 0
		failReread := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			gets++
			if gets > 1 && failReread {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(HaveOccurred())
		Expect(job.DeleteCallCount("t-old")).To(Equal(0))
		stored, ok := fake.Ref("refs/" + key)
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal("S-old"))

		mu.Lock()
		failReread = false
		mu.Unlock()
		Expect(mgr.Recover(ctx)).To(Succeed())
		Expect(job.DeleteCallCount("t-old")).To(Equal(1))
		_, ok = fake.Ref("refs/" + key)
		Expect(ok).To(BeFalse())
	})

	// The adopt branch acts on the listed claim too: it adopts a claim whose Job
	// is running and releases one whose Job is not. A claim that changed since
	// the listing must be left alone there as well.
	It("does not adopt a claim that changed since the listing", func() {
		key := "claims/task/old"
		fake.Seed(
			"refs/"+key,
			"S-new",
			"self",
			"t-old",
			rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		)
		job.SetRunning(map[string]bool{"t-old": true})
		oldListing, err := json.Marshal([]claim.ClaimRef{{
			Ref:        "refs/" + key,
			Sha:        "S-old",
			Cluster:    "self",
			TaskID:     "t-old",
			LeaseUntil: rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		}})
		Expect(err).NotTo(HaveOccurred())
		var mu sync.Mutex
		gets := 0
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			gets++
			if gets == 1 {
				return &fakeFault{Status: http.StatusOK, Body: string(oldListing)}
			}
			return nil
		})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	It("does not release a claim that changed since the listing", func() {
		key := "claims/task/old"
		fake.Seed(
			"refs/"+key,
			"S-new",
			"self",
			"t-old",
			rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		)
		oldListing, err := json.Marshal([]claim.ClaimRef{{
			Ref:        "refs/" + key,
			Sha:        "S-old",
			Cluster:    "self",
			TaskID:     "t-old",
			LeaseUntil: rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		}})
		Expect(err).NotTo(HaveOccurred())
		var mu sync.Mutex
		gets := 0
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			gets++
			if gets == 1 {
				return &fakeFault{Status: http.StatusOK, Body: string(oldListing)}
			}
			return nil
		})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(requestsMatching(fake.Requests(), http.MethodDelete, key)).To(BeEmpty())
		stored, ok := fake.Ref("refs/" + key)
		Expect(ok).To(BeTrue())
		Expect(stored.Sha).To(Equal("S-new"))
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	// A claim that vanished between the listing and the re-read is not acted on:
	// no Job is deleted and no DELETE is sent for a claim that is no longer there.
	It("leaves a claim that vanished since the listing alone", func() {
		key := "claims/task/gone"
		job.SetRunning(map[string]bool{"t-gone": true})
		oldListing, err := json.Marshal([]claim.ClaimRef{{
			Ref:        "refs/" + key,
			Sha:        "S-old",
			Cluster:    "self",
			TaskID:     "t-gone",
			LeaseUntil: rfc3339(leaseTestT0),
		}})
		Expect(err).NotTo(HaveOccurred())
		var mu sync.Mutex
		gets := 0
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			gets++
			if gets == 1 {
				return &fakeFault{Status: http.StatusOK, Body: string(oldListing)}
			}
			return nil
		})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-gone")).To(Equal(0))
		Expect(requestsMatching(fake.Requests(), http.MethodDelete, key)).To(BeEmpty())
		Expect(mgr.HeldClaims()).To(BeEmpty())
	})

	// The adopt branch returns a failed re-read too, so RecoverAtStartup retries
	// the recovery instead of adopting a claim whose current state was unread.
	It("returns an adopt-branch re-read error so the retry adopts the claim", func() {
		key := "claims/task/live"
		fake.Seed(
			"refs/"+key,
			"S-old",
			"self",
			"t-live",
			rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		)
		job.SetRunning(map[string]bool{"t-live": true})
		oldListing, err := json.Marshal([]claim.ClaimRef{{
			Ref:        "refs/" + key,
			Sha:        "S-old",
			Cluster:    "self",
			TaskID:     "t-live",
			LeaseUntil: rfc3339(leaseTestT0.Add(claim.LeaseDuration)),
		}})
		Expect(err).NotTo(HaveOccurred())
		var mu sync.Mutex
		gets := 0
		failReread := true
		fake.SetFault(func(request fakeRequest) *fakeFault {
			if request.Method != http.MethodGet {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			gets++
			if gets == 1 {
				return &fakeFault{Status: http.StatusOK, Body: string(oldListing)}
			}
			if failReread {
				return &fakeFault{Status: http.StatusInternalServerError}
			}
			return nil
		})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(HaveOccurred())
		Expect(mgr.HeldClaims()).To(BeEmpty())

		mu.Lock()
		failReread = false
		mu.Unlock()
		Expect(mgr.Recover(ctx)).To(Succeed())
		Expect(mgr.HeldClaims()).To(HaveLen(1))
		Expect(mgr.HeldClaims()[0].Key).To(Equal(key))
	})

	// Negative control: an unchanged claim is still fenced and its Job deleted.
	It("fences a claim that is still the one the listing showed", func() {
		key := "claims/task/old"
		fake.Seed("refs/"+key, "S-old", "self", "t-old", rfc3339(leaseTestT0))
		job.SetRunning(map[string]bool{"t-old": true})
		mgr := newTestManager(
			"self",
			claim.NewClaimRefClient(fake.URL(), "", ""),
			job,
			clock,
		)

		Expect(mgr.Recover(ctx)).To(Succeed())

		Expect(job.DeleteCallCount("t-old")).To(Equal(1))
		_, ok := fake.Ref("refs/" + key)
		Expect(ok).To(BeFalse())
	})
})

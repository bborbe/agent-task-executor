// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim_test

import (
	"context"
	stderrors "errors"
	"net/http"
	"sync"
	"time"

	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/claim/claimtest"
)

// blockingClaimClient wraps a ClaimClient and can hold one key's call open on a
// gate, so a test can keep one claim's HTTP call in flight while another key
// works. It is the slow claim-ref push the per-key locking exists for.
type blockingClaimClient struct {
	inner claim.ClaimClient
	mu    sync.Mutex
	gates map[string]*callGate
}

type callGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingClaimClient(inner claim.ClaimClient) *blockingClaimClient {
	return &blockingClaimClient{inner: inner, gates: map[string]*callGate{}}
}

// hold makes every call method for key block until release is called. It
// returns a channel that receives one value each time a call enters the gate.
func (c *blockingClaimClient) hold(
	method string,
	key string,
) (entered <-chan struct{}, release func()) {
	gate := &callGate{
		entered: make(chan struct{}, 16),
		release: make(chan struct{}),
	}
	c.mu.Lock()
	c.gates[method+"|"+key] = gate
	c.mu.Unlock()
	return gate.entered, func() {
		gate.once.Do(func() { close(gate.release) })
	}
}

func (c *blockingClaimClient) wait(
	ctx context.Context,
	method string,
	target claim.ClaimTarget,
) error {
	key, ok := claim.KeyFor(target)
	if !ok {
		return nil
	}
	c.mu.Lock()
	gate := c.gates[method+"|"+key]
	c.mu.Unlock()
	if gate == nil {
		return nil
	}
	select {
	case gate.entered <- struct{}{}:
	default:
	}
	select {
	case <-gate.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *blockingClaimClient) Acquire(
	ctx context.Context,
	target claim.ClaimTarget,
	holder string,
	claimantTaskID string,
	ttlSeconds int,
) (*claim.Claim, error) {
	if err := c.wait(ctx, "acquire", target); err != nil {
		return nil, err
	}
	return c.inner.Acquire(ctx, target, holder, claimantTaskID, ttlSeconds)
}

func (c *blockingClaimClient) Renew(
	ctx context.Context,
	target claim.ClaimTarget,
	holder string,
	leaseToken string,
	claimantTaskID string,
	spawnedAt string,
	ttlSeconds int,
) (*claim.Claim, error) {
	if err := c.wait(ctx, "renew", target); err != nil {
		return nil, err
	}
	return c.inner.Renew(ctx, target, holder, leaseToken, claimantTaskID, spawnedAt, ttlSeconds)
}

func (c *blockingClaimClient) Release(
	ctx context.Context,
	target claim.ClaimTarget,
	leaseToken string,
) error {
	if err := c.wait(ctx, "release", target); err != nil {
		return err
	}
	return c.inner.Release(ctx, target, leaseToken)
}

func (c *blockingClaimClient) Read(
	ctx context.Context,
	target claim.ClaimTarget,
) (*claim.Claim, error) {
	if err := c.wait(ctx, "read", target); err != nil {
		return nil, err
	}
	return c.inner.Read(ctx, target)
}

func (c *blockingClaimClient) List(
	ctx context.Context,
	holder string,
) ([]claim.Claim, error) {
	return c.inner.List(ctx, holder)
}

// newBlockingManager builds a lease manager over the fake git-rest whose client
// can hold selected calls open.
func newBlockingManager(
	cluster string,
	client *blockingClaimClient,
	job claim.JobControl,
	clock libtime.CurrentDateTimeGetter,
) claim.LeaseManager {
	mgr, err := claim.NewLeaseManager(cluster, client, job, clock, libtime.NewWaiterDuration())
	Expect(err).NotTo(HaveOccurred())
	return mgr
}

var _ = Describe("LeaseManager per-key concurrency", func() {
	var (
		fake  *fakeGitRest
		clock libtime.CurrentDateTime
		job   *fakeJobControl
	)

	BeforeEach(func() {
		fake = newFakeGitRest()
		clock = newTestClock(leaseTestT0)
		job = newFakeJobControl(clock)
	})

	AfterEach(func() {
		fake.Close()
	})

	newManager := func() (claim.LeaseManager, *blockingClaimClient) {
		client := newBlockingClaimClient(
			claimtest.NewClient(claim.NewClaimRefClient(fake.URL(), "", ""), clock.Now),
		)
		return newBlockingManager("self", client, job, clock), client
	}

	It("does not let a slow renew on one key block a claim on another key",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			_, err := mgr.Claim(ctx, "claims/task/slow-a", "t-slow-a")
			Expect(err).NotTo(HaveOccurred())
			advance(clock, claim.RenewInterval+claim.TickInterval)

			entered, release := client.hold("renew", "claims/task/slow-a")
			tickDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				tickDone <- mgr.Tick(context.Background())
			}()
			Eventually(entered).Should(Receive())

			// While A's renew is blocked in the claim HTTP call, B must claim
			// and mark its spawn without waiting behind A.
			fastCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			heldB, err := mgr.Claim(fastCtx, "claims/task/fast-b", "t-fast-b")
			Expect(err).NotTo(HaveOccurred())
			Expect(heldB).NotTo(BeNil())
			Expect(mgr.MarkSpawned(fastCtx, "claims/task/fast-b")).To(Succeed())

			release()
			Expect(<-tickDone).To(Succeed())
		})

	It("serialises two concurrent claims for the same key so exactly one wins",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			entered, release := client.hold("acquire", "claims/task/dup-concurrent")

			results := make(chan error, 2)
			go func() {
				defer GinkgoRecover()
				_, err := mgr.Claim(ctx, "claims/task/dup-concurrent", "t-dup-1")
				results <- err
			}()
			Eventually(entered).Should(Receive())
			go func() {
				defer GinkgoRecover()
				_, err := mgr.Claim(ctx, "claims/task/dup-concurrent", "t-dup-2")
				results <- err
			}()

			release()
			errs := []error{<-results, <-results}
			conflicts, wins := 0, 0
			for _, err := range errs {
				if err == nil {
					wins++
					continue
				}
				Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeTrue())
				conflicts++
			}
			Expect(wins).To(Equal(1))
			Expect(conflicts).To(Equal(1))
			Expect(mgr.HeldClaims()).To(HaveLen(1))
			// Exactly one acquire was written: one claim, so at the handler one Job.
			puts := requestsMatching(
				fake.Requests(), http.MethodPut, "claims/task/dup-concurrent",
			)
			Expect(puts).To(HaveLen(1))
		})

	It("serialises a release that races a new claim on the same key",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			_, err := mgr.Claim(ctx, "claims/task/race-rel", "t-race-1")
			Expect(err).NotTo(HaveOccurred())

			entered, release := client.hold("release", "claims/task/race-rel")
			releaseDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				releaseDone <- mgr.Release(context.Background(), "claims/task/race-rel")
			}()
			Eventually(entered).Should(Receive())

			claimDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				_, err := mgr.Claim(
					context.Background(), "claims/task/race-rel", "t-race-2",
				)
				claimDone <- err
			}()
			// The new claim waits for the in-flight release of the same key.
			Consistently(claimDone, 200*time.Millisecond).ShouldNot(Receive())

			release()
			Expect(<-releaseDone).To(Succeed())
			Expect(<-claimDone).NotTo(HaveOccurred())
			held := mgr.HeldClaims()
			Expect(held).To(HaveLen(1))
			Expect(held[0].TaskID).To(Equal("t-race-2"))
		})

	It("holds a claim being renewed against a concurrent claim for the same key",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			_, err := mgr.Claim(ctx, "claims/task/race-ren", "t-ren-1")
			Expect(err).NotTo(HaveOccurred())
			advance(clock, claim.RenewInterval+claim.TickInterval)

			entered, release := client.hold("renew", "claims/task/race-ren")
			tickDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				tickDone <- mgr.Tick(context.Background())
			}()
			Eventually(entered).Should(Receive())

			claimDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				_, err := mgr.Claim(
					context.Background(), "claims/task/race-ren", "t-ren-2",
				)
				claimDone <- err
			}()
			Consistently(claimDone, 200*time.Millisecond).ShouldNot(Receive())

			release()
			Expect(<-tickDone).To(Succeed())
			Expect(stderrors.Is(<-claimDone, claim.ErrLeaseConflict)).To(BeTrue())
			Expect(mgr.HeldClaims()).To(HaveLen(1))
		})

	It("keeps the claim when the spawn is cancelled between claim and marker",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, _ := newManager()
			_, err := mgr.Claim(ctx, "claims/task/cancel-spawn", "t-cancel")
			Expect(err).NotTo(HaveOccurred())

			cancelledCtx, cancel := context.WithCancel(ctx)
			cancel()
			Expect(mgr.MarkSpawned(cancelledCtx, "claims/task/cancel-spawn")).To(
				HaveOccurred(),
			)
			// The claim is still held, so a second claim for the same task conflicts.
			_, err = mgr.Claim(ctx, "claims/task/cancel-spawn", "t-second")
			Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeTrue())

			// A restarted manager recovers the orphan claim and, with no Job
			// running, releases it so exactly one executor can claim the task.
			restarted := newTestManager(
				"self", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock,
			)
			Expect(restarted.Recover(ctx)).To(Succeed())
			Expect(restarted.HeldClaims()).To(BeEmpty())

			peer := newTestManager(
				"peer", claim.NewClaimRefClient(fake.URL(), "", ""), job, clock,
			)
			_, err = peer.Claim(ctx, "claims/task/cancel-spawn", "t-peer")
			Expect(err).NotTo(HaveOccurred())
		})

	It("skips a key busy with a release and still renews another key",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			_, err := mgr.Claim(ctx, "claims/task/busy-a", "t-busy-a")
			Expect(err).NotTo(HaveOccurred())
			_, err = mgr.Claim(ctx, "claims/task/other-b", "t-other-b")
			Expect(err).NotTo(HaveOccurred())
			advance(clock, claim.RenewInterval+claim.TickInterval)

			entered, release := client.hold("release", "claims/task/busy-a")
			releaseDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				releaseDone <- mgr.Release(context.Background(), "claims/task/busy-a")
			}()
			Eventually(entered).Should(Receive())

			tickDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				tickDone <- mgr.Tick(context.Background())
			}()
			Eventually(tickDone, 2*time.Second).Should(Receive(BeNil()))
			// B was renewed while A's release is still in flight.
			Expect(requestsMatching(fake.Requests(), http.MethodPut, "claims/task/other-b")).
				NotTo(BeEmpty())

			release()
			Expect(<-releaseDone).To(Succeed())
		})
})

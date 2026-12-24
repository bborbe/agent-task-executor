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
	// deadlines records the last context deadline seen per method|key, so a
	// test can tell whether a request context was already expired.
	deadlines map[string]time.Time
}

type callGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingClaimClient(inner claim.ClaimClient) *blockingClaimClient {
	return &blockingClaimClient{
		inner:     inner,
		gates:     map[string]*callGate{},
		deadlines: map[string]time.Time{},
	}
}

// deadline returns the last context deadline seen for method on key.
func (c *blockingClaimClient) deadline(method string, key string) (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.deadlines[method+"|"+key]
	return at, ok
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
	if deadline, has := ctx.Deadline(); has {
		c.deadlines[method+"|"+key] = deadline
	}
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

// heldKeys returns the primary keys of the manager's held claims.
func heldKeys(mgr claim.LeaseManager) []string {
	held := mgr.HeldClaims()
	keys := make([]string, 0, len(held))
	for _, h := range held {
		keys = append(keys, h.Key)
	}
	return keys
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
			// While the first claim is inside its Acquire, an unrelated key
			// still claims: the lock is per key, not one global mutex.
			otherCtx, cancelOther := context.WithTimeout(ctx, 2*time.Second)
			defer cancelOther()
			_, err := mgr.Claim(otherCtx, "claims/task/dup-unrelated", "t-dup-other")
			Expect(err).NotTo(HaveOccurred())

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
			Expect(
				heldKeys(mgr),
			).To(ConsistOf("claims/task/dup-concurrent", "claims/task/dup-unrelated"))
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
			// An unrelated key still claims while the release is in flight.
			otherCtx, cancelOther := context.WithTimeout(ctx, 2*time.Second)
			defer cancelOther()
			_, err = mgr.Claim(otherCtx, "claims/task/race-rel-other", "t-race-other")
			Expect(err).NotTo(HaveOccurred())

			release()
			Expect(<-releaseDone).To(Succeed())
			Expect(<-claimDone).NotTo(HaveOccurred())
			held := mgr.HeldClaims()
			Expect(
				heldKeys(mgr),
			).To(ConsistOf("claims/task/race-rel", "claims/task/race-rel-other"))
			for _, h := range held {
				if h.Key == "claims/task/race-rel" {
					Expect(h.TaskID).To(Equal("t-race-2"))
				}
			}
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
			// An unrelated key still claims while the renew is in flight.
			otherCtx, cancelOther := context.WithTimeout(ctx, 2*time.Second)
			defer cancelOther()
			_, err = mgr.Claim(otherCtx, "claims/task/race-ren-other", "t-ren-other")
			Expect(err).NotTo(HaveOccurred())

			release()
			Expect(<-tickDone).To(Succeed())
			Expect(stderrors.Is(<-claimDone, claim.ErrLeaseConflict)).To(BeTrue())
			Expect(
				heldKeys(mgr),
			).To(ConsistOf("claims/task/race-ren", "claims/task/race-ren-other"))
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

	It("bounds the job-running check a release holds the key lock across",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			job := &deadlineJobControl{}
			client := newBlockingClaimClient(
				claimtest.NewClient(claim.NewClaimRefClient(fake.URL(), "", ""), clock.Now),
			)
			mgr := newBlockingManager("self", client, job, clock)
			_, err := mgr.Claim(ctx, "claims/task/release-deadline", "t-rel-deadline")
			Expect(err).NotTo(HaveOccurred())
			Expect(
				mgr.Release(context.Background(), "claims/task/release-deadline"),
			).To(Succeed())
			job.mu.Lock()
			had := job.hadDeadline
			job.mu.Unlock()
			Expect(had).To(BeTrue(), "IsJobRunning must run under a bounded context")
		})

	It("skips a fence due while the key is busy and does not block the tick",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			_, err := mgr.Claim(ctx, "claims/task/fence-busy", "t-fence-busy")
			Expect(err).NotTo(HaveOccurred())
			// Move the clock past the fence point: leaseUntil - FenceMargin - FenceLead.
			advance(
				clock,
				claim.LeaseDuration-claim.FenceMargin-claim.FenceLead+claim.TickInterval,
			)
			entered, release := client.hold("release", "claims/task/fence-busy")
			releaseDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				releaseDone <- mgr.Release(context.Background(), "claims/task/fence-busy")
			}()
			Eventually(entered).Should(Receive())

			tickDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				tickDone <- mgr.Tick(context.Background())
			}()
			Eventually(tickDone, 2*time.Second).Should(Receive(BeNil()))
			// The busy key was skipped, not fenced underneath the in-flight release.
			Expect(mgr.HeldClaims()).To(HaveLen(1))

			release()
			Expect(<-releaseDone).To(Succeed())
		})

	It("serialises pair claims and resolves operations through the secondary key",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, _ := newManager()
			primary := "claims/repo/acme/widgets"
			secondary := "claims/pr/acme/widgets/7"
			held, err := mgr.ClaimPair(ctx, primary, secondary, "t-pair")
			Expect(err).NotTo(HaveOccurred())
			Expect(held.Key).To(Equal(primary))

			// A claim on the secondary key conflicts while the pair is held.
			_, err = mgr.Claim(ctx, secondary, "t-other")
			Expect(stderrors.Is(err, claim.ErrLeaseConflict)).To(BeTrue())

			// MarkSpawned and Release addressed by the secondary key act on the pair.
			Expect(mgr.MarkSpawned(ctx, secondary)).To(Succeed())
			Expect(mgr.HeldClaims()).To(HaveLen(2))
			Expect(mgr.Release(ctx, secondary)).To(Succeed())
			Expect(mgr.HeldClaims()).To(BeEmpty())

			// Both refs are gone: a fresh claim on the secondary key succeeds.
			_, err = mgr.Claim(ctx, secondary, "t-next")
			Expect(err).NotTo(HaveOccurred())
		})

	It("renews another claim while a fence-due claim is busy",
		SpecTimeout(15*time.Second), func(ctx SpecContext) {
			mgr, client := newManager()
			_, err := mgr.Claim(ctx, "claims/task/fence-past-a", "t-fence-past-a")
			Expect(err).NotTo(HaveOccurred())
			// Renew A once so its lease runs from the renew tick.
			advance(clock, claim.RenewInterval)
			Expect(mgr.Tick(ctx)).To(Succeed())
			// Claim B later so its fence point is still in the future when A's has passed.
			advance(clock, claim.RenewInterval)
			_, err = mgr.Claim(ctx, "claims/task/fence-past-b", "t-fence-past-b")
			Expect(err).NotTo(HaveOccurred())
			// Advance to the first tick past A's fence threshold; B was claimed
			// later, so its fence point is still in the future and its renewal is
			// due while A is fence-due.
			aRenewOffset := int(claim.RenewInterval / libtime.Second)
			bClaimOffset := aRenewOffset + int(claim.RenewInterval/libtime.Second)
			aFenceTick := fenceTickOffset(aRenewOffset)
			advance(
				clock,
				libtime.Duration(aFenceTick-bClaimOffset)*libtime.Second,
			)

			entered, release := client.hold("release", "claims/task/fence-past-a")
			releaseDone := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				releaseDone <- mgr.Release(context.Background(), "claims/task/fence-past-a")
			}()
			Eventually(entered).Should(Receive())

			Expect(mgr.Tick(ctx)).To(Succeed())

			var leaseUntil libtime.DateTime
			for _, h := range mgr.HeldClaims() {
				if h.Key == "claims/task/fence-past-b" {
					leaseUntil = h.LeaseUntil
				}
			}
			Expect(leaseUntil).NotTo(BeZero())
			Expect(leaseUntil.Time().Equal(
				clock.Now().Time().Add(claim.LeaseDuration.Duration()),
			)).To(
				BeTrue(),
				"claim B must be renewed while fence-due claim A is busy; leaseUntil=%s",
				leaseUntil.Time(),
			)
			// B's renew context must not be capped at A's already-past fence point.
			deadline, ok := client.deadline("renew", "claims/task/fence-past-b")
			Expect(ok).To(BeTrue())
			Expect(deadline.After(clock.Now().Time())).To(
				BeTrue(),
				"renew deadline %s must be after now %s; A's past fence must not cap it",
				deadline,
				clock.Now().Time(),
			)

			release()
			Expect(<-releaseDone).To(Succeed())
		})
})

// deadlineJobControl records whether the job-running check carried a deadline.
type deadlineJobControl struct {
	mu          sync.Mutex
	hadDeadline bool
}

func (d *deadlineJobControl) IsJobRunning(ctx context.Context, _ string) (bool, error) {
	_, ok := ctx.Deadline()
	d.mu.Lock()
	d.hadDeadline = ok
	d.mu.Unlock()
	return false, nil
}

func (d *deadlineJobControl) DeleteJob(context.Context, string) error { return nil }

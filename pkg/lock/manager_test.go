// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock_test

import (
	"context"
	stderrors "errors"
	"net/http"
	"time"

	libtime "github.com/bborbe/time"
	libtimemocks "github.com/bborbe/time/mocks"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/mocks"
	"github.com/bborbe/agent-task-executor/pkg/lock"
)

const releaseOKBody = `{"task_id":"t","path":"tasks/t.md","head_sha":"abc"}`

func takeTestLock(
	mgr lock.Manager,
	taskID, lockID, job string,
	validUntil time.Time,
) *lock.HeldLock {
	held, err := mgr.Take(context.Background(), taskID, lock.Lock{
		Cluster:    "nuke",
		Job:        job,
		ID:         lockID,
		ValidUntil: validUntil,
		Keys:       []string{"task/" + taskID},
	})
	Expect(err).NotTo(HaveOccurred())
	return held
}

var _ = Describe("Manager", func() {
	var (
		ctx    context.Context
		server *fakeLockHTTPServer
		clock  libtime.CurrentDateTime
		mgr    lock.Manager
	)

	BeforeEach(func() {
		ctx = context.Background()
		server = newFakeLockHTTPServer()
		clock = newLockClock(lockTestT0)
		mgr = lock.NewManager(
			lock.NewClient(server.URL, "", ""),
			clock,
			libtime.NewWaiterDuration(),
		)
	})

	AfterEach(func() {
		server.Close()
	})

	Context("Take", func() {
		It("stores the held lock with take-time status and phase, logs and counts", func() {
			server.setTake(http.StatusOK, `{"task_id":"t-1","lock_id":"lock-1",`+
				`"status":"in_progress","phase":"execution"}`)
			validUntil := lockTestT0.Add(2 * time.Hour)
			before := snapshotLockResults()

			var held *lock.HeldLock
			out := captureLockGlog(func() {
				var err error
				held, err = mgr.Take(ctx, "t-1", lock.Lock{
					Cluster:    "nuke",
					Job:        "job-1",
					ID:         "lock-1",
					ValidUntil: validUntil,
					Keys:       []string{"task/t-1"},
				})
				Expect(err).NotTo(HaveOccurred())
			})

			Expect(held).NotTo(BeNil())
			Expect(held.TaskID).To(Equal("t-1"))
			Expect(held.LockID).To(Equal("lock-1"))
			Expect(held.ValidUntil).To(Equal(validUntil))
			Expect(held.JobName).To(Equal("job-1"))
			Expect(held.TakeStatus).To(Equal("in_progress"))
			Expect(held.TakePhase).To(Equal("execution"))

			stored, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(stored).To(Equal(*held))
			Expect(out).To(ContainSubstring(
				"event=lock_taken task=t-1 lock_id=lock-1 job=job-1",
			))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"taken": 1,
			})
		})

		It("stores nothing and counts nothing when the take fails", func() {
			server.setTake(http.StatusConflict, `{"error":{"code":"LOCK_HELD","message":"x"},`+
				`"lock_id":"lock-other"}`)
			before := snapshotLockResults()

			_, err := mgr.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: lockTestT0})

			Expect(err).To(HaveOccurred())
			Expect(stderrors.Is(err, lock.ErrLockHeld)).To(BeTrue())
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
		})
	})

	Context("Check", func() {
		It("delegates Check to the client", func() {
			server.setCheck(http.StatusOK, `{"task_id":"t-1","lock_id":"lock-1",`+
				`"status":"done","phase":"review"}`)

			state, err := mgr.Check(ctx, "t-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(state.LockID).To(Equal("lock-1"))
			Expect(state.Status).To(Equal("done"))
			Expect(state.Phase).To(Equal("review"))
		})
	})

	Context("Release", func() {
		It("releases a held lock, logs and counts", func() {
			takeTestLock(mgr, "t-1", "lock-1", "job-1", lockTestT0.Add(2*time.Hour))
			server.resetCalls()
			before := snapshotLockResults()

			out := captureLockGlog(func() {
				Expect(mgr.Release(ctx, "t-1")).To(Succeed())
			})

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			Expect(out).To(ContainSubstring(
				"event=lock_released task=t-1 lock_id=lock-1 job=job-1",
			))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("is a no-op for an unknown task id", func() {
			before := snapshotLockResults()

			Expect(mgr.Release(ctx, "missing")).To(Succeed())

			Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
		})

		It("drops and counts a release that answers 409 mismatch", func() {
			takeTestLock(mgr, "t-1", "lock-1", "job-1", lockTestT0.Add(2*time.Hour))
			server.setRelease(http.StatusConflict, `{"error":{"code":"LOCK_ID_MISMATCH",`+
				`"message":"x"},"lock_id":"lock-1"}`)
			before := snapshotLockResults()

			out := captureLockGlog(func() {
				Expect(mgr.Release(ctx, "t-1")).To(Succeed())
			})

			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			Expect(out).To(ContainSubstring(
				"event=lock_release_mismatch task=t-1 lock_id=lock-1 job=job-1",
			))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_mismatch": 1,
			})
		})

		It("keeps a 503 release pending and retries it on the next Tick", func() {
			takeTestLock(mgr, "t-1", "lock-1", "job-1", lockTestT0.Add(2*time.Hour))
			server.setRelease(http.StatusServiceUnavailable, `{}`)
			before := snapshotLockResults()

			out := captureLockGlog(func() {
				Expect(mgr.Release(ctx, "t-1")).To(Succeed())
			})

			Expect(out).To(ContainSubstring(
				"event=lock_release_pending task=t-1 lock_id=lock-1 job=job-1",
			))
			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-1"))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_pending": 1,
			})

			server.setRelease(http.StatusOK, releaseOKBody)
			before = snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1", "lock-1"}))
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})
	})

	Context("ReleaseByID", func() {
		It("releases by id with an empty held map", func() {
			before := snapshotLockResults()

			out := captureLockGlog(func() {
				Expect(mgr.ReleaseByID(ctx, "t-1", "lock-x")).To(Succeed())
			})

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-x"}))
			Expect(out).To(ContainSubstring(
				"event=lock_released task=t-1 lock_id=lock-x job=",
			))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("sends nothing for an empty lock id", func() {
			before := snapshotLockResults()

			Expect(mgr.ReleaseByID(ctx, "t-1", "")).To(Succeed())

			Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
		})

		It("creates a pending entry on 503 with an empty held map and retries it", func() {
			server.setRelease(http.StatusServiceUnavailable, `{}`)
			before := snapshotLockResults()

			Expect(mgr.ReleaseByID(ctx, "t-1", "lock-x")).To(Succeed())

			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-x"))
			Expect(held.ValidUntil.IsZero()).To(BeTrue())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_pending": 1,
			})

			server.setRelease(http.StatusOK, releaseOKBody)
			before = snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-x", "lock-x"}))
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})
	})

	Context("Tick", func() {
		It("does not release a lock stored by Take", func() {
			takeTestLock(mgr, "t-1", "lock-1", "job-1", lockTestT0.Add(2*time.Hour))
			server.resetCalls()
			before := snapshotLockResults()

			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
			Expect(server.callsMatching(http.MethodGet)).To(BeEmpty())
			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-1"))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
		})
	})

	Context("ReleaseFromJob", func() {
		It("releases immediately on failure with an empty held map", func() {
			before := snapshotLockResults()

			var err error
			out := captureLockGlog(func() {
				err = mgr.ReleaseFromJob(
					ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
					"", "", false, time.Time{},
				)
			})

			Expect(err).NotTo(HaveOccurred())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-ann"}))
			Expect(out).To(ContainSubstring(
				"event=lock_released task=t-1 lock_id=lock-ann job=",
			))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("holds a succeeded lock from the annotations with an empty held map", func() {
			validUntil := lockTestT0.Add(2 * time.Hour)
			completedAt := lockTestT0

			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-ann", validUntil,
				"running", "execution", true, completedAt,
			)).To(Succeed())

			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.TaskID).To(Equal("t-1"))
			Expect(held.LockID).To(Equal("lock-ann"))
			Expect(held.ValidUntil).To(Equal(validUntil))
			Expect(held.TakeStatus).To(Equal("running"))
			Expect(held.TakePhase).To(Equal("execution"))
			Expect(held.Succeeded).To(BeTrue())
			Expect(held.CompletedAt).To(Equal(completedAt))
			Expect(held.JobName).To(BeEmpty())
			Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
		})

		It("releases immediately when succeeded has a zero completion time", func() {
			before := snapshotLockResults()

			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
				"running", "execution", true, time.Time{},
			)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-ann"}))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("sends no DELETE for an empty lock id", func() {
			before := snapshotLockResults()

			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "", lockTestT0.Add(2*time.Hour),
				"running", "execution", false, time.Time{},
			)).To(Succeed())
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "", lockTestT0.Add(2*time.Hour),
				"running", "execution", true, lockTestT0,
			)).To(Succeed())

			Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
		})

		It(
			"sends no second DELETE for an already-released id and does not re-enter the hold",
			func() {
				validUntil := lockTestT0.Add(2 * time.Hour)
				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-1", validUntil, "", "", false, time.Time{},
				)).To(Succeed())

				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-1", validUntil, "", "", false, time.Time{},
				)).To(Succeed())
				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-1", validUntil, "in_progress", "execution", true, lockTestT0,
				)).To(Succeed())

				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
				_, ok := mgr.Held("t-1")
				Expect(ok).To(BeFalse())
			},
		)

		It("forgets a released id once its ValidUntil passes", func() {
			validUntil := lockTestT0.Add(20 * time.Second)
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", validUntil, "", "", false, time.Time{},
			)).To(Succeed())

			clock.SetNow(libtime.DateTime(lockTestT0.Add(10 * time.Second)))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", validUntil, "", "", false, time.Time{},
			)).To(Succeed())
			Expect(server.releaseLockIDs()).To(HaveLen(1))

			clock.SetNow(libtime.DateTime(validUntil))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", validUntil, "", "", false, time.Time{},
			)).To(Succeed())
			Expect(server.releaseLockIDs()).To(HaveLen(2))
		})

		It("Lock: keeps a 503 failed-Job release pending and retries it on Tick", func() {
			server.setRelease(http.StatusServiceUnavailable, `{}`)
			before := snapshotLockResults()

			var err error
			out := captureLockGlog(func() {
				err = mgr.ReleaseFromJob(
					ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
					"", "", false, time.Time{},
				)
			})

			Expect(err).NotTo(HaveOccurred(),
				"a pending outcome returns nil so the job-end worker does not retry it")
			Expect(out).To(ContainSubstring(
				"event=lock_release_pending task=t-1 lock_id=lock-ann job=",
			))
			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-ann"))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_pending": 1,
			})

			server.setRelease(http.StatusOK, releaseOKBody)
			before = snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-ann", "lock-ann"}))
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It(
			"Lock: keeps a 409 LOCK_CONFLICT failed-Job release pending and retries it on Tick",
			func() {
				server.setRelease(http.StatusConflict,
					`{"error":{"code":"LOCK_CONFLICT","message":"x"}}`)
				before := snapshotLockResults()

				var err error
				out := captureLockGlog(func() {
					err = mgr.ReleaseFromJob(
						ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
						"", "", false, time.Time{},
					)
				})

				Expect(err).NotTo(HaveOccurred())
				Expect(out).To(ContainSubstring("event=lock_release_pending"))
				held, ok := mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-ann"))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"release_pending": 1,
				})

				server.setRelease(http.StatusOK, releaseOKBody)
				before = snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())

				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-ann", "lock-ann"}))
				_, ok = mgr.Held("t-1")
				Expect(ok).To(BeFalse())
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"released": 1,
				})
			},
		)

		It("Lock: drops and logs a 409 LOCK_ID_MISMATCH release from the annotations", func() {
			server.setRelease(http.StatusConflict, `{"error":{"code":"LOCK_ID_MISMATCH",`+
				`"message":"x"},"lock_id":"lock-ann"}`)
			before := snapshotLockResults()

			var err error
			out := captureLockGlog(func() {
				err = mgr.ReleaseFromJob(
					ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
					"", "", false, time.Time{},
				)
			})

			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring(
				"event=lock_release_mismatch task=t-1 lock_id=lock-ann job=",
			))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_mismatch": 1,
			})
		})

		It("Lock: drops and logs a 400 release from the annotations", func() {
			server.setRelease(http.StatusBadRequest, `{}`)
			before := snapshotLockResults()

			var err error
			out := captureLockGlog(func() {
				err = mgr.ReleaseFromJob(
					ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
					"", "", false, time.Time{},
				)
			})

			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring(
				"event=lock_release_mismatch task=t-1 lock_id=lock-ann job=",
			))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_mismatch": 1,
			})
		})

		It("Lock: drops and logs a 404 release from the annotations", func() {
			server.setRelease(http.StatusNotFound, `{}`)
			before := snapshotLockResults()

			var err error
			out := captureLockGlog(func() {
				err = mgr.ReleaseFromJob(
					ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
					"", "", false, time.Time{},
				)
			})

			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring(
				"event=lock_release_mismatch task=t-1 lock_id=lock-ann job=",
			))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"release_mismatch": 1,
			})
		})

		It("Lock: keeps a timeout/transport-error release pending and returns nil", func() {
			fake := &mocks.FakeLockClient{}
			fake.ReleaseReturns(lock.ErrLockUnavailable)
			mgr = lock.NewManager(fake, clock, libtime.NewWaiterDuration())

			var err error
			out := captureLockGlog(func() {
				err = mgr.ReleaseFromJob(
					ctx, "t-1", "lock-ann", lockTestT0.Add(2*time.Hour),
					"", "", false, time.Time{},
				)
			})

			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring("event=lock_release_pending"))
			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-ann"))

			fake.ReleaseReturns(nil)
			Expect(mgr.Tick(ctx)).To(Succeed())
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			Expect(fake.ReleaseCallCount()).To(Equal(2))
		})
	})

	Context("Success hold", func() {
		It("does not release while status and phase still match the take", func() {
			server.setCheck(http.StatusOK, stateJSON("lock-1", "in_progress", "execution"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", lockTestT0.Add(2*time.Hour),
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())
			before := snapshotLockResults()

			tickLockUntil(mgr, clock, lockTestT0.Add(30*time.Second))

			Expect(server.releaseLockIDs()).To(BeEmpty())
			held, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-1"))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
		})

		It(
			"holds through the #342 intermediate phase write and releases after the final verdict",
			func() {
				// 2026-12-29, bborbe/agent-task-executor#342: the Job took the lock at
				// in_progress/execution, the task was written to phase ai_review
				// (status still in_progress), and the final verdict (status completed,
				// phase done) landed 9 s later. Releasing on the intermediate phase
				// write let sun start the task again before the verdict landed.
				server.queueCheck(http.StatusOK, stateJSON("lock-1", "in_progress", "ai_review"))
				server.queueCheck(http.StatusOK, stateJSON("lock-1", "completed", "done"))
				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-1", lockTestT0.Add(2*time.Hour),
					"in_progress", "execution", true, lockTestT0,
				)).To(Succeed())

				clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(BeEmpty())
				held, ok := mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-1"))

				before := snapshotLockResults()
				clock.SetNow(libtime.DateTime(lockTestT0.Add(2 * lock.PollInterval.Duration())))
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
				_, ok = mgr.Held("t-1")
				Expect(ok).To(BeFalse())
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"released": 1,
				})
			},
		)

		It("releases on the poll where the status became completed", func() {
			server.setCheck(http.StatusOK, stateJSON("lock-1", "completed", "execution"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", lockTestT0.Add(2*time.Hour),
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())
			before := snapshotLockResults()

			clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("releases on the poll where the phase became terminal", func() {
			server.setCheck(http.StatusOK, stateJSON("lock-1", "in_progress", "human_review"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", lockTestT0.Add(2*time.Hour),
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())
			before := snapshotLockResults()

			clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("keeps polling after two failed checks and releases on the third", func() {
			server.queueCheck(http.StatusServiceUnavailable, `{}`)
			server.queueCheck(http.StatusServiceUnavailable, `{}`)
			server.queueCheck(http.StatusOK, stateJSON("lock-1", "completed", "done"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", lockTestT0.Add(2*time.Hour),
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())

			clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
			Expect(mgr.Tick(ctx)).To(Succeed())
			clock.SetNow(libtime.DateTime(lockTestT0.Add(2 * lock.PollInterval.Duration())))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(server.releaseLockIDs()).To(BeEmpty())
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())

			before := snapshotLockResults()
			clock.SetNow(libtime.DateTime(lockTestT0.Add(3 * lock.PollInterval.Duration())))
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
			Expect(server.callCount(http.MethodGet)).To(Equal(3))
		})

		It("releases at completedAt + SuccessGrace when that is before ValidUntil", func() {
			validUntil := lockTestT0.Add(2000 * time.Second)
			server.setCheck(http.StatusOK, stateJSON("lock-1", "in_progress", "execution"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", validUntil,
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())

			tickLockUntil(mgr, clock, lockTestT0.Add(lock.SuccessGrace-time.Second))
			Expect(server.releaseLockIDs()).To(BeEmpty())
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())

			before := snapshotLockResults()
			clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.SuccessGrace)))
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It("drops expired at ValidUntil with no DELETE when ValidUntil precedes the grace", func() {
			validUntil := lockTestT0.Add(500 * time.Second)
			server.setCheck(http.StatusOK, stateJSON("lock-1", "in_progress", "execution"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", validUntil,
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())

			tickLockUntil(mgr, clock, lockTestT0.Add(490*time.Second))
			Expect(server.releaseLockIDs()).To(BeEmpty())
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())

			before := snapshotLockResults()
			clock.SetNow(libtime.DateTime(validUntil))
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(BeEmpty())
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"expired": 1,
			})
		})

		It("uses only completedAt + SuccessGrace when ValidUntil is zero", func() {
			server.setCheck(http.StatusOK, stateJSON("lock-1", "in_progress", "execution"))
			Expect(mgr.ReleaseFromJob(
				ctx, "t-1", "lock-1", time.Time{},
				"in_progress", "execution", true, lockTestT0,
			)).To(Succeed())

			tickLockUntil(mgr, clock, lockTestT0.Add(lock.SuccessGrace-time.Second))
			Expect(server.releaseLockIDs()).To(BeEmpty())
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeTrue())

			before := snapshotLockResults()
			clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.SuccessGrace)))
			Expect(mgr.Tick(ctx)).To(Succeed())

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
			_, ok = mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released": 1,
			})
		})

		It(
			"keeps a succeeded hold pending when its release answers 503 and retries on Tick",
			func() {
				server.setCheck(http.StatusOK, stateJSON("lock-1", "completed", "done"))
				server.queueRelease(http.StatusServiceUnavailable, `{}`)
				server.queueRelease(http.StatusOK, releaseOKBody)
				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-1", lockTestT0.Add(2*time.Hour),
					"in_progress", "execution", true, lockTestT0,
				)).To(Succeed())

				clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
				before := snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())

				held, ok := mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.Succeeded).To(BeTrue())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1"}))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"release_pending": 1,
				})

				clock.SetNow(libtime.DateTime(lockTestT0.Add(2 * lock.PollInterval.Duration())))
				before = snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())

				_, ok = mgr.Held("t-1")
				Expect(ok).To(BeFalse())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-1", "lock-1"}))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"released": 1,
				})
			},
		)
	})

	Context("Unresolved cleanup", func() {
		It("releases the own lock that appeared after the last re-check", func() {
			mgr.AddUnresolved("t-1", "lock-u", lockTestT0, lockTestT0.Add(2*time.Hour))
			server.queueCheck(http.StatusServiceUnavailable, `{}`)
			server.queueCheck(http.StatusOK, stateJSON("lock-u", "", ""))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
			before := snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(server.callCount(http.MethodGet)).To(Equal(1))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})

			clock.SetNow(libtime.DateTime(lockTestT0.Add(2 * lock.PollInterval.Duration())))
			before = snapshotLockResults()
			out := captureLockGlog(func() {
				Expect(mgr.Tick(ctx)).To(Succeed())
			})

			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-u"}))
			Expect(out).To(ContainSubstring(
				"event=lock_unresolved_released task=t-1 lock_id=lock-u",
			))
			Expect(out).To(ContainSubstring(
				"event=lock_released task=t-1 lock_id=lock-u job=",
			))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"released":            1,
				"unresolved_released": 1,
			})

			clock.SetNow(libtime.DateTime(lockTestT0.Add(3 * lock.PollInterval.Duration())))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(server.callCount(http.MethodGet)).To(Equal(2))
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-u"}))
		})

		It("drops when another lock id is in the task file", func() {
			mgr.AddUnresolved("t-1", "lock-u", lockTestT0, lockTestT0.Add(2*time.Hour))
			server.setCheck(http.StatusOK, stateJSON("other-lock", "", ""))
			before := snapshotLockResults()

			out := captureLockGlog(func() {
				Expect(mgr.Tick(ctx)).To(Succeed())
			})

			Expect(out).To(ContainSubstring(
				"event=lock_unresolved_dropped task=t-1 lock_id=lock-u",
			))
			Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"unresolved_dropped": 1,
			})

			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(server.callCount(http.MethodGet)).To(Equal(1))
		})

		It("does not trust a clean check before 300 s and drops at 300 s", func() {
			mgr.AddUnresolved("t-1", "lock-u", lockTestT0, lockTestT0.Add(2*time.Hour))
			server.setCheck(http.StatusOK, stateJSON("", "", ""))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(290 * time.Second)))
			before := snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())

			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
			Expect(server.callCount(http.MethodGet)).To(Equal(1))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(300 * time.Second)))
			before = snapshotLockResults()
			out := captureLockGlog(func() {
				Expect(mgr.Tick(ctx)).To(Succeed())
			})

			Expect(out).To(ContainSubstring(
				"event=lock_unresolved_dropped task=t-1 lock_id=lock-u",
			))
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"unresolved_dropped": 1,
			})
		})

		It("keeps polling a failed check until ValidUntil", func() {
			validUntil := lockTestT0.Add(60 * time.Second)
			mgr.AddUnresolved("t-1", "lock-u", lockTestT0, validUntil)
			server.setCheck(http.StatusServiceUnavailable, `{}`)

			clock.SetNow(libtime.DateTime(lockTestT0.Add(10 * time.Second)))
			before := snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())
			clock.SetNow(libtime.DateTime(lockTestT0.Add(20 * time.Second)))
			Expect(mgr.Tick(ctx)).To(Succeed())

			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{})
			Expect(server.callCount(http.MethodGet)).To(Equal(2))

			clock.SetNow(libtime.DateTime(validUntil))
			before = snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())

			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"unresolved_dropped": 1,
			})
			Expect(server.callCount(http.MethodGet)).To(Equal(2))
		})
	})

	Context("Run", func() {
		It("ticks on the injected waiter and returns nil on cancellation", func() {
			waiter := &libtimemocks.WaiterDuration{}
			mgr = lock.NewManager(
				lock.NewClient(server.URL, "", ""), clock, waiter,
			)
			server.setCheck(http.StatusOK, stateJSON("lock-u", "", ""))
			mgr.AddUnresolved("t-1", "lock-u", lockTestT0, lockTestT0.Add(2*time.Hour))

			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waiter.WaitStub = func(waitCtx context.Context, _ libtime.Duration) error {
				cancel()
				return waitCtx.Err()
			}

			done := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				done <- mgr.Run(runCtx)
			}()

			var runErr error
			Eventually(func() bool {
				select {
				case runErr = <-done:
					return true
				default:
					return false
				}
			}, time.Second).Should(BeTrue())
			Expect(runErr).NotTo(HaveOccurred())
			Expect(waiter.WaitCallCount()).To(BeNumerically(">=", 1))
			_, duration := waiter.WaitArgsForCall(0)
			Expect(duration).To(Equal(lock.PollInterval))
			Expect(server.callCount(http.MethodGet)).To(BeNumerically(">=", 1))
		})

		It("returns the waiter error while the context is still live", func() {
			waiter := &libtimemocks.WaiterDuration{}
			waiter.WaitStub = func(context.Context, libtime.Duration) error {
				return stderrors.New("wait failed")
			}
			mgr = lock.NewManager(
				lock.NewClient(server.URL, "", ""), clock, waiter,
			)

			Expect(mgr.Run(context.Background())).NotTo(Succeed())
		})
	})

	It("does not hold the state mutex across a release call", func() {
		fake := &mocks.FakeLockClient{}
		fake.TakeReturns(&lock.State{Status: "in_progress", Phase: "execution"}, nil)
		releaseStarted := make(chan struct{})
		releaseFinish := make(chan struct{})
		fake.ReleaseStub = func(context.Context, string, string) error {
			close(releaseStarted)
			<-releaseFinish
			return nil
		}
		mgr = lock.NewManager(fake, clock, libtime.NewWaiterDuration())
		_, err := mgr.Take(ctx, "t-1", lock.Lock{
			Job: "job-1", ID: "lock-1", ValidUntil: lockTestT0.Add(time.Hour),
		})
		Expect(err).NotTo(HaveOccurred())

		done := make(chan error, 1)
		go func() {
			defer GinkgoRecover()
			done <- mgr.Release(ctx, "t-1")
		}()
		<-releaseStarted

		_, err = mgr.Take(ctx, "t-2", lock.Lock{
			Job: "job-2", ID: "lock-2", ValidUntil: lockTestT0.Add(time.Hour),
		})
		Expect(err).NotTo(HaveOccurred())
		_, ok := mgr.Held("t-1")
		Expect(ok).To(BeTrue())

		close(releaseFinish)
		Expect(<-done).To(Succeed())
		_, ok = mgr.Held("t-1")
		Expect(ok).To(BeFalse())
	})

	Context("Lock order: per-lock pending, success hold and unresolved cleanup", func() {
		It(
			"Lock order: failed L1 release while L2 held -> pending L1, L2 untouched, retry releases L1",
			func() {
				takeTestLock(mgr, "t-1", "lock-L2", "job-2", lockTestT0.Add(2*time.Hour))
				validUntil := lockTestT0.Add(time.Hour)
				server.setRelease(http.StatusServiceUnavailable, `{}`)

				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-L1", validUntil,
					"in_progress", "execution", false, time.Time{},
				)).To(Succeed())

				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))
				held, ok := mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-L2"))

				server.setRelease(http.StatusOK, releaseOKBody)
				clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
				before := snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())

				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
				held, ok = mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-L2"))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"released": 1,
				})
			},
		)

		It(
			"Lock order: unresolved L1 release 503 while L2 held -> L1 kept, L2 untouched, next tick releases L1",
			func() {
				takeTestLock(mgr, "t-1", "lock-L2", "job-2", lockTestT0.Add(2*time.Hour))
				mgr.AddUnresolved("t-1", "lock-L1", lockTestT0, lockTestT0.Add(2*time.Hour))
				server.setCheck(http.StatusOK, stateJSON("lock-L1", "in_progress", "execution"))
				server.setRelease(http.StatusServiceUnavailable, `{}`)

				clock.SetNow(libtime.DateTime(lockTestT0.Add(10 * time.Second)))
				before := snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"release_pending": 1,
				})
				held, ok := mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-L2"))

				server.setRelease(http.StatusOK, releaseOKBody)
				clock.SetNow(libtime.DateTime(lockTestT0.Add(20 * time.Second)))
				before = snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"released":            1,
					"unresolved_released": 1,
				})
				held, ok = mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-L2"))

				clock.SetNow(libtime.DateTime(lockTestT0.Add(30 * time.Second)))
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
				Expect(server.callCount(http.MethodGet)).To(Equal(2))
			},
		)

		It(
			"Lock order: succeeded L1 hold while L2 held -> L2 kept, L1 released when its result lands",
			func() {
				takeTestLock(mgr, "t-1", "lock-L2", "job-2", lockTestT0.Add(2*time.Hour))
				validUntil := lockTestT0.Add(2 * time.Hour)
				Expect(mgr.ReleaseFromJob(
					ctx, "t-1", "lock-L1", validUntil,
					"in_progress", "execution", true, lockTestT0,
				)).To(Succeed())
				held, ok := mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-L2"))

				server.setCheck(http.StatusOK, stateJSON("lock-L1", "completed", "done"))
				clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
				before := snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))
				held, ok = mgr.Held("t-1")
				Expect(ok).To(BeTrue())
				Expect(held.LockID).To(Equal("lock-L2"))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"released": 1,
				})
			},
		)

		It("Lock order: two concurrent releases of one lock id send one DELETE", func() {
			fake := &mocks.FakeLockClient{}
			fake.TakeReturns(&lock.State{Status: "in_progress", Phase: "execution"}, nil)
			started := make(chan struct{})
			finish := make(chan struct{})
			fake.ReleaseStub = func(context.Context, string, string) error {
				select {
				case <-started:
				default:
					close(started)
				}
				<-finish
				return nil
			}
			mgr = lock.NewManager(fake, clock, libtime.NewWaiterDuration())

			done := make(chan error, 1)
			go func() {
				defer GinkgoRecover()
				done <- mgr.ReleaseByID(ctx, "t-1", "lock-L1")
			}()
			<-started
			Expect(mgr.ReleaseByID(ctx, "t-1", "lock-L1")).To(Succeed())
			Expect(fake.ReleaseCallCount()).To(Equal(1))
			close(finish)
			Expect(<-done).To(Succeed())
			Expect(fake.ReleaseCallCount()).To(Equal(1))
		})

		It("Lock order: a zero-end released id is pruned after the bounded retention", func() {
			Expect(mgr.ReleaseByID(ctx, "t-1", "lock-L1")).To(Succeed())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(59 * time.Minute)))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(mgr.ReleaseByID(ctx, "t-1", "lock-L1")).To(Succeed())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(61 * time.Minute)))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(mgr.ReleaseByID(ctx, "t-1", "lock-L1")).To(Succeed())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
		})

		It(
			"Lock order: a pending release answered 404 (other vault) is dropped without a repeat",
			func() {
				server.setRelease(http.StatusServiceUnavailable, `{}`)
				Expect(mgr.ReleaseByID(ctx, "t-1", "lock-L1")).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))

				server.setRelease(http.StatusNotFound, `{}`)
				clock.SetNow(libtime.DateTime(lockTestT0.Add(lock.PollInterval.Duration())))
				before := snapshotLockResults()
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
				expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
					"release_mismatch": 1,
				})
				_, ok := mgr.Held("t-1")
				Expect(ok).To(BeFalse())

				clock.SetNow(libtime.DateTime(lockTestT0.Add(2 * lock.PollInterval.Duration())))
				Expect(mgr.Tick(ctx)).To(Succeed())
				Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
			},
		)

		It("Lock order: a pending release with unknown end is dropped after the retention", func() {
			server.setRelease(http.StatusServiceUnavailable, `{}`)
			Expect(mgr.ReleaseByID(ctx, "t-1", "lock-L1")).To(Succeed())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1"}))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(59 * time.Minute)))
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))

			clock.SetNow(libtime.DateTime(lockTestT0.Add(61 * time.Minute)))
			before := snapshotLockResults()
			Expect(mgr.Tick(ctx)).To(Succeed())
			Expect(server.releaseLockIDs()).To(Equal([]string{"lock-L1", "lock-L1"}))
			_, ok := mgr.Held("t-1")
			Expect(ok).To(BeFalse())
			expectLockResultsDelta(before, snapshotLockResults(), map[string]float64{
				"expired": 1,
			})
		})
	})
})

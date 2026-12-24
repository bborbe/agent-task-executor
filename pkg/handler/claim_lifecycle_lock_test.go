// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

type lifecycleLockCall struct {
	method string
	path   string
	query  string
}

type lifecycleLockResponse struct {
	status int
	body   string
}

// lifecycleLockServer is the vault-api lock endpoint for the lifecycle specs.
// It answers take/check and a queued release response per DELETE.
type lifecycleLockServer struct {
	mu             sync.Mutex
	calls          []lifecycleLockCall
	releaseQueue   []lifecycleLockResponse
	releaseDefault lifecycleLockResponse
	takeStatus     string
	takePhase      string
	*httptest.Server
}

func newLifecycleLockServer() *lifecycleLockServer {
	server := &lifecycleLockServer{
		releaseDefault: lifecycleLockResponse{
			status: http.StatusOK,
			body:   `{"task_id":"t","path":"tasks/t.md","head_sha":"abc"}`,
		},
		takeStatus: "in_progress",
		takePhase:  "execution",
	}
	server.Server = httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			server.mu.Lock()
			server.calls = append(server.calls, lifecycleLockCall{
				method: r.Method,
				path:   r.URL.EscapedPath(),
				query:  r.URL.RawQuery,
			})
			takeStatus, takePhase := server.takeStatus, server.takePhase
			w.Header().Set("Content-Type", "application/json")
			switch r.Method {
			case http.MethodPost:
				var request struct {
					LockID string `json:"lock_id"`
				}
				_ = json.Unmarshal(raw, &request)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"task_id":  "t",
					"lock_id":  request.LockID,
					"status":   takeStatus,
					"phase":    takePhase,
					"head_sha": "abc",
				})
			case http.MethodGet:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"task_id": "t",
					"status":  takeStatus,
					"phase":   takePhase,
				})
			case http.MethodDelete:
				response := server.popReleaseLocked()
				server.mu.Unlock()
				w.WriteHeader(response.status)
				_, _ = w.Write([]byte(response.body))
				return
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			server.mu.Unlock()
		},
	))
	return server
}

func (s *lifecycleLockServer) popReleaseLocked() lifecycleLockResponse {
	if len(s.releaseQueue) == 0 {
		return s.releaseDefault
	}
	response := s.releaseQueue[0]
	s.releaseQueue = s.releaseQueue[1:]
	return response
}

func (s *lifecycleLockServer) queueRelease(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseQueue = append(s.releaseQueue, lifecycleLockResponse{status: status, body: body})
}

func (s *lifecycleLockServer) callsMatching(method string) []lifecycleLockCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]lifecycleLockCall, 0, len(s.calls))
	for _, call := range s.calls {
		if call.method == method {
			out = append(out, call)
		}
	}
	return out
}

func (s *lifecycleLockServer) deleteLockIDs() []string {
	calls := s.callsMatching(http.MethodDelete)
	ids := make([]string, 0, len(calls))
	for _, call := range calls {
		ids = append(ids, queryValue(call.query, "lock_id"))
	}
	return ids
}

func queryValue(rawQuery, key string) string {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return ""
	}
	return values.Get(key)
}

var _ = Describe("ClaimLifecycle Lock release", func() {
	var (
		ctx    context.Context
		server *lifecycleLockServer
		clock  *lockClock
	)

	BeforeEach(func() {
		ctx = context.Background()
		server = newLifecycleLockServer()
		clock = &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
	})

	AfterEach(func() {
		server.Close()
	})

	newRealManager := func() lock.Manager {
		return lock.NewManager(
			lock.NewClient(server.URL, "", ""),
			clock,
			libtime.NewWaiterDuration(),
		)
	}

	It(
		"Lock: delegates to ReleaseFromJob and sends the DELETE with the annotation lock_id",
		func() {
			manager := newRealManager()
			harness := newClaimHarness(
				pkg.ClaimModeOn,
				handler.WithLockManager(manager),
				handler.WithLockConfig(server.URL, "", true),
			)
			validUntil := clock.Now().Time().Add(2 * time.Hour)

			err := harness.eventHandler.ReleaseTaskLock(
				ctx,
				lib.TaskIdentifier("lock-task"),
				"lock-ann",
				validUntil,
				"in_progress",
				"execution",
				false,
				time.Time{},
			)

			Expect(err).NotTo(HaveOccurred())
			Expect(server.deleteLockIDs()).To(Equal([]string{"lock-ann"}))
			calls := server.callsMatching(http.MethodDelete)
			Expect(calls).To(HaveLen(1))
			Expect(calls[0].path).To(Equal("/api/v1/tasks/lock-task/lock"))
			_, held := manager.Held("lock-task")
			Expect(held).To(BeFalse())
		},
	)

	It("Lock: 409 LOCK_ID_MISMATCH drops the lock and logs lock_release_mismatch", func() {
		server.queueRelease(http.StatusConflict,
			`{"error":{"code":"LOCK_ID_MISMATCH","message":"x"},"lock_id":"lock-ann"}`)
		manager := newRealManager()
		harness := newClaimHarness(
			pkg.ClaimModeOn,
			handler.WithLockManager(manager),
			handler.WithLockConfig(server.URL, "", true),
		)

		var err error
		out := captureLockLog(func() {
			err = harness.eventHandler.ReleaseTaskLock(
				ctx,
				lib.TaskIdentifier("lock-task"),
				"lock-ann",
				clock.Now().Time().Add(2*time.Hour),
				"in_progress",
				"execution",
				false,
				time.Time{},
			)
		})

		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring("event=lock_release_mismatch"))
		_, held := manager.Held("lock-task")
		Expect(held).To(BeFalse())
	})

	It("Lock: 503 keeps the release pending and the manager tick retries it", func() {
		server.queueRelease(http.StatusServiceUnavailable, `{}`)
		server.queueRelease(http.StatusOK, `{"task_id":"t","path":"tasks/t.md","head_sha":"abc"}`)
		manager := newRealManager()
		harness := newClaimHarness(
			pkg.ClaimModeOn,
			handler.WithLockManager(manager),
			handler.WithLockConfig(server.URL, "", true),
		)

		err := harness.eventHandler.ReleaseTaskLock(
			ctx,
			lib.TaskIdentifier("lock-task"),
			"lock-ann",
			clock.Now().Time().Add(2*time.Hour),
			"in_progress",
			"execution",
			false,
			time.Time{},
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(server.deleteLockIDs()).To(Equal([]string{"lock-ann"}))
		held, ok := manager.Held("lock-task")
		Expect(ok).To(BeTrue())
		Expect(held.LockID).To(Equal("lock-ann"))

		Expect(manager.Tick(ctx)).To(Succeed())

		Expect(server.deleteLockIDs()).To(Equal([]string{"lock-ann", "lock-ann"}))
		_, ok = manager.Held("lock-task")
		Expect(ok).To(BeFalse())
	})

	It("Lock: is a no-op when the lock is disabled", func() {
		manager := newRealManager()
		harness := newClaimHarness(
			pkg.ClaimModeOn,
			handler.WithLockManager(manager),
			handler.WithLockConfig(server.URL, "", false),
		)

		err := harness.eventHandler.ReleaseTaskLock(
			ctx,
			lib.TaskIdentifier("lock-task"),
			"lock-ann",
			clock.Now().Time().Add(2*time.Hour),
			"in_progress",
			"execution",
			false,
			time.Time{},
		)

		Expect(err).NotTo(HaveOccurred())
		Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
		_, held := manager.Held("lock-task")
		Expect(held).To(BeFalse())
	})

	It("Lock: is a no-op when the lock manager is nil", func() {
		harness := newClaimHarness(
			pkg.ClaimModeOn,
			handler.WithLockConfig(server.URL, "", true),
		)

		err := harness.eventHandler.ReleaseTaskLock(
			ctx,
			lib.TaskIdentifier("lock-task"),
			"lock-ann",
			clock.Now().Time().Add(2*time.Hour),
			"in_progress",
			"execution",
			false,
			time.Time{},
		)

		Expect(err).NotTo(HaveOccurred())
		Expect(server.callsMatching(http.MethodDelete)).To(BeEmpty())
	})

	It("Lock: writes no claim ref and no success record in lock mode", func() {
		manager := newRealManager()
		successStore := &mocks.FakeSuccessStore{}
		harness := newClaimHarness(
			pkg.ClaimModeOn,
			handler.WithLockManager(manager),
			handler.WithLockConfig(server.URL, "", true),
			handler.WithSuccessStore(successStore),
		)
		taskID := lib.TaskIdentifier("lock-task")
		completedAt := clock.Now().Time()

		harness.eventHandler.ReleaseTaskClaim(ctx, taskID)
		Expect(harness.eventHandler.ReleaseTaskClaimAfterSuccess(
			ctx, taskID, "execution", completedAt,
		)).To(Succeed())
		Expect(harness.eventHandler.ReleaseTaskLock(
			ctx,
			taskID,
			"lock-ann",
			completedAt.Add(2*time.Hour),
			"in_progress",
			"execution",
			false,
			time.Time{},
		)).To(Succeed())

		Expect(harness.client.PutCallCount()).To(Equal(0))
		Expect(harness.client.DeleteCallCount()).To(Equal(0))
		Expect(harness.factoryCalls).To(Equal(0))
		Expect(successStore.RecordCallCount()).To(Equal(0))
		Expect(successStore.RecordFailureCallCount()).To(Equal(0))
		// Only the lock endpoint saw a call.
		Expect(server.callsMatching(http.MethodDelete)).To(HaveLen(1))
		for _, call := range server.callsMatching(http.MethodPost) {
			Expect(call.path).To(HaveSuffix("/lock"))
		}
		for _, call := range server.callsMatching(http.MethodDelete) {
			Expect(call.path).To(Equal("/api/v1/tasks/lock-task/lock"))
		}
	})

	It("Lock: a spawn in flight for the task skips the release", func() {
		manager := newRealManager()
		lh := newLockHarness(
			clock,
			handler.WithLockManager(manager),
			handler.WithLockConfig(server.URL, "", true),
		)
		var mu sync.Mutex
		var releaseErr error
		releasedDuringSpawn := false
		lh.spawner.spawnHook = func(
			hookCtx context.Context,
			task lib.Task,
			_ pkg.AgentConfiguration,
			_ string,
			lockInfo *spawner.LockInfo,
		) (string, error) {
			mu.Lock()
			releasedDuringSpawn = true
			mu.Unlock()
			releaseErr = lh.h.ReleaseTaskLock(
				hookCtx,
				task.TaskIdentifier,
				lockInfo.ID,
				lockInfo.ValidUntil,
				lockInfo.TakeStatus,
				lockInfo.TakePhase,
				false,
				time.Time{},
			)
			return lockInfo.JobName, nil
		}
		lh.start()
		defer lh.stop()

		task := lockTask("lock-spawn-pending")
		Expect(lh.consume(task)).To(Succeed())
		Eventually(lh.spawner.spawnCount).Should(Equal(1))
		Eventually(func() bool {
			mu.Lock()
			defer mu.Unlock()
			return releasedDuringSpawn
		}).Should(BeTrue())
		Expect(releaseErr).NotTo(HaveOccurred())
		Expect(server.deleteLockIDs()).To(BeEmpty(),
			"a spawn in flight must not have its lock released")
		held, ok := manager.Held("lock-spawn-pending")
		Expect(ok).To(BeTrue())
		Expect(held.LockID).NotTo(BeEmpty())

		// Once the spawn has finished, a release for the same lock goes through.
		lh.stop()
		Expect(lh.h.ReleaseTaskLock(
			ctx,
			task.TaskIdentifier,
			held.LockID,
			held.ValidUntil,
			held.TakeStatus,
			held.TakePhase,
			false,
			time.Time{},
		)).To(Succeed())
		Expect(server.deleteLockIDs()).To(Equal([]string{held.LockID}))
	})
})

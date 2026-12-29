// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock_test

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/lock"
)

type lockClientTestServer struct {
	mu          sync.Mutex
	status      int
	body        string
	delay       time.Duration
	method      string
	escapedPath string
	rawQuery    string
	header      http.Header
	reqBody     []byte
	*httptest.Server
}

func newLockClientTestServer() *lockClientTestServer {
	server := &lockClientTestServer{status: http.StatusOK}
	server.Server = httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			server.mu.Lock()
			server.method = r.Method
			server.escapedPath = r.URL.EscapedPath()
			server.rawQuery = r.URL.RawQuery
			server.header = r.Header.Clone()
			server.reqBody = body
			status := server.status
			responseBody := server.body
			delay := server.delay
			server.mu.Unlock()
			if delay > 0 {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(delay):
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(responseBody))
		},
	))
	return server
}

func (s *lockClientTestServer) set(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = status
	s.body = body
}

func (s *lockClientTestServer) setDelay(delay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay = delay
}

func (s *lockClientTestServer) request() (string, string, string, http.Header, []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.method, s.escapedPath, s.rawQuery, s.header, s.reqBody
}

var _ = Describe("Client", func() {
	const gatewaySecret = "super-secret-value"

	var (
		ctx    context.Context
		server *lockClientTestServer
		client lock.Client
		valid  time.Time
	)

	BeforeEach(func() {
		ctx = context.Background()
		server = newLockClientTestServer()
		client = lock.NewClient(server.URL, gatewaySecret, "agent-task-executor")
		valid = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	})

	AfterEach(func() {
		server.Close()
	})

	Context("Take", func() {
		It("posts the lock body and decodes the state", func() {
			server.set(http.StatusOK, `{"task_id":"t-1","path":"tasks/t-1.md",`+
				`"lock_id":"lock-1","lock_valid_until":"2026-12-24T10:00:00Z",`+
				`"status":"in_progress","phase":"execution","head_sha":"abc123"}`)
			state, err := client.Take(ctx, "t-1", lock.Lock{
				Cluster:    "nuke",
				Job:        "job-1",
				ID:         "lock-1",
				ValidUntil: valid.In(time.FixedZone("plus2", 2*60*60)),
				Keys:       []string{"task/t-1", "pr/bborbe/nuke/7"},
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(state).NotTo(BeNil())
			Expect(state.TaskID).To(Equal("t-1"))
			Expect(state.Path).To(Equal("tasks/t-1.md"))
			Expect(state.LockID).To(Equal("lock-1"))
			Expect(state.LockValidUntil).To(Equal("2026-12-24T10:00:00Z"))
			Expect(state.Status).To(Equal("in_progress"))
			Expect(state.Phase).To(Equal("execution"))
			Expect(state.HeadSHA).To(Equal("abc123"))

			method, path, _, header, raw := server.request()
			Expect(method).To(Equal(http.MethodPost))
			Expect(path).To(Equal("/api/v1/tasks/t-1/lock"))
			Expect(header.Get("X-Gateway-Secret")).To(Equal(gatewaySecret))
			Expect(header.Get("X-Gateway-Initator")).To(Equal("agent-task-executor"))
			Expect(header.Get("Content-Type")).To(Equal("application/json"))

			var body map[string]any
			Expect(json.Unmarshal(raw, &body)).To(Succeed())
			Expect(body["lock_cluster"]).To(Equal("nuke"))
			Expect(body["lock_job"]).To(Equal("job-1"))
			Expect(body["lock_id"]).To(Equal("lock-1"))
			Expect(body["lock_valid_until"]).To(Equal("2026-12-24T10:00:00Z"))
			Expect(body["lock_keys"]).To(Equal([]any{"task/t-1", "pr/bborbe/nuke/7"}))
		})

		It("escapes the task id in the path", func() {
			server.set(http.StatusOK, `{"task_id":"task/one","lock_id":"lock-1"}`)
			_, err := client.Take(ctx, "task/one", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(err).NotTo(HaveOccurred())
			_, path, _, _, _ := server.request()
			Expect(path).To(Equal("/api/v1/tasks/task%2Fone/lock"))
		})

		It("decodes a 409 LOCK_HELD into HeldError", func() {
			server.set(http.StatusConflict, `{"error":{"code":"LOCK_HELD","message":"held"},`+
				`"lock_id":"lock-9","lock_valid_until":"2026-12-24T11:00:00Z",`+
				`"lock_keys":["task/t-1","pr/bborbe/nuke/7"]}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(err).To(HaveOccurred())
			Expect(stderrors.Is(err, lock.ErrLockHeld)).To(BeTrue())
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeFalse())
			var held *lock.HeldError
			Expect(stderrors.As(err, &held)).To(BeTrue())
			Expect(held.LockID).To(Equal("lock-9"))
			Expect(held.LockValidUntil).To(Equal("2026-12-24T11:00:00Z"))
			Expect(held.LockKeys).To(Equal([]string{"task/t-1", "pr/bborbe/nuke/7"}))
		})

		It("maps a 409 LOCK_CONFLICT to ErrLockConflict", func() {
			server.set(http.StatusConflict, `{"error":{"code":"LOCK_CONFLICT","message":"x"}}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeTrue())
		})

		It("maps an unknown 409 code to ErrLockConflict", func() {
			server.set(http.StatusConflict, `{"error":{"code":"SOMETHING_NEW","message":"x"}}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeTrue())
		})

		It("maps an unparsable 409 body to ErrLockConflict", func() {
			server.set(http.StatusConflict, `not-json`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeTrue())
		})

		It("maps 422 to ErrLockBadRequest", func() {
			server.set(http.StatusUnprocessableEntity, `{"error":{"code":"MISSING_FRONTMATTER"}}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
		})

		It("maps 400 to ErrLockBadRequest", func() {
			server.set(http.StatusBadRequest, `{}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
		})

		It("maps 404 to ErrLockNotFound", func() {
			server.set(http.StatusNotFound, `{}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockNotFound)).To(BeTrue())
		})

		It("maps 503 to ErrLockUnavailable", func() {
			server.set(http.StatusServiceUnavailable, `{}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("maps any other status to ErrLockUnavailable", func() {
			server.set(http.StatusInternalServerError, `{}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("maps a 200 with an unparseable body to ErrLockUnavailable", func() {
			server.set(http.StatusOK, `not-json`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("maps a short context deadline to ErrLockUnavailable", func() {
			server.set(http.StatusOK, `{"task_id":"t-1"}`)
			server.setDelay(200 * time.Millisecond)
			shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			defer cancel()
			_, err := client.Take(shortCtx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("maps a transport error to ErrLockUnavailable", func() {
			server.Close()
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("never echoes the gateway secret or response body in an error", func() {
			server.set(http.StatusServiceUnavailable, `{"secret":"response-secret"}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).NotTo(ContainSubstring(gatewaySecret))
			Expect(err.Error()).NotTo(ContainSubstring("response-secret"))
		})

		It("sends no gateway headers when the secret is empty", func() {
			client = lock.NewClient(server.URL, "", "")
			server.set(http.StatusOK, `{"task_id":"t-1","lock_id":"lock-1"}`)
			_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})
			Expect(err).NotTo(HaveOccurred())
			_, _, _, header, _ := server.request()
			Expect(header.Get("X-Gateway-Secret")).To(BeEmpty())
			Expect(header.Get("X-Gateway-Initator")).To(BeEmpty())
		})
	})

	Context("Check", func() {
		It("gets the task's lock state with all fields", func() {
			server.set(http.StatusOK, `{"task_id":"t-1","path":"tasks/t-1.md",`+
				`"lock_id":"lock-1","lock_valid_until":"2026-12-24T10:00:00Z",`+
				`"lock_job":"job-1","status":"in_progress","phase":"execution",`+
				`"head_sha":"abc123"}`)
			state, err := client.Check(ctx, "t-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(state).NotTo(BeNil())
			Expect(state.TaskID).To(Equal("t-1"))
			Expect(state.Path).To(Equal("tasks/t-1.md"))
			Expect(state.LockID).To(Equal("lock-1"))
			Expect(state.LockValidUntil).To(Equal("2026-12-24T10:00:00Z"))
			Expect(state.LockJob).To(Equal("job-1"))
			Expect(state.Status).To(Equal("in_progress"))
			Expect(state.Phase).To(Equal("execution"))
			Expect(state.HeadSHA).To(Equal("abc123"))

			method, path, _, header, _ := server.request()
			Expect(method).To(Equal(http.MethodGet))
			Expect(path).To(Equal("/api/v1/tasks/t-1/lock"))
			Expect(header.Get("X-Gateway-Secret")).To(Equal(gatewaySecret))
			Expect(header.Get("X-Gateway-Initator")).To(Equal("agent-task-executor"))
		})

		It("maps 404 to ErrLockNotFound", func() {
			server.set(http.StatusNotFound, `{}`)
			_, err := client.Check(ctx, "t-1")
			Expect(stderrors.Is(err, lock.ErrLockNotFound)).To(BeTrue())
		})

		It("maps 400 to ErrLockBadRequest", func() {
			server.set(http.StatusBadRequest, `{}`)
			_, err := client.Check(ctx, "t-1")
			Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
		})

		It("maps 503 to ErrLockUnavailable", func() {
			server.set(http.StatusServiceUnavailable, `{}`)
			_, err := client.Check(ctx, "t-1")
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("maps a 200 with an unparseable body to ErrLockUnavailable", func() {
			server.set(http.StatusOK, `not-json`)
			_, err := client.Check(ctx, "t-1")
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})
	})

	Context("Release", func() {
		It("deletes with the escaped lock id and maps 200 to nil", func() {
			server.set(http.StatusOK, `{"task_id":"t-1","path":"tasks/t-1.md","head_sha":"abc"}`)
			Expect(client.Release(ctx, "task/one", "lock id&x")).To(Succeed())
			method, path, query, header, _ := server.request()
			Expect(method).To(Equal(http.MethodDelete))
			Expect(path).To(Equal("/api/v1/tasks/task%2Fone/lock"))
			Expect(query).To(Equal("lock_id=lock+id%26x"))
			Expect(header.Get("X-Gateway-Secret")).To(Equal(gatewaySecret))
			Expect(header.Get("X-Gateway-Initator")).To(Equal("agent-task-executor"))
		})

		It("maps 409 LOCK_ID_MISMATCH to ErrLockIDMismatch", func() {
			server.set(http.StatusConflict, `{"error":{"code":"LOCK_ID_MISMATCH","message":"x"}}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockIDMismatch)).To(BeTrue())
		})

		It("maps 409 LOCK_CONFLICT to ErrLockConflict", func() {
			server.set(http.StatusConflict, `{"error":{"code":"LOCK_CONFLICT","message":"x"}}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeTrue())
		})

		It("maps an unknown 409 code to ErrLockConflict", func() {
			server.set(http.StatusConflict, `{"error":{"code":"NEW_CODE","message":"x"}}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeTrue())
		})

		It("maps an unparsable 409 body to ErrLockConflict", func() {
			server.set(http.StatusConflict, `not-json`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockConflict)).To(BeTrue())
		})

		It("maps 400 to ErrLockBadRequest", func() {
			server.set(http.StatusBadRequest, `{}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
		})

		It("maps 404 to ErrLockNotFound", func() {
			server.set(http.StatusNotFound, `{}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockNotFound)).To(BeTrue())
		})

		It("maps 503 to ErrLockUnavailable", func() {
			server.set(http.StatusServiceUnavailable, `{}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("maps a transport error to ErrLockUnavailable", func() {
			server.Close()
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
		})

		It("does not echo the gateway secret in an error", func() {
			server.set(http.StatusServiceUnavailable, `{}`)
			err := client.Release(ctx, "t-1", "lock-1")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).NotTo(ContainSubstring(gatewaySecret))
		})
	})

	Context("Lock response and id validation", func() {
		It(
			"Lock: a 200 take without lock_id is ErrLockUnavailable so the resolution check runs",
			func() {
				server.set(
					http.StatusOK,
					`{"task_id":"t","status":"in_progress","phase":"execution"}`,
				)

				_, err := client.Take(ctx, "t-1", lock.Lock{ID: "lock-1", ValidUntil: valid})

				Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
			},
		)

		It("Lock: a 200 check without a lock stays valid", func() {
			server.set(http.StatusOK, `{"task_id":"t","status":"in_progress","phase":"execution"}`)

			state, err := client.Check(ctx, "t-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(state.LockID).To(BeEmpty())
		})

		It("Lock: refuses a task id of . or .. without calling the server", func() {
			for _, taskID := range []string{".", ".."} {
				_, err := client.Take(ctx, taskID, lock.Lock{ID: "lock-1", ValidUntil: valid})
				Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
				_, err = client.Check(ctx, taskID)
				Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
				err = client.Release(ctx, taskID, "lock-1")
				Expect(stderrors.Is(err, lock.ErrLockBadRequest)).To(BeTrue())
			}
			method, path, _, _, _ := server.request()
			Expect(method).To(BeEmpty())
			Expect(path).To(BeEmpty())
		})
	})

	Context("Redirects", func() {
		It(
			"Lock: does not follow a redirect, so the gateway secret is never sent to another host",
			func() {
				var targetHits int
				var targetMu sync.Mutex
				target := httptest.NewServer(
					http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						targetMu.Lock()
						targetHits++
						targetMu.Unlock()
						w.WriteHeader(http.StatusOK)
					}),
				)
				defer target.Close()
				redirector := httptest.NewServer(
					http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
					}),
				)
				defer redirector.Close()
				redirectClient := lock.NewClient(
					redirector.URL,
					gatewaySecret,
					"agent-task-executor",
				)

				err := redirectClient.Release(ctx, "t-1", "lock-1")

				Expect(stderrors.Is(err, lock.ErrLockUnavailable)).To(BeTrue())
				targetMu.Lock()
				defer targetMu.Unlock()
				Expect(targetHits).To(Equal(0))
			},
		)
	})
})

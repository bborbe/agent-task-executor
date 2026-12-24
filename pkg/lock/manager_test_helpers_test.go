// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock_test

import (
	"context"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"time"

	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// lockResults is the closed result set of executor_lock_total.
var lockResults = []string{
	"taken", "refused", "failed", "stale_task", "phase_moved",
	"expired_before_start", "unresolved_released", "unresolved_dropped",
	"released", "release_mismatch", "release_pending", "expired",
}

// lockTestT0 is far enough in the future that a fake-clock deadline converted
// to a real context deadline is still in the future for the HTTP client.
var lockTestT0 = time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)

func snapshotLockResults() map[string]float64 {
	snapshot := make(map[string]float64, len(lockResults))
	for _, name := range lockResults {
		snapshot[name] = testutil.ToFloat64(metrics.LockTotal(name))
	}
	return snapshot
}

func expectLockResultsDelta(before, after map[string]float64, expected map[string]float64) {
	for _, name := range lockResults {
		Expect(after[name]-before[name]).To(
			Equal(expected[name]),
			"executor_lock_total{result=%q} delta",
			name,
		)
	}
}

func newLockClock(t0 time.Time) libtime.CurrentDateTime {
	clock := libtime.NewCurrentDateTime()
	clock.SetNow(libtime.DateTime(t0))
	return clock
}

func tickLockUntil(mgr lock.Manager, clock libtime.CurrentDateTime, target time.Time) {
	for clock.Now().Time().Before(target) {
		next := clock.Now().Time().Add(lock.PollInterval.Duration())
		if next.After(target) {
			next = target
		}
		clock.SetNow(libtime.DateTime(next))
		Expect(mgr.Tick(context.Background())).To(Succeed())
	}
}

// captureLockGlog runs fn with glog's stderr output redirected into a pipe and
// returns everything written. The suite runs serially, so the global os.Stderr
// swap cannot race another spec's logging.
func captureLockGlog(fn func()) string {
	originalLogToStderr := "false"
	if f := flag.Lookup("logtostderr"); f != nil && f.Value != nil {
		originalLogToStderr = f.Value.String()
	}
	Expect(flag.Set("logtostderr", "true")).To(Succeed())
	defer func() {
		_ = flag.Set("logtostderr", originalLogToStderr)
	}()

	original := os.Stderr
	reader, writer, err := os.Pipe()
	Expect(err).ToNot(HaveOccurred())
	os.Stderr = writer
	defer func() {
		os.Stderr = original
	}()

	fn()
	glog.Flush()

	os.Stderr = original
	Expect(writer.Close()).To(Succeed())
	out, err := io.ReadAll(reader)
	Expect(err).ToNot(HaveOccurred())
	Expect(reader.Close()).To(Succeed())
	return string(out)
}

type lockHTTPResponse struct {
	status int
	body   string
}

type lockHTTPCall struct {
	method string
	path   string
	query  string
	body   []byte
}

type fakeLockHTTPServer struct {
	mu             sync.Mutex
	takeQueue      []lockHTTPResponse
	checkQueue     []lockHTTPResponse
	releaseQueue   []lockHTTPResponse
	takeDefault    lockHTTPResponse
	checkDefault   lockHTTPResponse
	releaseDefault lockHTTPResponse
	calls          []lockHTTPCall
	*httptest.Server
}

func newFakeLockHTTPServer() *fakeLockHTTPServer {
	server := &fakeLockHTTPServer{
		takeDefault: lockHTTPResponse{
			status: http.StatusOK,
			body:   `{"task_id":"t","lock_id":"lock-1","status":"in_progress","phase":"execution"}`,
		},
		checkDefault: lockHTTPResponse{
			status: http.StatusOK,
			body:   `{"task_id":"t","status":"in_progress","phase":"execution"}`,
		},
		releaseDefault: lockHTTPResponse{
			status: http.StatusOK,
			body:   `{"task_id":"t","path":"tasks/t.md","head_sha":"abc"}`,
		},
	}
	server.Server = httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			server.mu.Lock()
			server.calls = append(server.calls, lockHTTPCall{
				method: r.Method,
				path:   r.URL.EscapedPath(),
				query:  r.URL.RawQuery,
				body:   body,
			})
			var response lockHTTPResponse
			switch r.Method {
			case http.MethodPost:
				response = popLockResponse(&server.takeQueue, server.takeDefault)
			case http.MethodGet:
				response = popLockResponse(&server.checkQueue, server.checkDefault)
			case http.MethodDelete:
				response = popLockResponse(&server.releaseQueue, server.releaseDefault)
			default:
				response = lockHTTPResponse{status: http.StatusMethodNotAllowed}
			}
			server.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(response.status)
			_, _ = w.Write([]byte(response.body))
		},
	))
	return server
}

func popLockResponse(queue *[]lockHTTPResponse, fallback lockHTTPResponse) lockHTTPResponse {
	if len(*queue) == 0 {
		return fallback
	}
	response := (*queue)[0]
	*queue = (*queue)[1:]
	return response
}

func (s *fakeLockHTTPServer) setTake(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.takeDefault = lockHTTPResponse{status: status, body: body}
}

func (s *fakeLockHTTPServer) setCheck(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checkDefault = lockHTTPResponse{status: status, body: body}
}

func (s *fakeLockHTTPServer) setRelease(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseDefault = lockHTTPResponse{status: status, body: body}
}

func (s *fakeLockHTTPServer) queueCheck(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checkQueue = append(s.checkQueue, lockHTTPResponse{status: status, body: body})
}

func (s *fakeLockHTTPServer) queueRelease(status int, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseQueue = append(s.releaseQueue, lockHTTPResponse{status: status, body: body})
}

func (s *fakeLockHTTPServer) resetCalls() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = nil
}

func (s *fakeLockHTTPServer) callsMatching(method string) []lockHTTPCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]lockHTTPCall, 0, len(s.calls))
	for _, call := range s.calls {
		if call.method == method {
			result = append(result, call)
		}
	}
	return result
}

func (s *fakeLockHTTPServer) callCount(method string) int {
	return len(s.callsMatching(method))
}

func (s *fakeLockHTTPServer) releaseLockIDs() []string {
	calls := s.callsMatching(http.MethodDelete)
	ids := make([]string, 0, len(calls))
	for _, call := range calls {
		values, err := url.ParseQuery(call.query)
		if err != nil {
			continue
		}
		ids = append(ids, values.Get("lock_id"))
	}
	return ids
}

func stateJSON(lockID, status, phase string) string {
	return `{"task_id":"t","lock_id":"` + lockID + `","status":"` + status +
		`","phase":"` + phase + `"}`
}

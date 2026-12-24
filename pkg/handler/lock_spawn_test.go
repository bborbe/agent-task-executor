// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler_test

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	lib "github.com/bborbe/agent"
	base "github.com/bborbe/cqrs/base"
	"github.com/bborbe/errors"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	"github.com/bborbe/vault-cli/pkg/domain"
	"github.com/golang/glog"
	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bborbe/agent-task-executor/mocks"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

// lockClock is a settable CurrentDateTimeGetter with an optional hook invoked
// on every Now call, so a spec can advance time or cancel a context between
// two handler clock reads.
type lockClock struct {
	mu    sync.Mutex
	now   time.Time
	onNow func()
}

func (c *lockClock) Now() libtime.DateTime {
	c.mu.Lock()
	now := c.now
	hook := c.onNow
	c.mu.Unlock()
	if hook != nil {
		hook()
	}
	return libtime.DateTime(now)
}

func (c *lockClock) SetNow(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func (c *lockClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *lockClock) SetOnNow(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onNow = fn
}

type lockTakeCall struct {
	ctx    context.Context
	taskID string
	lock   lock.Lock
}

type lockReleaseCall struct {
	ctx         context.Context
	taskID      string
	lockID      string
	ctxErr      error
	deadline    time.Time
	hasDeadline bool
}

type lockUnresolvedCall struct {
	taskID      string
	lockID      string
	takeStarted time.Time
	validUntil  time.Time
}

// recordingLockManager implements lock.Manager and records every call. Hooks
// let a spec drive a take result or advance a clock mid-call.
type recordingLockManager struct {
	mu               sync.Mutex
	takeCalls        []lockTakeCall
	checkCalls       []string
	releaseCalls     []string
	releaseByIDCalls []lockReleaseCall
	unresolvedCalls  []lockUnresolvedCall
	takeHook         func(ctx context.Context, taskID string, l lock.Lock) (*lock.HeldLock, error)
	checkHook        func(ctx context.Context, taskID string) (*lock.State, error)
	releaseByIDErr   error
}

func (m *recordingLockManager) Take(
	ctx context.Context,
	taskID string,
	l lock.Lock,
) (*lock.HeldLock, error) {
	m.mu.Lock()
	m.takeCalls = append(m.takeCalls, lockTakeCall{ctx: ctx, taskID: taskID, lock: l})
	hook := m.takeHook
	m.mu.Unlock()
	if hook != nil {
		return hook(ctx, taskID, l)
	}
	return &lock.HeldLock{
		TaskID:     taskID,
		LockID:     l.ID,
		ValidUntil: l.ValidUntil,
		JobName:    l.Job,
		TakeStatus: "in_progress",
		TakePhase:  "execution",
	}, nil
}

func (m *recordingLockManager) Check(
	ctx context.Context,
	taskID string,
) (*lock.State, error) {
	m.mu.Lock()
	m.checkCalls = append(m.checkCalls, taskID)
	hook := m.checkHook
	m.mu.Unlock()
	if hook != nil {
		return hook(ctx, taskID)
	}
	return &lock.State{}, nil
}

func (m *recordingLockManager) Release(ctx context.Context, taskID string) error {
	m.mu.Lock()
	m.releaseCalls = append(m.releaseCalls, taskID)
	m.mu.Unlock()
	return nil
}

func (m *recordingLockManager) ReleaseByID(
	ctx context.Context,
	taskID string,
	lockID string,
) error {
	deadline, hasDeadline := ctx.Deadline()
	m.mu.Lock()
	m.releaseByIDCalls = append(m.releaseByIDCalls, lockReleaseCall{
		ctx: ctx, taskID: taskID, lockID: lockID,
		ctxErr: ctx.Err(), deadline: deadline, hasDeadline: hasDeadline,
	})
	err := m.releaseByIDErr
	m.mu.Unlock()
	return err
}

func (m *recordingLockManager) ReleaseFromJob(
	context.Context, string, string, time.Time, string, string, bool, time.Time,
) error {
	return nil
}

func (m *recordingLockManager) AddUnresolved(
	taskID, lockID string,
	takeStarted, validUntil time.Time,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unresolvedCalls = append(m.unresolvedCalls, lockUnresolvedCall{
		taskID: taskID, lockID: lockID, takeStarted: takeStarted, validUntil: validUntil,
	})
}

func (m *recordingLockManager) Held(string) (lock.HeldLock, bool) {
	return lock.HeldLock{}, false
}

func (m *recordingLockManager) Tick(context.Context) error { return nil }

func (m *recordingLockManager) Run(context.Context) error { return nil }

func (m *recordingLockManager) takeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.takeCalls)
}

func (m *recordingLockManager) lastTakeLockID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.takeCalls) == 0 {
		return ""
	}
	return m.takeCalls[len(m.takeCalls)-1].lock.ID
}

func (m *recordingLockManager) checkCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.checkCalls)
}

func (m *recordingLockManager) releaseByIDCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.releaseByIDCalls)
}

func (m *recordingLockManager) releaseByIDCall(i int) lockReleaseCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.releaseByIDCalls[i]
}

func (m *recordingLockManager) unresolvedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.unresolvedCalls)
}

func (m *recordingLockManager) unresolvedCall(i int) lockUnresolvedCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.unresolvedCalls[i]
}

type lockSpawnCall struct {
	ctx       context.Context
	task      lib.Task
	config    pkg.AgentConfiguration
	sessionID string
	lock      *spawner.LockInfo
}

// lockRecordingSpawner implements spawner.JobSpawner and records the LockInfo
// each spawn carried.
type lockRecordingSpawner struct {
	mu         sync.Mutex
	spawnCalls []lockSpawnCall
	spawnHook  func(
		ctx context.Context,
		task lib.Task,
		config pkg.AgentConfiguration,
		sessionID string,
		lock *spawner.LockInfo,
	) (string, error)
	active         map[lib.TaskIdentifier]bool
	listActiveHook func(call int) (map[lib.TaskIdentifier]bool, error)
	listCalls      int
}

func (s *lockRecordingSpawner) SpawnJob(
	ctx context.Context,
	task lib.Task,
	config pkg.AgentConfiguration,
	sessionID string,
	lock *spawner.LockInfo,
) (string, error) {
	s.mu.Lock()
	s.spawnCalls = append(s.spawnCalls, lockSpawnCall{
		ctx: ctx, task: task, config: config, sessionID: sessionID, lock: lock,
	})
	hook := s.spawnHook
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx, task, config, sessionID, lock)
	}
	if lock != nil && lock.JobName != "" {
		return lock.JobName, nil
	}
	return "job-" + string(task.TaskIdentifier), nil
}

func (s *lockRecordingSpawner) IsJobActive(
	context.Context, libk8s.Namespace, lib.TaskIdentifier,
) (bool, error) {
	return false, nil
}

func (s *lockRecordingSpawner) CountActiveJobs(
	context.Context, libk8s.Namespace, string,
) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.active), nil
}

func (s *lockRecordingSpawner) ListActiveJobs(
	_ context.Context,
	_ libk8s.Namespace,
	_ string,
) (map[lib.TaskIdentifier]bool, error) {
	s.mu.Lock()
	s.listCalls++
	call := s.listCalls
	hook := s.listActiveHook
	active := make(map[lib.TaskIdentifier]bool, len(s.active))
	for k, v := range s.active {
		active[k] = v
	}
	s.mu.Unlock()
	if hook != nil {
		return hook(call)
	}
	return active, nil
}

func (s *lockRecordingSpawner) JobExists(
	context.Context, libk8s.Namespace, string,
) (bool, error) {
	return true, nil
}

func (s *lockRecordingSpawner) SetActive(active map[lib.TaskIdentifier]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = active
}

func (s *lockRecordingSpawner) spawnCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.spawnCalls)
}

func (s *lockRecordingSpawner) spawnCall(i int) lockSpawnCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spawnCalls[i]
}

type lockHarness struct {
	h            handler.ClaimLifecycleEventHandler
	spawner      *lockRecordingSpawner
	manager      *recordingLockManager
	resolver     *mocks.FakeConfigResolver
	publisher    *mocks.FakeResultPublisher
	view         *mocks.FakeTaskView
	store        *pkg.TaskStore
	clock        *lockClock
	cancelWorker context.CancelFunc
	workerDone   chan struct{}
}

func newLockHarness(clock *lockClock, opts ...handler.HandlerOption) *lockHarness {
	if clock == nil {
		clock = &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
	}
	spawner := &lockRecordingSpawner{}
	manager := &recordingLockManager{}
	resolver := &mocks.FakeConfigResolver{}
	resolver.ResolveReturns(pkg.AgentConfiguration{
		Assignee:                "claude",
		Image:                   "img",
		ZombieJobTimeoutSeconds: lockInt32Ptr(900),
	}, nil)
	publisher := &mocks.FakeResultPublisher{}
	view := &mocks.FakeTaskView{}
	view.ReadyReturns(true)
	view.SnapshotReturns(nil)
	view.GetReturns(lib.Task{}, false)
	store := pkg.NewTaskStore()
	allOpts := make([]handler.HandlerOption, 0, 4+len(opts))
	allOpts = append(allOpts,
		handler.WithStartWorkers(1),
		handler.WithLockManager(manager),
		handler.WithLockConfig("http://vault-api", "vault-api-gateway", true),
		handler.WithClaimJobControl(noopClaimJobControl{}),
	)
	allOpts = append(allOpts, opts...)
	h := handler.NewTaskEventHandler(
		spawner,
		"dev",
		base.Branch("prod"),
		"self",
		true,
		true,
		resolver,
		publisher,
		store,
		clock,
		view,
		testTaskVault,
		handler.DefaultReconcilePassTimeout,
		handler.DefaultReconcileInterval,
		pkg.ClaimModeOff,
		nil,
		allOpts...,
	)
	return &lockHarness{
		h:         h,
		spawner:   spawner,
		manager:   manager,
		resolver:  resolver,
		publisher: publisher,
		view:      view,
		store:     store,
		clock:     clock,
	}
}

func (lh *lockHarness) start() {
	workerCtx, cancel := context.WithCancel(context.Background())
	lh.cancelWorker = cancel
	lh.workerDone = make(chan struct{})
	go func() {
		defer close(lh.workerDone)
		_ = lh.h.RunStartWorker(workerCtx)
	}()
}

func (lh *lockHarness) stop() {
	if lh.cancelWorker == nil {
		return
	}
	lh.cancelWorker()
	<-lh.workerDone
	lh.cancelWorker = nil
}

func (lh *lockHarness) consume(task lib.Task) error {
	if task.Vault == "" {
		task.Vault = testTaskVault
	}
	value, err := json.Marshal(task)
	Expect(err).To(BeNil())
	return lh.h.ConsumeMessage(context.Background(), &sarama.ConsumerMessage{Value: value})
}

func lockInt32Ptr(v int32) *int32 { return &v }

func lockTask(id string) lib.Task {
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier(id),
		Vault:          testTaskVault,
		Frontmatter: lib.TaskFrontmatter{
			"status":    "in_progress",
			"phase":     string(domain.TaskPhaseExecution),
			"assignee":  "claude",
			"stage":     "prod",
			"task_type": "build-fix",
			"repo":      "acme/app",
		},
		Content: lib.TaskContent("do the work"),
	}
}

// captureLockLog runs fn with glog writing to a pipe and returns everything
// written. The suite runs serially.
func captureLockLog(fn func()) string {
	Expect(flag.Set("logtostderr", "true")).To(Succeed())
	Expect(flag.Set("v", "2")).To(Succeed())
	defer func() {
		_ = flag.Set("v", "0")
		_ = flag.Set("logtostderr", "false")
	}()
	original := os.Stderr
	reader, writer, err := os.Pipe()
	Expect(err).ToNot(HaveOccurred())
	os.Stderr = writer
	defer func() { os.Stderr = original }()
	fn()
	glog.Flush()
	Expect(writer.Close()).To(Succeed())
	out, err := io.ReadAll(reader)
	Expect(err).ToNot(HaveOccurred())
	Expect(reader.Close()).To(Succeed())
	return string(out)
}

func lockMetric(result string) float64 {
	return testutil.ToFloat64(metrics.LockTotal(result))
}

func expectBoundedFreshRelease(lh *lockHarness, wantLockID string) {
	Eventually(lh.manager.releaseByIDCount).Should(Equal(1))
	call := lh.manager.releaseByIDCall(0)
	Expect(call.lockID).To(Equal(wantLockID))
	Expect(call.ctxErr).To(BeNil(), "release context must survive the cancelled start")
	Expect(call.hasDeadline).To(BeTrue(), "release context must carry a deadline")
	remaining := time.Until(call.deadline)
	Expect(remaining).To(BeNumerically("<=", 10*time.Second))
	Expect(remaining).To(BeNumerically(">", 0))
}

var _ = Describe("Lock spawn", func() {
	Describe("Lock take and Job create", func() {
		It("Lock: 200 take records the lock body and creates one Job with the lock info", func() {
			clock := &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
			var seq atomic.Int64
			var mu sync.Mutex
			type recordedRequest struct {
				method  string
				path    string
				headers http.Header
				body    []byte
			}
			var requests []recordedRequest
			var takeSeq atomic.Int64
			server := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					raw, _ := io.ReadAll(r.Body)
					mu.Lock()
					requests = append(requests, recordedRequest{
						method: r.Method, path: r.URL.Path, headers: r.Header.Clone(), body: raw,
					})
					mu.Unlock()
					if r.Method == http.MethodPost {
						takeSeq.Store(seq.Add(1))
						var body struct {
							LockID         string `json:"lock_id"`
							LockValidUntil string `json:"lock_valid_until"`
							LockJob        string `json:"lock_job"`
						}
						_ = json.Unmarshal(raw, &body)
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(map[string]any{
							"task_id":          "lock-task-1",
							"path":             "tasks/lock-task-1.md",
							"lock_id":          body.LockID,
							"lock_valid_until": body.LockValidUntil,
							"lock_job":         body.LockJob,
							"status":           "in_progress",
							"phase":            "execution",
							"head_sha":         "abc123",
						})
						return
					}
					w.WriteHeader(http.StatusOK)
				}),
			)
			defer server.Close()

			realManager := lock.NewManager(
				lock.NewClient(server.URL, "gw-secret", "agent-task-executor"),
				clock,
				libtime.NewWaiterDuration(),
			)
			lh := newLockHarness(
				clock,
				handler.WithLockManager(realManager),
				handler.WithLockConfig(server.URL, "vault-api-gateway", true),
			)
			var spawnSeq atomic.Int64
			spawnDone := make(chan struct{})
			lh.spawner.spawnHook = func(
				_ context.Context,
				_ lib.Task,
				_ pkg.AgentConfiguration,
				_ string,
				lockInfo *spawner.LockInfo,
			) (string, error) {
				spawnSeq.Store(seq.Add(1))
				close(spawnDone)
				return lockInfo.JobName, nil
			}
			lh.start()
			defer lh.stop()

			task := lockTask("lock-task-1")
			takenBefore := lockMetric("taken")
			Expect(lh.consume(task)).To(Succeed())
			Eventually(lh.spawner.spawnCount).Should(Equal(1))
			Eventually(spawnDone).Should(BeClosed())
			Expect(lockMetric("taken") - takenBefore).To(Equal(float64(1)))

			// The take request precedes the Job creation.
			Expect(takeSeq.Load()).To(BeNumerically(">", 0))
			Expect(takeSeq.Load()).To(BeNumerically("<", spawnSeq.Load()))

			mu.Lock()
			Expect(requests).To(HaveLen(1))
			req := requests[0]
			mu.Unlock()
			Expect(req.method).To(Equal(http.MethodPost))
			Expect(req.path).To(Equal("/api/v1/tasks/lock-task-1/lock"))
			Expect(req.headers.Get("X-Gateway-Secret")).To(Equal("gw-secret"))
			Expect(req.headers.Get("X-Gateway-Initator")).To(Equal("agent-task-executor"))

			var body struct {
				LockCluster    string   `json:"lock_cluster"`
				LockJob        string   `json:"lock_job"`
				LockID         string   `json:"lock_id"`
				LockValidUntil string   `json:"lock_valid_until"`
				LockKeys       []string `json:"lock_keys"`
			}
			Expect(json.Unmarshal(req.body, &body)).To(Succeed())

			spawnCall := lh.spawner.spawnCall(0)
			Expect(spawnCall.lock).NotTo(BeNil())
			Expect(spawnCall.lock.JobName).To(Equal(body.LockJob))
			Expect(body.LockCluster).To(Equal("self"))
			_, err := uuid.Parse(body.LockID)
			Expect(err).To(BeNil(), "lock_id must be a UUID")
			Expect(spawnCall.lock.ID).To(Equal(body.LockID))

			expectedKeys, fallback, err := lock.DeriveKeys(
				context.Background(),
				"build-fix",
				"lock-task-1",
				"acme",
				"app",
				string(task.Content),
			)
			Expect(err).To(BeNil())
			Expect(fallback).To(BeFalse())
			Expect(body.LockKeys).To(Equal(expectedKeys))

			expectedValidUntil := clock.Now().Time().
				Add(900*time.Second + 120*time.Second).
				UTC().
				Format(time.RFC3339)
			Expect(body.LockValidUntil).To(Equal(expectedValidUntil))

			Expect(spawnCall.lock.TakeStatus).To(Equal("in_progress"))
			Expect(spawnCall.lock.TakePhase).To(Equal("execution"))
			Expect(spawnCall.lock.CheckURL).To(
				Equal(server.URL + "/api/v1/tasks/lock-task-1/lock"),
			)
			Expect(spawnCall.lock.SecretName).To(Equal("vault-api-gateway"))
			Expect(spawnCall.lock.DeadlineSeconds).To(Equal(int64(900)))
			Expect(spawnCall.lock.ValidUntil.UTC()).To(Equal(
				clock.Now().Time().Add(900*time.Second + 120*time.Second).UTC(),
			))
		})

		It("Lock: take status completed refuses the Job and releases once", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "completed", TakePhase: "execution",
				}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("stale_task")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-2"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("stale_task") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_stale_task"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})

		It("Lock: take status aborted refuses the Job and releases once", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "aborted", TakePhase: "execution",
				}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("stale_task")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-3"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("stale_task") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_stale_task"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})

		It("Lock: take phase different from spawnPhase refuses the Job and releases once", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "in_progress", TakePhase: "planning",
				}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("phase_moved")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-4"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("phase_moved") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_phase_moved"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})

		It("Lock: a slow take caps the Job deadline to the lock's remaining time", func() {
			clock := &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
			lh := newLockHarness(clock)
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				clock.Advance(150 * time.Second)
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "in_progress", TakePhase: "execution",
				}, nil
			}
			lh.start()
			defer lh.stop()

			Expect(lh.consume(lockTask("lock-task-5"))).To(Succeed())
			Eventually(lh.spawner.spawnCount).Should(Equal(1))
			// validUntil = T0 + 900 + 120 = T0 + 1020; remaining = 1020 - 120 - 150 = 750.
			Expect(lh.spawner.spawnCall(0).lock.DeadlineSeconds).To(Equal(int64(750)))
		})

		It("Lock: a take so slow the remaining deadline is under 60s refuses the Job", func() {
			clock := &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
			lh := newLockHarness(clock)
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				clock.Advance(900 * time.Second)
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "in_progress", TakePhase: "execution",
				}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("expired_before_start")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-6"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("expired_before_start") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_expired_before_start"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})
	})

	Describe("Lock refusals and failures", func() {
		It("Lock: 409 LOCK_HELD refuses the spawn with no write and no release", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, &lock.HeldError{
					LockID: "holder-lock", LockValidUntil: "2026-12-24T13:00:00Z",
					LockKeys: []string{"task/lock-task-7"},
				}
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{LockJob: "holder-job", LockID: "holder-lock"}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("refused")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-7"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("refused") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_refused"))
			Expect(out).To(ContainSubstring("lock_job=holder-job"))
			Expect(out).To(ContainSubstring("lock_id=holder-lock"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			Expect(lh.manager.releaseByIDCount()).To(Equal(0))
			Expect(lh.manager.unresolvedCount()).To(Equal(0))
			Expect(lh.publisher.PublishSpawnNotificationCallCount()).To(Equal(0))
			Expect(lh.store.Snapshot()).To(BeEmpty())
		})

		It("Lock: 409 LOCK_CONFLICT refuses the spawn and reads the holder via check", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockConflict
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{LockJob: "other-job", LockID: "other-lock"}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("refused")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-8"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("refused") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_refused"))
			Expect(out).To(ContainSubstring("lock_job=other-job"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			Expect(lh.manager.releaseByIDCount()).To(Equal(0))
			Expect(lh.store.Snapshot()).To(BeEmpty())
		})

		DescribeTable("Lock: bad-request and not-found takes fail without release",
			func(name string, takeErr error) {
				lh := newLockHarness(nil)
				lh.manager.takeHook = func(
					_ context.Context,
					_ string,
					_ lock.Lock,
				) (*lock.HeldLock, error) {
					return nil, takeErr
				}
				lh.start()
				defer lh.stop()

				before := lockMetric("failed")
				out := captureLockLog(func() {
					Expect(lh.consume(lockTask("lock-task-fail-" + name))).To(Succeed())
					Eventually(func() float64 {
						return lockMetric("failed") - before
					}).Should(Equal(float64(1)))
				})
				Expect(out).To(ContainSubstring("event=lock_take_failed"))
				Expect(lh.spawner.spawnCount()).To(Equal(0))
				Expect(lh.manager.releaseByIDCount()).To(Equal(0))
				Expect(lh.manager.unresolvedCount()).To(Equal(0))
				Expect(lh.publisher.PublishSpawnNotificationCallCount()).To(Equal(0))
				Expect(lh.store.Snapshot()).To(BeEmpty())
			},
			Entry("422", "422", errors.Wrapf(context.Background(), lock.ErrLockBadRequest, "422")),
			Entry("400", "400", errors.Wrapf(context.Background(), lock.ErrLockBadRequest, "400")),
			Entry("404", "404", errors.Wrapf(context.Background(), lock.ErrLockNotFound, "404")),
		)
	})

	Describe("Lock unavailable resolution", func() {
		It("Lock: 503 take resolved to own lock with matching state creates one Job", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{
					LockID: lh.manager.lastTakeLockID(),
					Status: "in_progress",
					Phase:  "execution",
				}, nil
			}
			lh.start()
			defer lh.stop()

			Expect(lh.consume(lockTask("lock-task-9"))).To(Succeed())
			Eventually(lh.spawner.spawnCount).Should(Equal(1))
			Expect(lh.manager.checkCount()).To(Equal(1))
			Expect(lh.manager.releaseByIDCount()).To(Equal(0))
			Expect(lh.spawner.spawnCall(0).lock.ID).To(Equal(lh.manager.lastTakeLockID()))
		})

		It("Lock: 503 take resolved to own completed lock releases once", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{
					LockID: lh.manager.lastTakeLockID(),
					Status: "completed",
					Phase:  "execution",
				}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("stale_task")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-10"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("stale_task") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_stale_task"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})

		It("Lock: 503 take resolved to own lock with another phase releases once", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{
					LockID: lh.manager.lastTakeLockID(),
					Status: "in_progress",
					Phase:  "planning",
				}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("phase_moved")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-11"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("phase_moved") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_phase_moved"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})

		It("Lock: 503 take resolved to another holder refuses with no release", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{LockJob: "other-job", LockID: "other-lock"}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("refused")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-12"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("refused") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_refused"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			Expect(lh.manager.releaseByIDCount()).To(Equal(0))
			Expect(lh.manager.unresolvedCount()).To(Equal(0))
		})

		It("Lock: 503 take with failing re-checks hands off to AddUnresolved and refuses", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("failed")
			out := captureLockLog(func() {
				Expect(lh.consume(lockTask("lock-task-13"))).To(Succeed())
				Eventually(func() float64 {
					return lockMetric("failed") - before
				}).Should(Equal(float64(1)))
			})
			Expect(out).To(ContainSubstring("event=lock_take_failed"))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			Expect(lh.manager.releaseByIDCount()).To(Equal(0))
			Expect(lh.manager.checkCount()).To(Equal(2))
			Expect(lh.manager.unresolvedCount()).To(Equal(1))
			unresolved := lh.manager.unresolvedCall(0)
			Expect(unresolved.taskID).To(Equal("lock-task-13"))
			Expect(unresolved.lockID).To(Equal(lh.manager.lastTakeLockID()))
			Expect(unresolved.validUntil).To(Equal(
				lh.clock.Now().Time().Add(900*time.Second + 120*time.Second),
			))
		})

		It("Lock: 503 take with a clean check hands off to AddUnresolved and refuses", func() {
			lh := newLockHarness(nil)
			lh.manager.takeHook = func(
				_ context.Context,
				_ string,
				_ lock.Lock,
			) (*lock.HeldLock, error) {
				return nil, lock.ErrLockUnavailable
			}
			lh.manager.checkHook = func(context.Context, string) (*lock.State, error) {
				return &lock.State{}, nil
			}
			lh.start()
			defer lh.stop()

			before := lockMetric("failed")
			Expect(lh.consume(lockTask("lock-task-14"))).To(Succeed())
			Eventually(func() float64 {
				return lockMetric("failed") - before
			}).Should(Equal(float64(1)))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			Expect(lh.manager.releaseByIDCount()).To(Equal(0))
			Expect(lh.manager.unresolvedCount()).To(Equal(1))
			Expect(lh.manager.unresolvedCall(0).lockID).To(Equal(lh.manager.lastTakeLockID()))
		})

		It("Lock: an unresolved take is released by a later manager tick", func() {
			clock := &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
			fakeClient := new(mocks.FakeLockClient)
			var capturedLockID string
			fakeClient.TakeCalls(
				func(_ context.Context, _ string, l lock.Lock) (*lock.State, error) {
					capturedLockID = l.ID
					return nil, lock.ErrLockUnavailable
				},
			)
			fakeClient.CheckReturns(&lock.State{}, nil)
			realManager := lock.NewManager(fakeClient, clock, libtime.NewWaiterDuration())
			lh := newLockHarness(
				clock,
				handler.WithLockManager(realManager),
				handler.WithLockConfig("http://vault-api", "vault-api-gateway", true),
			)
			lh.start()
			defer lh.stop()

			beforeFailed := lockMetric("failed")
			Expect(lh.consume(lockTask("lock-task-15"))).To(Succeed())
			Eventually(func() float64 {
				return lockMetric("failed") - beforeFailed
			}).Should(Equal(float64(1)))
			Expect(capturedLockID).NotTo(BeEmpty())
			Expect(fakeClient.ReleaseCallCount()).To(Equal(0))

			// A later tick sees our lock on the remote and releases it.
			fakeClient.CheckReturns(&lock.State{LockID: capturedLockID}, nil)
			beforeReleased := lockMetric("unresolved_released")
			out := captureLockLog(func() {
				Expect(realManager.Tick(context.Background())).To(Succeed())
			})
			Expect(out).To(ContainSubstring("event=lock_unresolved_released"))
			Expect(lockMetric("unresolved_released") - beforeReleased).To(Equal(float64(1)))
			Expect(fakeClient.ReleaseCallCount()).To(Equal(1))
			_, _, releasedID := fakeClient.ReleaseArgsForCall(0)
			Expect(releasedID).To(Equal(capturedLockID))
		})
	})

	Describe("Lock shutdown and failure cleanup", func() {
		It("Lock: a context cancelled after a 200 take creates no Job and releases once", func() {
			lh := newLockHarness(nil)
			lh.start()
			defer lh.stop()
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				lh.cancelWorker()
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "in_progress", TakePhase: "execution",
				}, nil
			}

			Expect(lh.consume(lockTask("lock-task-16"))).To(Succeed())
			Eventually(lh.manager.releaseByIDCount).Should(Equal(1))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})

		It(
			"Lock: a context cancelled between the post-take check and Job create releases once",
			func() {
				lh := newLockHarness(nil)
				lh.start()
				defer lh.stop()
				lh.manager.takeHook = func(
					_ context.Context,
					taskID string,
					l lock.Lock,
				) (*lock.HeldLock, error) {
					// The next clock read is finishLockTake's creation-time deadline
					// check, which sits between the take and the Job create.
					lh.clock.SetOnNow(func() { lh.cancelWorker() })
					return &lock.HeldLock{
						TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
						JobName: l.Job, TakeStatus: "in_progress", TakePhase: "execution",
					}, nil
				}

				Expect(lh.consume(lockTask("lock-task-17"))).To(Succeed())
				Eventually(lh.manager.releaseByIDCount).Should(Equal(1))
				Expect(lh.spawner.spawnCount()).To(Equal(0))
				expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
			},
		)

		It(
			"Lock: a SpawnJob error after a 200 take releases the lock and returns the task to the pool",
			func() {
				lh := newLockHarness(nil)
				var fail atomic.Bool
				fail.Store(true)
				lh.spawner.spawnHook = func(
					_ context.Context,
					task lib.Task,
					_ pkg.AgentConfiguration,
					_ string,
					lockInfo *spawner.LockInfo,
				) (string, error) {
					if fail.Load() {
						return "", errors.Errorf(context.Background(), "k8s unavailable")
					}
					return lockInfo.JobName, nil
				}
				lh.start()
				defer lh.stop()

				Expect(lh.consume(lockTask("lock-task-18"))).To(Succeed())
				Eventually(lh.manager.releaseByIDCount).Should(Equal(1))
				Expect(lh.spawner.spawnCount()).To(Equal(1))
				Expect(lh.store.Snapshot()).To(BeEmpty())
				expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())

				// The reservation was released, so a later pass can start the task.
				fail.Store(false)
				Expect(lh.consume(lockTask("lock-task-18"))).To(Succeed())
				Eventually(lh.spawner.spawnCount).Should(Equal(2))
				Eventually(lh.manager.takeCount).Should(Equal(2))
				Expect(lh.manager.releaseByIDCount()).To(Equal(1))
			},
		)

		It(
			"Lock: a SpawnJob error with a failed release stays pending and is not double-released",
			func() {
				lh := newLockHarness(nil)
				lh.manager.releaseByIDErr = lock.ErrLockUnavailable
				lh.spawner.spawnHook = func(
					context.Context,
					lib.Task,
					pkg.AgentConfiguration,
					string,
					*spawner.LockInfo,
				) (string, error) {
					return "", errors.Errorf(context.Background(), "k8s unavailable")
				}
				lh.start()
				defer lh.stop()

				Expect(lh.consume(lockTask("lock-task-19"))).To(Succeed())
				Eventually(lh.manager.releaseByIDCount).Should(Equal(1))
				Expect(lh.spawner.spawnCount()).To(Equal(1))
				Expect(lh.store.Snapshot()).To(BeEmpty())
			},
		)

		It("Lock: a concurrency cap refusal after a 200 take releases the lock once", func() {
			lh := newLockHarness(nil)
			lh.resolver.ResolveReturns(pkg.AgentConfiguration{
				Assignee:                "claude",
				Image:                   "img",
				MaxConcurrentJobs:       1,
				ZombieJobTimeoutSeconds: lockInt32Ptr(900),
			}, nil)
			var afterTake atomic.Bool
			lh.manager.takeHook = func(
				_ context.Context,
				taskID string,
				l lock.Lock,
			) (*lock.HeldLock, error) {
				afterTake.Store(true)
				return &lock.HeldLock{
					TaskID: taskID, LockID: l.ID, ValidUntil: l.ValidUntil,
					JobName: l.Job, TakeStatus: "in_progress", TakePhase: "execution",
				}, nil
			}
			lh.spawner.listActiveHook = func(int) (map[lib.TaskIdentifier]bool, error) {
				if afterTake.Load() {
					return map[lib.TaskIdentifier]bool{"lock-task-20": true}, nil
				}
				return map[lib.TaskIdentifier]bool{}, nil
			}
			lh.start()
			defer lh.stop()

			Expect(lh.consume(lockTask("lock-task-20"))).To(Succeed())
			Eventually(lh.manager.releaseByIDCount).Should(Equal(1))
			Expect(lh.manager.takeCount()).To(Equal(1))
			Expect(lh.spawner.spawnCount()).To(Equal(0))
			expectBoundedFreshRelease(lh, lh.manager.lastTakeLockID())
		})
	})

	Describe("Lock entry points and compatibility", func() {
		It(
			"Lock: deferred respawn in lock mode reaches the take on the raised start budget",
			func() {
				clock := &lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
				lh := newLockHarness(clock)
				lh.resolver.ResolveReturns(pkg.AgentConfiguration{
					Assignee:                "claude",
					Image:                   "img",
					MaxConcurrentJobs:       1,
					ZombieJobTimeoutSeconds: lockInt32Ptr(900),
				}, nil)
				lh.spawner.SetActive(map[lib.TaskIdentifier]bool{"other-task": true})
				lh.start()
				defer lh.stop()

				deferredBefore := testutil.ToFloat64(
					metrics.TaskEventsTotal.WithLabelValues("deferred_concurrency_cap"),
				)
				Expect(lh.consume(lockTask("lock-task-21"))).To(Succeed())
				Eventually(func() float64 {
					return testutil.ToFloat64(
						metrics.TaskEventsTotal.WithLabelValues("deferred_concurrency_cap"),
					) - deferredBefore
				}).Should(Equal(float64(1)))
				Expect(lh.manager.takeCount()).To(Equal(0))

				lh.spawner.SetActive(map[lib.TaskIdentifier]bool{})
				clock.Advance(2 * time.Minute)
				// EvalDeferredRespawns gets a deadline-less context; lock mode must
				// route it through the start queue with the raised start budget.
				Expect(lh.h.EvalDeferredRespawns(context.Background())).To(Succeed())
				Eventually(lh.spawner.spawnCount).Should(Equal(1))
				Expect(lh.manager.takeCount()).To(Equal(1))
				spawnCtx := lh.spawner.spawnCall(0).ctx
				deadline, ok := spawnCtx.Deadline()
				Expect(ok).To(BeTrue())
				Expect(time.Until(deadline)).To(BeNumerically(">=", 210*time.Second))
			},
		)

		It(
			"Lock: view-not-ready drain in lock mode reaches the take on the raised start budget",
			func() {
				lh := newLockHarness(nil)
				lh.view.ReadyReturns(false)
				lh.start()
				defer lh.stop()

				Expect(lh.consume(lockTask("lock-task-22"))).To(Succeed())
				Expect(lh.manager.takeCount()).To(Equal(0))

				lh.view.ReadyReturns(true)
				Expect(lh.h.ReconcileOnce(context.Background())).To(Succeed())
				Eventually(lh.spawner.spawnCount).Should(Equal(1))
				Expect(lh.manager.takeCount()).To(Equal(1))
				spawnCtx := lh.spawner.spawnCall(0).ctx
				deadline, ok := spawnCtx.Deadline()
				Expect(ok).To(BeTrue())
				Expect(time.Until(deadline)).To(BeNumerically(">=", 210*time.Second))
			},
		)

		It(
			"Lock: LOCK_ENABLED=false keeps the claim path and never calls the lock manager",
			func() {
				manager := &recordingLockManager{}
				spawner := &lockRecordingSpawner{}
				resolver := &mocks.FakeConfigResolver{}
				resolver.ResolveReturns(pkg.AgentConfiguration{
					Assignee:                "claude",
					Image:                   "img",
					ZombieJobTimeoutSeconds: lockInt32Ptr(900),
				}, nil)
				view := &mocks.FakeTaskView{}
				view.ReadyReturns(true)
				view.SnapshotReturns(nil)
				view.GetReturns(lib.Task{}, false)
				h := handler.NewTaskEventHandler(
					spawner,
					"dev",
					base.Branch("prod"),
					"self",
					true,
					true,
					resolver,
					&mocks.FakeResultPublisher{},
					pkg.NewTaskStore(),
					&lockClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)},
					view,
					testTaskVault,
					handler.DefaultReconcilePassTimeout,
					handler.DefaultReconcileInterval,
					pkg.ClaimModeOff,
					nil,
					handler.WithLockManager(manager),
					handler.WithLockConfig("http://vault-api", "vault-api-gateway", false),
				)
				task := lockTask("lock-task-23")
				value, err := json.Marshal(task)
				Expect(err).To(BeNil())
				Expect(h.ConsumeMessage(
					context.Background(),
					&sarama.ConsumerMessage{Value: value},
				)).To(Succeed())
				Expect(spawner.spawnCount()).To(Equal(1))
				Expect(spawner.spawnCall(0).lock).To(BeNil())
				Expect(manager.takeCount()).To(Equal(0))
			},
		)

		It("Lock: claim factories and claim clients are never called in lock mode", func() {
			claimRefFactoryCalls := 0
			claimClientFactoryCalls := 0
			fakeRefClient := new(mocks.FakeClaimRefClient)
			fakeClaimClient := new(mocks.FakeVaultAPIClaimClient)
			lh := newLockHarness(
				nil,
				handler.WithClaimClientFactory(func() claim.ClaimClient {
					claimClientFactoryCalls++
					return fakeClaimClient
				}),
			)
			// Rebuild with a claim-taking mode and the claim ref factory wired.
			clock := lh.clock
			spawner := lh.spawner
			manager := lh.manager
			resolver := lh.resolver
			publisher := lh.publisher
			view := lh.view
			store := lh.store
			h := handler.NewTaskEventHandler(
				spawner,
				"dev",
				base.Branch("prod"),
				"self",
				true,
				true,
				resolver,
				publisher,
				store,
				clock,
				view,
				testTaskVault,
				handler.DefaultReconcilePassTimeout,
				handler.DefaultReconcileInterval,
				pkg.ClaimModeOn,
				func() claim.ClaimRefClient {
					claimRefFactoryCalls++
					return fakeRefClient
				},
				handler.WithStartWorkers(1),
				handler.WithLockManager(manager),
				handler.WithLockConfig("http://vault-api", "vault-api-gateway", true),
				handler.WithClaimJobControl(noopClaimJobControl{}),
				handler.WithClaimClientFactory(func() claim.ClaimClient {
					claimClientFactoryCalls++
					return fakeClaimClient
				}),
			)
			harness := &lockHarness{
				h: h, spawner: spawner, manager: manager, resolver: resolver,
				publisher: publisher, view: view, store: store, clock: clock,
			}
			harness.start()
			defer harness.stop()

			renewFailedBefore := testutil.ToFloat64(
				metrics.ClaimTotal.WithLabelValues("renew_failed"),
			)
			Expect(harness.consume(lockTask("lock-task-24"))).To(Succeed())
			Eventually(spawner.spawnCount).Should(Equal(1))
			Expect(manager.takeCount()).To(Equal(1))
			Expect(claimRefFactoryCalls).To(Equal(0))
			Expect(claimClientFactoryCalls).To(Equal(0))
			Expect(fakeRefClient.PutCallCount()).To(Equal(0))
			Expect(fakeClaimClient.AcquireCallCount()).To(Equal(0))
			Expect(testutil.ToFloat64(
				metrics.ClaimTotal.WithLabelValues("renew_failed"),
			) - renewFailedBefore).To(Equal(float64(0)))
			leaseManager, err := harness.h.ClaimLeaseManager(context.Background())
			Expect(err).To(BeNil())
			Expect(leaseManager).To(BeNil())
		})
	})
})

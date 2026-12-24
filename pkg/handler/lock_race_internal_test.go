// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

// raceSkewMargin is the lock skew margin S (120 s) the server uses to decide
// whether a stored lock is still live.
const raceSkewMargin = 120 * time.Second

// raceTaskFile is the subset of a task file's frontmatter the atomic server
// reads and commits.
type raceTaskFile struct {
	status         string
	phase          string
	lockCluster    string
	lockID         string
	lockValidUntil string
	lockJob        string
	lockKeys       []string
}

// raceServer is an atomic in-memory implementation of the vault-api lock
// interface. A mutex picks the single winner of two racing takes, mirroring
// the remote single-commit referee.
type raceServer struct {
	mu      sync.Mutex
	now     func() time.Time
	files   map[string]*raceTaskFile
	takes   []int
	gets    int
	deletes int
}

type raceServerSnapshot struct {
	takes   []int
	gets    int
	deletes int
}

func newRaceServer(now func() time.Time) *raceServer {
	return &raceServer{now: now, files: map[string]*raceTaskFile{}}
}

func (s *raceServer) reset(files map[string]raceTaskFile) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.files = make(map[string]*raceTaskFile, len(files))
	for id, file := range files {
		copied := file
		copied.lockKeys = append([]string(nil), file.lockKeys...)
		s.files[id] = &copied
	}
	s.takes = nil
	s.gets = 0
	s.deletes = 0
}

func (s *raceServer) snapshot() raceServerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return raceServerSnapshot{
		takes:   append([]int(nil), s.takes...),
		gets:    s.gets,
		deletes: s.deletes,
	}
}

func (s raceServerSnapshot) count(status int) int {
	total := 0
	for _, code := range s.takes {
		if code == status {
			total++
		}
	}
	return total
}

func (s *raceServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	taskID, ok := raceTaskID(r.URL.Path)
	if !ok {
		writeRaceJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.handleTake(w, r, taskID)
	case http.MethodGet:
		s.handleGet(w, taskID)
	case http.MethodDelete:
		s.handleDelete(w, r, taskID)
	default:
		writeRaceJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method"})
	}
}

type raceTakeRequest struct {
	LockCluster    string   `json:"lock_cluster"`
	LockJob        string   `json:"lock_job"`
	LockID         string   `json:"lock_id"`
	LockValidUntil string   `json:"lock_valid_until"`
	LockKeys       []string `json:"lock_keys"`
}

type raceStateResponse struct {
	TaskID         string `json:"task_id"`
	Path           string `json:"path"`
	LockID         string `json:"lock_id"`
	LockValidUntil string `json:"lock_valid_until"`
	LockJob        string `json:"lock_job"`
	Status         string `json:"status"`
	Phase          string `json:"phase"`
	HeadSHA        string `json:"head_sha"`
}

func (s *raceServer) handleTake(w http.ResponseWriter, r *http.Request, taskID string) {
	var req raceTakeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.LockID == "" {
		writeRaceJSON(w, http.StatusBadRequest, map[string]string{"error": "bad request"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	file, ok := s.files[taskID]
	if !ok {
		s.takes = append(s.takes, http.StatusNotFound)
		writeRaceJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	if holder := s.takeBlockerLocked(taskID, file, req); holder != nil {
		s.takes = append(s.takes, http.StatusConflict)
		writeRaceJSON(w, http.StatusConflict, raceHeldBody(holder))
		return
	}
	if !s.liveLock(file) || file.lockID != req.LockID {
		file.lockCluster = req.LockCluster
		file.lockJob = req.LockJob
		file.lockID = req.LockID
		file.lockValidUntil = req.LockValidUntil
		file.lockKeys = append([]string(nil), req.LockKeys...)
	}
	s.takes = append(s.takes, http.StatusOK)
	writeRaceJSON(w, http.StatusOK, raceStateBody(taskID, file))
}

// takeBlockerLocked returns the live lock that blocks req, or nil when the take
// may commit. A live lock in the task's own file blocks unless it is this same
// lock_id (the idempotent take); any other live task file holding a requested
// key blocks too.
func (s *raceServer) takeBlockerLocked(
	taskID string,
	file *raceTaskFile,
	req raceTakeRequest,
) *raceTaskFile {
	if s.liveLock(file) {
		if file.lockID == req.LockID {
			return nil
		}
		return file
	}
	for id, other := range s.files {
		if id == taskID || !s.liveLock(other) {
			continue
		}
		if raceKeysIntersect(other.lockKeys, req.LockKeys) {
			return other
		}
	}
	return nil
}

func (s *raceServer) liveLock(file *raceTaskFile) bool {
	if file.lockID == "" {
		return false
	}
	validUntil, err := time.Parse(time.RFC3339, file.lockValidUntil)
	if err != nil {
		return false
	}
	return !s.now().After(validUntil.Add(raceSkewMargin))
}

func raceKeysIntersect(left, right []string) bool {
	set := make(map[string]struct{}, len(left))
	for _, key := range left {
		set[key] = struct{}{}
	}
	for _, key := range right {
		if _, ok := set[key]; ok {
			return true
		}
	}
	return false
}

func (s *raceServer) handleGet(w http.ResponseWriter, taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	file, ok := s.files[taskID]
	if !ok {
		writeRaceJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	writeRaceJSON(w, http.StatusOK, raceStateBody(taskID, file))
}

func (s *raceServer) handleDelete(w http.ResponseWriter, r *http.Request, taskID string) {
	lockID := r.URL.Query().Get("lock_id")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletes++
	file, ok := s.files[taskID]
	if !ok {
		writeRaceJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	if lockID == "" {
		writeRaceJSON(w, http.StatusBadRequest, map[string]string{"error": "missing lock_id"})
		return
	}
	if file.lockID != lockID {
		writeRaceJSON(w, http.StatusConflict, map[string]any{
			"error": map[string]string{"code": "LOCK_ID_MISMATCH", "message": "lock id mismatch"},
		})
		return
	}
	file.lockCluster = ""
	file.lockJob = ""
	file.lockID = ""
	file.lockValidUntil = ""
	file.lockKeys = nil
	writeRaceJSON(w, http.StatusOK, map[string]string{
		"task_id":  taskID,
		"path":     "tasks/" + taskID + ".md",
		"head_sha": "head-" + taskID,
	})
}

func raceStateBody(taskID string, file *raceTaskFile) raceStateResponse {
	return raceStateResponse{
		TaskID:         taskID,
		Path:           "tasks/" + taskID + ".md",
		LockID:         file.lockID,
		LockValidUntil: file.lockValidUntil,
		LockJob:        file.lockJob,
		Status:         file.status,
		Phase:          file.phase,
		HeadSHA:        "head-" + taskID,
	}
}

func raceHeldBody(holder *raceTaskFile) map[string]any {
	return map[string]any{
		"error":            map[string]string{"code": "LOCK_HELD", "message": "lock held"},
		"lock_id":          holder.lockID,
		"lock_valid_until": holder.lockValidUntil,
		"lock_keys":        holder.lockKeys,
	}
}

func raceTaskID(path string) (string, bool) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) != 5 || parts[0] != "api" || parts[1] != "v1" ||
		parts[2] != "tasks" || parts[4] != "lock" {
		return "", false
	}
	taskID, err := url.PathUnescape(parts[3])
	if err != nil || taskID == "" {
		return "", false
	}
	return taskID, true
}

func writeRaceJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// raceJobSpawner counts SpawnJob calls per task and is built fresh for every
// run and handler, so a reused counter can never hide a missing start.
type raceJobSpawner struct {
	stubJobSpawner
	mu     sync.Mutex
	byTask map[lib.TaskIdentifier]int
}

func newRaceJobSpawner() *raceJobSpawner {
	return &raceJobSpawner{byTask: map[lib.TaskIdentifier]int{}}
}

func (s *raceJobSpawner) SpawnJob(
	_ context.Context,
	task lib.Task,
	_ pkg.AgentConfiguration,
	_ string,
	lockInfo *spawner.LockInfo,
) (string, error) {
	s.mu.Lock()
	s.byTask[task.TaskIdentifier]++
	s.mu.Unlock()
	if lockInfo != nil && lockInfo.JobName != "" {
		return lockInfo.JobName, nil
	}
	return "job-" + string(task.TaskIdentifier), nil
}

func (s *raceJobSpawner) startedFor(id lib.TaskIdentifier) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byTask[id]
}

func (s *raceJobSpawner) totalStarted() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, count := range s.byTask {
		total += count
	}
	return total
}

func newRaceHandler(
	t *testing.T,
	serverURL string,
	clock libtime.CurrentDateTimeGetter,
	spawner spawner.JobSpawner,
) *taskEventHandler {
	t.Helper()
	manager := lock.NewManager(
		lock.NewClient(serverURL, "", ""),
		clock,
		libtime.NewWaiterDuration(),
	)
	built := NewTaskEventHandler(
		spawner,
		"dev",
		"prod",
		"self",
		true,
		true,
		nil,
		stubResultPublisher{},
		pkg.NewTaskStore(),
		clock,
		nil,
		"v",
		DefaultReconcilePassTimeout,
		DefaultReconcileInterval,
		pkg.ClaimModeOff,
		nil,
		WithLockManager(manager),
		WithLockConfig(serverURL, "vault-api-gateway", true),
	)
	h, ok := built.(*taskEventHandler)
	if !ok {
		t.Fatalf("expected *taskEventHandler, got %T", built)
	}
	return h
}

func raceTask(id, taskType, repo, content string) lib.Task {
	frontmatter := lib.TaskFrontmatter{
		"status":    "in_progress",
		"phase":     "execution",
		"assignee":  "claude",
		"stage":     "prod",
		"task_type": taskType,
	}
	if repo != "" {
		frontmatter["repo"] = repo
	}
	return lib.Task{
		TaskIdentifier: lib.TaskIdentifier(id),
		Vault:          "v",
		Frontmatter:    frontmatter,
		Content:        lib.TaskContent(content),
	}
}

func raceConfig() *pkg.AgentConfiguration {
	return &pkg.AgentConfiguration{Assignee: "claude", Image: "img"}
}

func raceSeed() raceTaskFile {
	return raceTaskFile{status: "in_progress", phase: "execution"}
}

// raceSpawnPair starts both spawns behind a barrier so the two takes race.
func raceSpawnPair(first, second func(context.Context)) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	spawn := func(fn func(context.Context)) {
		defer wg.Done()
		<-start
		ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
		defer cancel()
		fn(ctx)
	}
	go spawn(first)
	go spawn(second)
	close(start)
	wg.Wait()
}

func raceAssertRun(t *testing.T, run int, caseName string, started int, snap raceServerSnapshot) {
	t.Helper()
	takesOK := len(snap.takes) == 2 &&
		snap.count(http.StatusOK) == 1 &&
		snap.count(http.StatusConflict) == 1
	if started != 1 || !takesOK || snap.gets != 1 || snap.deletes != 0 {
		t.Fatalf(
			"run=%d case=%s started=%d takes=%v gets=%d deletes=%d; "+
				"want started=1 takes=[200 409] gets=1 deletes=0",
			run, caseName, started, snap.takes, snap.gets, snap.deletes,
		)
	}
}

func raceRunTaskCase(
	t *testing.T,
	srv *raceServer,
	serverURL string,
	clock libtime.CurrentDateTimeGetter,
	run int,
) {
	t.Helper()
	task := raceTask("race-task", "task", "", "do the work")
	srv.reset(map[string]raceTaskFile{string(task.TaskIdentifier): raceSeed()})
	spawner1 := newRaceJobSpawner()
	spawner2 := newRaceJobSpawner()
	h1 := newRaceHandler(t, serverURL, clock, spawner1)
	h2 := newRaceHandler(t, serverURL, clock, spawner2)
	raceSpawnPair(
		func(ctx context.Context) {
			_, _ = h1.spawnIfNeededClaimed(ctx, task, raceConfig(), nil)
		},
		func(ctx context.Context) {
			_, _ = h2.spawnIfNeededClaimed(ctx, task, raceConfig(), nil)
		},
	)
	started := spawner1.startedFor(task.TaskIdentifier) + spawner2.startedFor(task.TaskIdentifier)
	raceAssertRun(t, run, "task", started, srv.snapshot())
	fmt.Printf("run=%d case=task started=%d\n", run, started)
}

func raceRunPRCase(
	t *testing.T,
	srv *raceServer,
	serverURL string,
	clock libtime.CurrentDateTimeGetter,
	run int,
) {
	t.Helper()
	content := "review the pull request\nhttps://github.com/acme/app/pull/42\n"
	taskA := raceTask("race-pr-a", "pr-review", "acme/app", content)
	taskB := raceTask("race-pr-b", "pr-review", "acme/app", content)
	srv.reset(map[string]raceTaskFile{
		string(taskA.TaskIdentifier): raceSeed(),
		string(taskB.TaskIdentifier): raceSeed(),
	})
	spawner1 := newRaceJobSpawner()
	spawner2 := newRaceJobSpawner()
	h1 := newRaceHandler(t, serverURL, clock, spawner1)
	h2 := newRaceHandler(t, serverURL, clock, spawner2)
	raceSpawnPair(
		func(ctx context.Context) {
			_, _ = h1.spawnIfNeededClaimed(ctx, taskA, raceConfig(), nil)
		},
		func(ctx context.Context) {
			_, _ = h2.spawnIfNeededClaimed(ctx, taskB, raceConfig(), nil)
		},
	)
	started := spawner1.totalStarted() + spawner2.totalStarted()
	raceAssertRun(t, run, "pr", started, srv.snapshot())
	fmt.Printf("run=%d case=pr started=%d\n", run, started)
}

func TestLockRace(t *testing.T) {
	const runs = 20
	base := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	clock := libtime.NewCurrentDateTime()
	clock.SetNow(libtime.DateTime(base))
	srv := newRaceServer(func() time.Time { return clock.Now().Time() })
	httpServer := httptest.NewServer(srv)
	defer httpServer.Close()

	for run := 1; run <= runs; run++ {
		raceRunTaskCase(t, srv, httpServer.URL, clock, run)
	}
	for run := 1; run <= runs; run++ {
		raceRunPRCase(t, srv, httpServer.URL, clock, run)
	}
}

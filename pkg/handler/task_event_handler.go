// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	stderrors "errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	"github.com/bborbe/errors"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	"github.com/bborbe/vault-cli/pkg/domain"
	"github.com/golang/glog"
	"github.com/google/uuid"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

// defaultTriggerPhases is the fallback phase allow-list when the per-Config Trigger is absent or empty.
// It aliases pkg.DefaultTriggerPhases so the spawn gate and the liveness probe cannot drift apart.
var defaultTriggerPhases = pkg.DefaultTriggerPhases

// defaultTriggerStatuses is the fallback status allow-list when the per-Config Trigger is absent or empty.
var defaultTriggerStatuses = domain.TaskStatuses{
	domain.TaskStatusInProgress,
}

// defaultRespawnGracePeriod is the window after job_started_at during which the executor
// suppresses respawn when the K8s Job is inactive but no terminal phase has been observed.
// The window gives the agent's terminal-phase write time to propagate through the vault pipeline.
// It aliases the claim package's SuccessGracePeriod deliberately, so the spawn-side
// grace and the claim hold cannot drift apart and leave a gap where the claim is
// gone but the spawn grace has also expired. It is NOT the success guard's window:
// recentlySucceeded suppresses a task that already succeeded at its current phase
// until that phase changes (or its declared cadence elapses), and no longer
// expires on this constant.
const defaultRespawnGracePeriod = claim.SuccessGracePeriod

// taskRerunWindow is how far back a recorded success still identifies a spawn
// as a re-run. It serves two purposes that must carry the same value: the
// success record is pruned at this age, and a spawn inside it is counted as a
// re-run. Deliberately separate from defaultRespawnGracePeriod — that one gates
// the spawn refusal and must stay equal to the claim grace, whereas this one
// only widens how long the record is kept, which is what lets a re-run an hour
// later still be recognised as one.
const taskRerunWindow = time.Hour

// deferredRespawnInterval is the polling interval for the deferred-respawn reconciliation loop.
// Must be ≤ 60s to satisfy the R ≤ 60s bound from spec 037 (R = interval + per-tick
// comparison/spawn overhead; 30 s leaves headroom under the 60 s bound).
const deferredRespawnInterval = 30 * time.Second

// concurrencyCapRetryDelay is how long a spawn blocked by MaxConcurrentJobs
// waits before being re-evaluated. Short relative to a Job's runtime (a
// github-update-go Job measured 11-15 minutes uncontended on 2026-08-10), so a
// freed slot is picked up promptly without busy-polling the API server.
const concurrencyCapRetryDelay = 60 * time.Second

// DefaultReconcileInterval is the default interval between reconcile-loop
// passes (spec 005), overridable per deployment via RECONCILE_INTERVAL. 60s is
// a reasonable recovery latency for a task whose deferral was lost across a
// restart.
const DefaultReconcileInterval = 60 * time.Second

// maxConsecutiveRedrives bounds how many times in a row the executor may spawn
// the same task at the same phase with nothing advancing it.
//
// It is the bound for the case where neither of the other two engages. A task
// with no `ref` and no `max_triggers` keeps the trigger budget disarmed by
// design (see checkTriggerBudget — arming it would re-create the 2026-08-27
// Daily Sentry Triage incident), and a task whose scope reads as changed on
// every spawn is handed a fresh budget of 1 each time (see triggerBudgetWrite).
// Between them, a task that stops advancing is spawned forever.
//
// The streak counts EVERY spawn of a task, on every path, because it is checked
// and recorded inside spawnIfNeeded — the one funnel the Kafka consumer, the
// deferred-respawn loop and the reconcile floor all pass through.
//
// Counting only the floor's own spawns does not bound the loop, and dev proved
// it on 2026-10-14: four Jobs in 70 min, `capped=0` on all 68 reconcile passes.
// The floor initiated only two of the four; the other two arrived on the Kafka
// path, and each one cleared the floor-only streak before it could reach the cap.
//
// The reset is the phase. A task that moved phase has advanced and earns a fresh
// streak; a task pinned at one phase across three consecutive spawns has not, and
// stays capped until something moves it — an operator re-arm (which changes the
// phase) or the task reaching a terminal state (which clears the streak).
//
// The streak is shared through `claims/redrive/<taskid>/<phase>/<n>` refs in the
// same git-rest instance as the dispatch claims, so every cluster and every
// restarted pod reads the same count. It is not kept in the task file: the agent
// pods rewrite the frontmatter from a snapshot taken at the start of their run,
// so `trigger_scope` and `job_started_at` are clobbered back to their pre-spawn
// values every time a Job completes (measured on the dev fixture, 2026-10-14 —
// the file showed `trigger_scope: 'planning:'` under `phase: execution`, and
// `job_started_at` from the task's creation). That clobber is what makes
// `scopeChanged` true on every spawn and resets the persisted `trigger_count` to
// 1, so any counter living in that file is reset by the very loop it must count.
//
// ⚠️ SUPERSEDED: the controller's controllerOwnedFields guard (v0.22.3) keeps
// trigger_count, trigger_scope and max_triggers over an agent's snapshot, so they
// are NOT clobbered — which is what makes trigger_count a usable bound.
//
// The in-memory map remains as a floor. A failed store read falls back to it, a
// failed write still increments it, and a failed read never retires a task that
// memory has not capped. Conversely, a task capped only by the shared store is
// still refused: the cap takes the larger of the two counts.
//
// The explicit un-cap rule: a capped task spawns again only after an operator
// deletes its refs under `claims/redrive/<taskid>/`, or the task moves to another
// phase and is actually spawned there, or it reaches a terminal state.
const maxConsecutiveRedrives = 3

// DefaultReconcilePassTimeout bounds one reconcile pass so a slow or large vault
// cannot hold a pass open indefinitely (spec 005 Failure Modes: "Pass bounded
// by a per-pass timeout; logs evaluate count so cost is visible"). Three
// quarters of the interval: a pass completes within a tick and leaves headroom
// for the next one. Raised from 30s on 2026-10-19 — a pass over the openclaw
// vault aborted on `context_cancelled` every minute after evaluating only 8-73
// of ~200 non-terminal tasks, so the tasks ordered after the cut were never
// reached. The per-assignee active-Job cache added in the same change removes
// most of the cost; this is the headroom that keeps a slow pass from re-opening
// the same window. Overridable per deployment via RECONCILE_PASS_TIMEOUT: on
// 2026-10-21 a sun executor reading the 15k-file openclaw vault aborted every
// pass at 45s with evaluated=0.
const DefaultReconcilePassTimeout = 45 * time.Second

// terminalStatuses is the status-side twin of terminalPhases: the two statuses a
// task never leaves, because the work is finished or was cancelled.
//
// It is deliberately a fixed set rather than something read from a Config's
// trigger.statuses. A Config narrows eligibility; it must never be able to widen
// it past "this task is over", and a Config that listed one of these would
// otherwise make every finished task in the vault a candidate again.
var terminalStatuses = map[domain.TaskStatus]struct{}{
	domain.TaskStatusCompleted: {},
	domain.TaskStatusAborted:   {},
}

// IsTerminalStatus reports whether the given status is in the terminal set.
// A terminal task must never be a candidate: its file says the work is over, so a
// spawn could only hand an agent a task nobody wants run, and a cap would charge
// it to the re-drive budget on every pass forever.
func IsTerminalStatus(status domain.TaskStatus) bool {
	_, ok := terminalStatuses[status]
	return ok
}

// applyPhaseGate emits metrics/logs for terminal and unknown phases.
// Returns true when the task must be skipped (terminal phase suppressed).
func applyPhaseGate(task lib.Task, phase domain.TaskPhase) bool {
	if IsTerminal(phase) {
		glog.Infof("event=spawn_suppressed phase=%s task=%s", phase, task.TaskIdentifier)
		metrics.TaskEventsTotal.WithLabelValues("spawn_suppressed_terminal_phase").Inc()
		return true
	}
	if _, inKnown := knownPhases[phase]; !inKnown {
		glog.Infof("event=unknown_phase phase=%s task=%s", phase, task.TaskIdentifier)
		metrics.TaskEventsTotal.WithLabelValues("unknown_phase").Inc()
	}
	return false
}

//counterfeiter:generate -o ../../mocks/task_event_handler.go --fake-name FakeTaskEventHandler . TaskEventHandler

// TaskEventHandler processes task event messages from Kafka and manages deferred respawns.
type TaskEventHandler interface {
	ConsumeMessage(ctx context.Context, msg *sarama.ConsumerMessage) error
	// EvalDeferredRespawns evaluates all pending deferred-respawn entries immediately.
	// Called by RunDeferredRespawnLoop on each tick; also callable directly in tests.
	EvalDeferredRespawns(ctx context.Context) error
	// RunDeferredRespawnLoop polls evalDeferredRespawns every deferredRespawnInterval
	// until ctx is cancelled. Must be run alongside the Kafka consumer.
	RunDeferredRespawnLoop(ctx context.Context) error
	// ReconcileOnce runs one reconcile pass: it snapshots the in-memory task
	// view, applies the eligibility filter, and re-drives every eligible owned
	// task through the existing spawn path. Called by RunReconcileLoop on each
	// tick; also callable directly in tests.
	ReconcileOnce(ctx context.Context) error
	// RunReconcileLoop runs one pass immediately at startup, then every
	// reconcile interval until ctx is cancelled. Must be run
	// alongside the Kafka consumer.
	RunReconcileLoop(ctx context.Context) error
	// RunStartWorker is one starter: it takes queued starts from the consumer and
	// runs the spawn path (claim + Job create) outside the consumer goroutine.
	RunStartWorker(ctx context.Context) error
	// RunStartWorkers runs the configured number of starters concurrently. main.go
	// runs this as one run func.
	RunStartWorkers(ctx context.Context) error
}

// NewTaskEventHandler creates a new TaskEventHandler.
func NewTaskEventHandler(
	jobSpawner spawner.JobSpawner,
	namespace libk8s.Namespace,
	branch base.Branch,
	cluster string,
	stageFilter bool,
	runUntagged bool,
	resolver pkg.ConfigResolver,
	resultPublisher pkg.ResultPublisher,
	taskStore *pkg.TaskStore,
	currentDateTime libtime.CurrentDateTimeGetter,
	view TaskView,
	taskVault string,
	reconcilePassTimeout time.Duration,
	reconcileInterval time.Duration,
	claimMode pkg.ClaimMode,
	claimRefClientFactory pkg.ClaimRefClientFactory,
	// opts carries optional dependencies so the many test call sites stay
	// readable. A claim-taking mode without a job control fails loudly at
	// lease-manager construction.
	opts ...HandlerOption,
) ClaimLifecycleEventHandler {
	handler := &taskEventHandler{
		jobSpawner:              jobSpawner,
		namespace:               namespace,
		branch:                  branch,
		cluster:                 cluster,
		stageFilter:             stageFilter,
		runUntagged:             runUntagged,
		resolver:                resolver,
		resultPublisher:         resultPublisher,
		taskStore:               taskStore,
		currentDateTime:         currentDateTime,
		deferredRespawns:        make(map[lib.TaskIdentifier]deferredEntry),
		deferredEpochs:          make(map[lib.TaskIdentifier]uint64),
		refusedGates:            make(map[lib.TaskIdentifier]string),
		queuedAtStamps:          make(map[lib.TaskIdentifier]string),
		spawnLocks:              make(map[string]*sync.Mutex),
		startQueue:              newStartQueue(currentDateTime),
		view:                    view,
		vaultMatcher:            NewVaultMatcher(taskVault, nil),
		configAcceptedPairs:     make(map[configAcceptedPair]struct{}),
		reconcilePassTimeout:    reconcilePassTimeout,
		reconcileInterval:       reconcileInterval,
		claimMode:               claimMode,
		claimRefClientFactory:   claimRefClientFactory,
		redriveStreaks:          make(map[lib.TaskIdentifier]redriveStreak),
		jobLookupDeniedLoggedAt: make(map[string]time.Time),
	}
	for _, opt := range opts {
		opt(handler)
	}
	return handler
}

type taskEventHandler struct {
	jobSpawner          spawner.JobSpawner
	namespace           libk8s.Namespace
	branch              base.Branch
	cluster             string
	stageFilter         bool
	runUntagged         bool
	resolver            pkg.ConfigResolver
	resultPublisher     pkg.ResultPublisher
	deadLetterPublisher pkg.DeadLetterPublisher
	taskStore           *pkg.TaskStore
	currentDateTime     libtime.CurrentDateTimeGetter
	deferredMu          sync.Mutex
	deferredRespawns    map[lib.TaskIdentifier]deferredEntry
	// refusedMu guards refusedGates: the last reconcile gate that refused each task.
	refusedMu    sync.Mutex
	refusedGates map[lib.TaskIdentifier]string
	// deferredEpochs counts removals per task, so a replay collected before an
	// eviction can detect it. Entries are never deleted: resetting an epoch would
	// re-validate a stale claim.
	deferredEpochs map[lib.TaskIdentifier]uint64
	// queuedAtStamps records the queued_at this executor already published for a
	// task, so a deferral never re-stamps while the write is unlandable. The
	// frontmatter and view checks in stampQueueEntry both read state that only a
	// SUCCESSFUL vault write can update; a task whose file is gone never updates
	// either, so without this map it re-stamps on every deferral, forever.
	// Guarded by deferredMu.
	queuedAtStamps map[lib.TaskIdentifier]string
	spawnLocksMu   sync.Mutex
	spawnLocks     map[string]*sync.Mutex
	// startQueue decouples the Kafka consumer from the spawn path: ConsumeMessage
	// enqueues the task and returns, and the starters (RunStartWorker) run the
	// claim and Job create. See start_queue.go. startWorkers is the number of
	// starters; 0 keeps the inline start (the legacy path, used by tests that
	// expect a synchronous spawn).
	startQueue   *startQueue
	startWorkers int
	// candidateTimeout bounds one candidate drive in the starter. Zero means the
	// default (60 s). Deliberately independent of the reconcile pass deadline.
	candidateTimeout time.Duration
	view             TaskView
	vaultMatcher     VaultMatcher
	// viewNotReady is the readiness gate's bookkeeping — the events it dropped and
	// when it first refused. It lives in view_not_ready_pending.go beside the
	// helpers that read it, and it exists because the readiness gate is the one
	// condition that silences BOTH drivers at once: the event path drops the event
	// and the reconcile floor refuses the pass.
	viewNotReady viewNotReadyState
	// runFailurePublishMu guards runFailurePublishedPages: the failure pages
	// this handler already published, keyed by task and reason, so a retry of a
	// failure whose record has not landed does not republish the page.
	runFailurePublishMu      sync.Mutex
	runFailurePublishedPages map[string]struct{}
	// configProvider is the Config store the accepted-set refresh reads. It is the
	// same provider the resolver reads; nil skips the refresh, which is the shape
	// of every test that does not assert the metric.
	configProvider libk8s.Provider[agentv1.Config]
	// configAcceptedMu guards configAcceptedPairs: the pairs published by the last
	// successful refresh, so a pair no Config accepts any more is deleted by label
	// values rather than by resetting the family.
	configAcceptedMu      sync.Mutex
	configAcceptedPairs   map[configAcceptedPair]struct{}
	reconcilePassTimeout  time.Duration
	reconcileInterval     time.Duration
	claimMode             pkg.ClaimMode
	claimRefClientFactory pkg.ClaimRefClientFactory
	// claimClientFactory builds the typed vault-api claim client. The lease
	// manager reaches every claim through it, so a claim-taking mode without one
	// fails at lease-manager construction rather than holding nothing.
	claimClientFactory pkg.ClaimClientFactory
	// claimJobControl lets the lease manager's fence and restart recovery act on
	// a Job. Nil falls back to the loud unmanaged control, so a mode that takes a
	// claim cannot silently run without it.
	claimJobControl claim.JobControl
	// vaultIndexClient nil means the deployment has no vault-api URL and the check is skipped.
	vaultIndexClient claim.VaultAPIIndexClient
	// tokenSpendReader nil means no token ceiling is enforced.
	tokenSpendReader claim.TokenSpendReader
	claimManagerOnce sync.Once
	claimManager     claim.LeaseManager
	claimManagerErr  error
	// claimSchemeGuard refuses a spawn whose claim-key scheme differs from the
	// fleet's git-rest declaration. Built alongside the lease manager and nil
	// until then; a nil guard admits, as it does when the read fails.
	claimSchemeGuard claim.SchemeGuard
	// probeState is the read-only claim client the foreign-current_job probe
	// uses, built lazily and separately from the lease manager.
	probeState claimProbeState
	// spawnPendingSet marks tasks whose spawn is between taking the claim and
	// recording the new Job. A terminal event for the previous Job arriving in
	// that window names the only Job the store knows, so without this marker it
	// would release the claim just taken for the replacement.
	spawnPendingMu  sync.Mutex
	spawnPendingSet map[lib.TaskIdentifier]struct{}
	// claimLocks serialises, per task, the spawn path's mark+claim against a
	// release path's check+snapshot+delete. Without it the pending check is
	// check-then-act: a spawn could mark and take its claim between the check
	// and the HeldClaims snapshot, and the release would delete the fresh claim.
	claimLocksMu   sync.Mutex
	claimLocks     map[lib.TaskIdentifier]*sync.Mutex
	redriveMu      sync.Mutex
	redriveStreaks map[lib.TaskIdentifier]redriveStreak
	claimAbsent    *claimAbsentTracker
	// redriveStore is the shared, persisted half of the redrive streak. It is
	// built with the lease manager from the same claim-ref client and stays nil
	// when claim mode takes no claim.
	redriveStore claim.RedriveStreakStore
	// redriveReasons is the persisted failure reason of each spawn attempt, built
	// beside redriveStore from the same client and nil under the same conditions.
	// It is named redriveReasons because redriveReasonStore is its accessor.
	redriveReasons claim.RedriveReasonStore
	// successRecordStore is the shared success record the suppression reads after
	// a pod restart; nil leaves the guard on the in-memory record.
	successRecordStore claim.SuccessStore
	successStoreOnce   sync.Once
	// parkRecordStore is the durable, per-completion park marker; parkStoreOnce
	// builds it lazily from the claim-ref factory, or an injected fake wins.
	parkRecordStore claim.ParkStore
	parkStoreOnce   sync.Once
	// spawnGens counts Jobs created by this executor per assignee, on any path.
	// A pass cache entry read at an older generation is refetched, so a Job
	// spawned by the Kafka consumer or the deferred loop mid-pass is never
	// missed, and a spawn for one assignee leaves the others' entries valid.
	spawnGenMu sync.Mutex
	spawnGens  map[string]uint64
	// podQuotaLimiter is the optional pod-capacity reader; nil means no quota
	// bound. Read only under the per-assignee spawn lock.
	podQuotaLimiter spawner.PodQuotaLimiter
	// jobLookupDeniedLoggedAt records the last log line emitted per
	// assignee/namespace for a denied active-job read, so a broken credential
	// produces one line per interval, not one per task per pass; only the log is throttled.
	jobLookupDeniedMu       sync.Mutex
	jobLookupDeniedLoggedAt map[string]time.Time
}

// lockAssigneeSpawn serializes the count-then-spawn sequence for one assignee and
// returns the unlock func. It is the mutual exclusion that makes MaxConcurrentJobs
// an actual cap rather than an advisory hint.
//
// Without it the cap is a check-then-act race: spawnIfNeeded is reached from two
// goroutines — the Kafka consumer (consumer.Consume) and the deferred-respawn loop
// (RunDeferredRespawnLoop), both started by service.Run in main.go — and each reads
// the same live Job count before either has created its Job, so both conclude they
// are under the cap. Measured in prod on 2026-08-15 with cap=1: 36 tasks released at
// once admitted 17 Jobs, 15 released admitted 15. Every over-cap Job is then rejected
// by the agent's ResourceQuota, loops on FailedCreate and burns its full
// activeDeadlineSeconds while merely queued, before being killed without ever running.
// Admission is also bounded by the priority-class pod quota, read inside this per-assignee lock.
//
// Per-assignee rather than global: a fleet-wide lock would make one agent's spawn
// latency everyone's. Serializing per assignee costs nothing — spawns are rare
// against Job runtimes measured in the 11-15 minute range.
//
// Taken unconditionally since spec 005: the reconcile loop and the Kafka consumer
// must also serialize for uncapped assignees, or a reconcile tick racing the event
// path for the same task would double-spawn.
//
// WARNING: correct only while the executor runs replicas: 1 (verified in quant dev
// and prod). Scaling to 2 reinstates the race across processes and requires a lease
// or leader election instead.
func (h *taskEventHandler) lockAssigneeSpawn(assignee string) func() {
	h.spawnLocksMu.Lock()
	mu, ok := h.spawnLocks[assignee]
	if !ok {
		mu = &sync.Mutex{}
		h.spawnLocks[assignee] = mu
	}
	h.spawnLocksMu.Unlock()

	mu.Lock()
	return mu.Unlock
}

// isJobActive reports whether an active Job exists for the task. Answered from
// the per-assignee active set when the assignee is known, so a reconcile pass
// costs one list per assignee rather than one per task. An empty assignee cannot
// key that set, so it falls back to the direct lookup.
func (h *taskEventHandler) isJobActive(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
) (bool, error) {
	namespace, err := h.jobNamespaceForTask(ctx, config, task.TaskIdentifier)
	if err != nil {
		return false, err
	}
	if config == nil || config.Assignee == "" {
		active, err := h.jobSpawner.IsJobActive(ctx, namespace, task.TaskIdentifier)
		if err != nil {
			return false, wrapJobLookupError(
				ctx,
				err,
				"",
				namespace,
				"check active job for task %s",
				task.TaskIdentifier,
			)
		}
		return active, nil
	}
	activeSet, err := h.activeJobsFor(ctx, namespace, config.Assignee)
	if err != nil {
		return false, wrapJobLookupError(
			ctx,
			err,
			config.Assignee,
			namespace,
			"check active job for task %s",
			task.TaskIdentifier,
		)
	}
	return activeSet[task.TaskIdentifier], nil
}

// markSpawnPending records that taskID is between taking its claim and having a
// Job name to record.
func (h *taskEventHandler) markSpawnPending(taskID lib.TaskIdentifier) {
	h.spawnPendingMu.Lock()
	defer h.spawnPendingMu.Unlock()
	if h.spawnPendingSet == nil {
		h.spawnPendingSet = make(map[lib.TaskIdentifier]struct{})
	}
	h.spawnPendingSet[taskID] = struct{}{}
}

// clearSpawnPending ends the window opened by markSpawnPending.
func (h *taskEventHandler) clearSpawnPending(taskID lib.TaskIdentifier) {
	h.spawnPendingMu.Lock()
	defer h.spawnPendingMu.Unlock()
	delete(h.spawnPendingSet, taskID)
}

// lockClaimRelease takes the per-task claim lock and returns its unlock. The
// spawn path holds it across mark+claim; every release path holds it across
// pending-check+snapshot+delete, so the two can never interleave.
func (h *taskEventHandler) lockClaimRelease(taskID lib.TaskIdentifier) func() {
	h.claimLocksMu.Lock()
	if h.claimLocks == nil {
		h.claimLocks = make(map[lib.TaskIdentifier]*sync.Mutex)
	}
	lock, ok := h.claimLocks[taskID]
	if !ok {
		lock = &sync.Mutex{}
		h.claimLocks[taskID] = lock
	}
	h.claimLocksMu.Unlock()
	lock.Lock()
	return lock.Unlock
}

// spawnPendingFor reports whether taskID is inside the claim-then-store window.
func (h *taskEventHandler) spawnPendingFor(taskID lib.TaskIdentifier) bool {
	h.spawnPendingMu.Lock()
	defer h.spawnPendingMu.Unlock()
	_, ok := h.spawnPendingSet[taskID]
	return ok
}

// staleEventForTask reports whether the task store holds an entry that tracks a
// DIFFERENT Job than the event carries, i.e. the event belongs to a superseded
// job cycle and must not act on the one that is running now. An absent entry is
// not stale: after a restart the store holds nothing and the release must still
// happen.
func (h *taskEventHandler) staleEventForTask(task lib.Task) bool {
	storedJob := h.storedCurrentJob(task)
	return storedJob != "" && storedJob != task.Frontmatter.CurrentJob()
}

// cleanupTerminalTask clears in-flight state when a task has reached a terminal
// status (completed/aborted). taskStore.Delete stops the job informer from emitting
// a spurious synthetic failure after the agent published success. removeDeferredEntry
// cancels any pending grace-window respawn — the terminal event is skipped by the
// status filter in parseAndFilter BEFORE reaching the terminal-phase gate that would
// otherwise clear the entry, so without this a deferred entry created during the grace
// window fires ~300s later and respawns a job for an already-done task (the "path C"
// respawn observed on dev 2026-07-13 for probe 095c58d7).
func (h *taskEventHandler) cleanupTerminalTask(ctx context.Context, task lib.Task) {
	status := task.Frontmatter.Status()
	if !IsTerminalStatus(status) {
		return
	}
	// Guard against stale terminal events from an earlier job cycle. A terminal
	// event whose current_job differs from the in-store task's means the task was
	// re-dispatched and re-spawned under a DIFFERENT job since the event was
	// emitted (respawned-second-success race, observed prod 2026-09-03 on task
	// 893c33b9). Evicting here drops the only store entry the new job's success
	// path uses to publish the current_job clear, leaving current_job set forever
	// with no operator visibility. Evict only when the store entry tracks the
	// same job as the terminal event — or no job at all (defensive). A stale
	// entry kept here is cleaned when the tracked job reaches terminal via
	// HandleJob, the same mechanism the success path already relies on.
	if h.staleEventForTask(task) {
		glog.V(3).Infof(
			"task %s %s: stale terminal event (store current_job=%s, event current_job=%s) — keeping store entry",
			task.TaskIdentifier, status, h.storedCurrentJob(task), task.Frontmatter.CurrentJob(),
		)
		return
	}
	// Release after the stale-event guard: releasing before it would drop the
	// claim of a job that is still running under a newer current_job.
	h.ReleaseTaskClaim(ctx, task.TaskIdentifier)
	h.taskStore.Delete(task.TaskIdentifier)
	h.removeDeferredEntry(task.TaskIdentifier)
	h.clearRedriveStreak(ctx, task.TaskIdentifier)
	glog.V(3).
		Infof("task %s %s: cleared task store + deferred respawn", task.TaskIdentifier, status)
}

func (h *taskEventHandler) ConsumeMessage(ctx context.Context, msg *sarama.ConsumerMessage) error {
	task, config, skip, err := h.parseAndFilter(ctx, msg)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}
	// A cold pod resumes its consumer from the last committed offset, so the first
	// events it processes are a BACKLOG — snapshots of tasks as they looked when
	// the event was produced, possibly minutes ago and possibly already handled by
	// another cluster. Acting on one spawns a task on the strength of a stale
	// snapshot, and none of the guards that would refuse it can help yet: the
	// spawn path's anti-duplicate checks read the task view and the task store,
	// and on a cold pod both are empty.
	//
	// The view is the durable half — it replays the compacted topic from the
	// oldest offset — so waiting for it to be ready is waiting for the picture
	// that makes those guards meaningful. The event is held rather than dropped
	// (see view_not_ready_pending.go) and the first reconcile pass on a ready view
	// drives it through this same spawn path. The reconcile floor alone could not
	// close this: it refuses on the very condition that drops the event, so while
	// the view is not ready there is no floor at all — and a view that never
	// becomes ready left the record undriven for good.
	if h.view != nil && !h.view.Ready() {
		metrics.TaskEventsTotal.WithLabelValues("skipped_view_not_ready").Inc()
		// Remember the event so a ready view drives it without waiting for the
		// next reconcile pass. The floor would reach it too — the replay carries
		// it — but only once the replay finishes, and a view that never finishes
		// has no floor at all. Keeping the post-filter pair means the drain
		// replays exactly what this path would have spawned.
		h.rememberViewNotReady(task, config)
		glog.Infof(
			"event=event_view_not_ready task=%s: task view has not replayed yet; held until readiness",
			task.TaskIdentifier,
		)
		return nil
	}
	if h.startWorkers > 0 {
		// The consumer only queues the task: the spawn path (claim + Job create)
		// runs in a starter (RunStartWorker) outside this goroutine, so a slow
		// claim never stops the consumer reading the next event. The queue is
		// keyed by task identifier, so only the newest snapshot is kept. A spawn
		// failure is logged by the starter; the reconcile pass re-drives the task.
		h.startQueue.enqueue(task, config, nil, false)
		return nil
	}
	_, err = h.spawnIfNeeded(ctx, task, config)
	// A refusal that could not be written must not tear the executor down. The
	// consumer's error cancels every run func, so a transient publish failure
	// would restart the process for every assignee at once. The spawn is already
	// suppressed; the reconcile floor re-drives the task and retries the write,
	// exactly as it does for a view that has not replayed yet.
	var refusalErr *triggerRefusalWriteError
	if stderrors.As(err, &refusalErr) {
		glog.Warningf(
			"event=event_refusal_write_failed task=%s err=%v: reconcile will retry",
			task.TaskIdentifier, err,
		)
		metrics.TaskEventsTotal.WithLabelValues("event_refusal_write_failed").Inc()
		return nil
	}
	return h.classifySpawnError(ctx, task, msg, err)
}

// parseAndFilter unmarshals the message and applies all pre-spawn filter checks.
// Returns (task, config, true, nil) when the message should be silently skipped.
// Returns (task, config, false, nil) when the task qualifies for spawning.
// Returns (_, _, false, err) when an unexpected error occurred.
func (h *taskEventHandler) parseAndFilter(
	ctx context.Context,
	msg *sarama.ConsumerMessage,
) (lib.Task, *pkg.AgentConfiguration, bool, error) {
	task, err := decodeTaskEvent(ctx, msg.Value)
	if err != nil {
		switch {
		case stderrors.Is(err, errEmptyTaskEvent):
			glog.V(3).Infof("skip empty message at offset %d", msg.Offset)
		case stderrors.Is(err, errEmptyTaskIdentifier):
			glog.Warningf("task event at offset %d has empty TaskIdentifier, skipping", msg.Offset)
		default:
			glog.Warningf("failed to unmarshal task event at offset %d: %v", msg.Offset, err)
		}
		return lib.Task{}, nil, true, nil
	}

	h.cleanupTerminalTask(ctx, task)

	if h.skipForeignCluster(task) { // before Config resolution: not an unknown assignee
		// A pending deferred entry holds a pre-retag snapshot; it must not outlive this.
		h.removeDeferredEntry(task.TaskIdentifier)
		return lib.Task{}, nil, true, nil
	}

	// Stage filter before Config resolution, for the same reason as the
	// foreign-cluster skip above: a task for another stage is not this
	// executor's to resolve, so its assignee must not be counted as a
	// skipped_unknown_assignee. A dev-stage record whose assignee has no Config
	// on prod otherwise raised AgentUnknownAssignee on nukeprod.
	stage := task.Frontmatter.Stage()
	if result, skip := h.stageSkipResult(task, stage); skip {
		return h.skipAndEvict(task, result)
	}

	// A terminal task is never driven, even when a Config lists its status in
	// trigger.statuses — the status-side twin of the terminal-phase gate below.
	// It sits ABOVE resolveConfig, which counts a skipped_unknown_assignee: a
	// finished record with a retired assignee re-counted on every pass.
	if IsTerminalStatus(task.Frontmatter.Status()) {
		return h.skipAndEvict(task, "skipped_terminal_status")
	}

	// Resolve the per-agent Config before the status/phase checks so both filters
	// can use the per-Config trigger. Skip lookup when assignee is empty.
	config, skip, err := h.resolveConfig(ctx, task)
	if err != nil {
		return lib.Task{}, nil, false, err
	}
	if skip {
		// An unresolvable assignee must not leave an older snapshot parked.
		h.removeDeferredEntry(task.TaskIdentifier)
		return lib.Task{}, nil, true, nil
	}

	// Type filter: effective set = {cfg.TaskType} ∪ cfg.TaskTypes.
	// Skipped when the effective set is empty (agent has no task types configured).
	if mismatch := taskTypeMismatchReason(task, config); mismatch != "" {
		if err := h.resultPublisher.PublishTypeMismatchFailure(ctx, task, mismatch); err != nil {
			metrics.TaskEventsTotal.WithLabelValues("error").Inc()
			return lib.Task{}, nil, false, errors.Wrapf(
				ctx, err, "publish type mismatch failure for task %s", task.TaskIdentifier,
			)
		}
		glog.V(2).Infof("type mismatch: %s (task %s)", mismatch, task.TaskIdentifier)
		return h.skipAndEvict(task, "type_mismatch")
	}

	if !effectiveTriggerStatuses(config).Contains(task.Frontmatter.Status()) {
		glog.V(3).
			Infof("skip task %s with status %s", task.TaskIdentifier, task.Frontmatter.Status())
		// This also evicts for a stale terminal event that cleanupTerminalTask
		// deliberately kept (store current_job != event current_job). Accepted:
		// the reconcile floor re-drives a task still at in_progress within one
		// interval, so the kept store entry is recovered rather than lost.
		return h.skipAndEvict(task, "skipped_status")
	}

	phase := task.Frontmatter.Phase()
	// terminal phases must not be spawned again — operator escalation required
	if phase != nil && applyPhaseGate(task, *phase) {
		// Same stale-event guard as cleanupTerminalTask: a replayed terminal-phase
		// event for a task that was moved back to execution and re-spawned under a
		// newer Job must not release the live claim, or a peer re-claims the key and
		// runs the same task twice.
		if !h.staleEventForTask(task) {
			h.ReleaseTaskClaim(ctx, task.TaskIdentifier)
		}
		h.removeDeferredEntry(task.TaskIdentifier)
		return lib.Task{}, nil, true, nil
	}
	if phase == nil || !effectiveTriggerPhases(config).Contains(*phase) {
		glog.V(3).Infof("skip task %s with phase %v", task.TaskIdentifier, phase)
		return h.skipAndEvict(task, "skipped_phase")
	}

	if task.Frontmatter.Assignee() == "" {
		glog.V(3).Infof("skip task %s with empty assignee", task.TaskIdentifier)
		return h.skipAndEvict(task, "skipped_assignee")
	}

	return task, config, false, nil
}

// skipAndEvict records a filter-skip metric, drops any parked respawn for the
// task, and returns the parseAndFilter skip tuple. Every filter skip evicts:
// an event that no longer qualifies must not leave an older snapshot to spawn.
func (h *taskEventHandler) skipAndEvict(
	task lib.Task,
	result string,
) (lib.Task, *pkg.AgentConfiguration, bool, error) {
	metrics.TaskEventsTotal.WithLabelValues(result).Inc()
	h.removeDeferredEntry(task.TaskIdentifier)
	return lib.Task{}, nil, true, nil
}

// resolveConfig looks up the agent Config CR for the task's assignee.
// Returns (nil, false, nil) when assignee is empty (caller handles the empty-assignee path).
// Returns (nil, true, nil) when the assignee is unknown (ErrConfigNotFound).
// Returns (nil, false, err) on unexpected resolver errors.
func (h *taskEventHandler) resolveConfig(
	ctx context.Context,
	task lib.Task,
) (*pkg.AgentConfiguration, bool, error) {
	if task.Frontmatter.Assignee() == "" {
		return nil, false, nil
	}
	resolved, err := h.resolver.Resolve(ctx, string(task.Frontmatter.Assignee()))
	if err != nil {
		if stderrors.Is(err, pkg.ErrConfigNotFound) {
			// Not a warning: this fires once per event addressed to any other assignee, and
			// the metrics below carry the signal. V(4) so a V(3) session does not flood on it.
			glog.V(4).Infof(
				"skip task %s: unknown assignee %s",
				task.TaskIdentifier,
				task.Frontmatter.Assignee(),
			)
			metrics.TaskEventsTotal.WithLabelValues("skipped_unknown_assignee").Inc()
			metrics.SkippedUnknownAssigneeTotal.WithLabelValues(
				string(task.Frontmatter.Assignee()),
			).Inc()
			return nil, true, nil
		}
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		return nil, false, errors.Wrapf(
			ctx,
			err,
			"resolve agent config for task %s",
			task.TaskIdentifier,
		)
	}
	return &resolved, false, nil
}

// resolveConfigForReconcile resolves the agent Config for a task on the reconcile
// floor's recovery path. It uses pkg.ResolveConfigForTask — the same rule the
// zombie sweeper resolves a task's Config (and so its jobNamespace) with: the
// assignee's Config, else the Config declaring the task's task_type, narrowed by
// previous_assignee when several declare it.
//
// It exists separately from resolveConfig because resolveConfig is also called by
// parseAndFilter — the Kafka consumer path. That path must NOT gain this fallback:
// an ambiguous declared type would return an error out of ConsumeMessage and tear
// the consumer loop down with the offset unmarked, wedging on redelivery. Only
// reconcileTask calls this function.
//
// Returns (nil, true, nil) when neither the assignee nor the declared task_type
// resolves to a Config: the task carries no routing information this executor can
// use. The skip is attributed to the existing skipped_unknown_assignee label on
// TaskEventsTotal; SkippedUnknownAssigneeTotal is incremented only when an
// assignee was named, because that counter is keyed on a routing value.
// ErrConfigAmbiguous and any other error are returned unchanged so the caller can
// log them with the task in hand.
func (h *taskEventHandler) resolveConfigForReconcile(
	ctx context.Context,
	task lib.Task,
) (*pkg.AgentConfiguration, bool, error) {
	config, ok, err := pkg.ResolveConfigForTask(ctx, h.resolver, task)
	if err != nil {
		return nil, false, err
	}
	if ok {
		return &config, false, nil
	}
	// No Config matched. A task with neither an assignee nor a declared
	// task_type carries no routing information at all: the old assignee-only
	// resolveConfig returned (nil, false, nil) for it and the floor moved on
	// without counting a skip.
	assignee := string(task.Frontmatter.Assignee())
	taskType := task.Frontmatter.TaskType()
	if assignee == "" && taskType == "" {
		return nil, false, nil
	}
	if assignee != "" {
		// Not a warning: this fires once per event addressed to any other assignee, and
		// the metrics below carry the signal. V(4) so a V(3) session does not flood on it.
		glog.V(4).Infof(
			"skip task %s: unknown assignee %s",
			task.TaskIdentifier,
			assignee,
		)
		metrics.SkippedUnknownAssigneeTotal.WithLabelValues(assignee).Inc()
	} else {
		glog.V(2).Infof(
			"skip task %s: task_type %s resolves to no config",
			task.TaskIdentifier,
			taskType,
		)
	}
	metrics.TaskEventsTotal.WithLabelValues("skipped_unknown_assignee").Inc()
	return nil, true, nil
}

// taskTypeMismatchReason returns a non-empty reason string when the task's task_type is not in the
// agent's effective type set. Returns "" when the filter passes (match or effective set is empty).
func taskTypeMismatchReason(task lib.Task, cfg *pkg.AgentConfiguration) string {
	if cfg == nil {
		return ""
	}
	effectiveTypes := pkg.EffectiveTaskTypes(cfg.TaskType, cfg.TaskTypes)
	if len(effectiveTypes) == 0 {
		return ""
	}
	taskType := task.Frontmatter.TaskType()
	if pkg.TaskTypeInSet(string(taskType), effectiveTypes) {
		return ""
	}
	if taskType == "" {
		return fmt.Sprintf(
			"task has no task_type; agent %q accepts %v",
			cfg.Assignee,
			effectiveTypes,
		)
	}
	return fmt.Sprintf(
		"task_type %q not in effective set %v of agent %q",
		taskType, effectiveTypes, cfg.Assignee,
	)
}

// effectiveTriggerPhases returns the phase allow-list from the Config trigger,
// falling back to defaultTriggerPhases when Trigger is absent or the list is empty.
func effectiveTriggerPhases(cfg *pkg.AgentConfiguration) domain.TaskPhases {
	if cfg == nil {
		return defaultTriggerPhases
	}
	return pkg.EffectiveTriggerPhases(cfg.Trigger)
}

// effectiveTriggerStatuses returns the status allow-list from the Config trigger,
// falling back to defaultTriggerStatuses when Trigger is absent or the list is empty.
func effectiveTriggerStatuses(cfg *pkg.AgentConfiguration) domain.TaskStatuses {
	if cfg == nil || cfg.Trigger == nil || len(cfg.Trigger.Statuses) == 0 {
		return defaultTriggerStatuses
	}
	return cfg.Trigger.Statuses
}

// spawnOutcome is what the spawn funnel decided. It exists so the reconcile pass
// can tell its two refusals apart: a task retired by the consecutive-re-drive cap
// is not waiting for a slot, and reporting it as deferred reads as a healthy
// backlog. Suppressed is the zero value so an unhandled branch can never report
// a spawn.
type spawnOutcome int

const (
	spawnOutcomeSuppressed spawnOutcome = iota
	spawnOutcomeSpawned
	spawnOutcomeCapped
)

// spawned reports whether the funnel actually created a Job.
func (o spawnOutcome) spawned() bool {
	return o == spawnOutcomeSpawned
}

// spawnIfNeeded returns (spawned, err): spawned is true iff a new k8s Job was actually launched
// (i.e. the call reached SpawnJob successfully). All early-return branches (suppression, trigger
// cap, active job, terminal phase, errors) return spawned=false.
//
// The Kafka consumer's path passes no claim; a replay (deferred loop or reconcile
// drive) goes through spawnIfNeededClaimed with the epoch its snapshot was
// collected at, so an eviction landing mid-flight stops that snapshot.
func (h *taskEventHandler) spawnIfNeeded(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
) (bool, error) {
	outcome, err := h.spawnIfNeededClaimed(ctx, task, config, nil)
	return outcome.spawned(), err
}

// spawnJobError marks a failed JobSpawner.SpawnJob call so the deferred-respawn
// loop can skip that entry instead of exiting the whole process. Every other
// error from the spawn path stays fatal.
type spawnJobError struct {
	err error
}

func (e *spawnJobError) Error() string { return e.err.Error() }

func (e *spawnJobError) Unwrap() error { return e.err }

// spawnIfNeededClaimed is spawnIfNeeded with an optional removal claim. With a
// non-nil claim, both deferral stores and the final spawn decision re-check the
// task's epoch, so a removeDeferredEntry that lands after the entry was
// collected wins unless it arrives after the final claim check: the remaining
// window is the duration of the SpawnJob call, which deliberately runs outside
// deferredMu (an eviction blocked behind an in-flight create could not stop that
// Job anyway). That window is accepted: the next reconcile pass's foreign read
// only stops the task being re-parked, it does not remove a Job already created.
func (h *taskEventHandler) spawnIfNeededClaimed(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
	claim *deferredClaim,
) (spawnOutcome, error) {
	// Not this instance's task — see skipForeignVaultTask.
	if h.skipForeignVaultTask(task) {
		return spawnOutcomeSuppressed, nil
	}

	// A Config whose target namespace is unusable is left untouched for a human:
	// no claim, no frontmatter write, no Job.
	if h.rejectInvalidJobNamespace(ctx, task, config) {
		return spawnOutcomeSuppressed, nil
	}

	// The two frontmatter liveness gates, in order: current_job first (a prior
	// spawn notification was written to the task file), then the trading run's
	// run_claim (the run has started but not yet published). See run_claim_gate.go.
	if suppress, err := h.suppressForActiveRun(ctx, task, config, claim); err != nil || suppress {
		return spawnOutcomeSuppressed, err
	}

	// Held across the cap check AND the SpawnJob call below, so no other goroutine
	// can observe a stale Job count in between. Taken unconditionally (for any
	// resolved config, capped or not) because three goroutines reach spawnIfNeeded
	// — the Kafka consumer, the deferred-respawn loop, and the reconcile loop
	// (spec 005) — and for an UNCAPPED assignee they must still serialize
	// count-then-spawn so two of them cannot both read IsJobActive=false before
	// either creates the Job and double-spawn the same task. Spawns are rare
	// against Job runtimes measured in minutes, so the per-assignee serialization
	// costs nothing measurable. config is nil only for tasks that never reach this
	// code (empty assignee is filtered upstream); the nil guard stays defensive.
	if config != nil {
		defer h.lockAssigneeSpawn(config.Assignee)()
	}

	active, err := h.isJobActive(ctx, task, config)
	if err != nil {
		// A refused identity is not a transient read failure: the reconcile floor
		// re-drives this task once the credential or grant is restored, so
		// suppressing here is the deferral. Returning the error would exit
		// ConsumeMessage and restart the executor for every assignee at once.
		if h.handleJobLookupDenied(err) {
			return spawnOutcomeSuppressed, nil
		}
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		return spawnOutcomeSuppressed, err
	}
	if active {
		glog.V(3).Infof("skip task %s: active job exists", task.TaskIdentifier)
		metrics.TaskEventsTotal.WithLabelValues("skipped_active_job").Inc()
		return spawnOutcomeSuppressed, nil
	}

	// Suppress inside the write-back grace, park past it — one clock, one call.
	if h.suppressOrPark(ctx, task) {
		return spawnOutcomeSuppressed, nil
	}

	// The last bound, and the only one that covers every path — see
	// maxConsecutiveRedrives.
	if h.redriveStreakCapped(ctx, task) {
		return spawnOutcomeCapped, nil
	}

	capped, err := h.deferIfNotAdmitted(ctx, task, config, claim)
	if err != nil {
		if h.handleJobLookupDenied(err) {
			return spawnOutcomeSuppressed, nil
		}
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		return spawnOutcomeSuppressed, err
	}
	if capped {
		return spawnOutcomeSuppressed, nil
	}

	// Scoped trigger budget: check only. The counter write is published by
	// recordTriggerSpawn after SpawnJob succeeds, so an infrastructure failure
	// cannot burn one of the task's attempts. A refusal writes its own reason
	// onto the record; a failed write still suppresses the spawn.
	if suppress, err := h.triggerBudgetRefusesSpawn(ctx, task); suppress {
		return spawnOutcomeSuppressed, err
	}

	// The last two refusals before the Job is created, together: the claim epoch
	// and the vault index. See finalSpawnRefusals.
	if h.finalSpawnRefusals(ctx, task, claim) {
		return spawnOutcomeSuppressed, nil
	}

	// Lease claim: taken after every existing gate and immediately before the Job
	// is created, under the per-assignee spawn lock taken above. Taken earlier it
	// would hold a lease for a task a gate skips; taken later it could not prevent
	// the duplicate it exists to prevent. Do not confuse this lease with the
	// deferred-removal claim argument of this function.
	// Marked BEFORE the claim: acquireSpawnClaim stores the fresh claim, so a
	// marker set after it would leave the window between the claim and the marker
	// wide enough for a terminal event for the previous Job to see a
	// current-looking store and release the claim just taken. Held until this
	// function returns, i.e. past storeSpawnedJob.
	h.markSpawnPending(task.TaskIdentifier)
	defer h.clearSpawnPending(task.TaskIdentifier)

	unlockClaim := h.lockClaimRelease(task.TaskIdentifier)
	acquired := h.acquireSpawnClaim(ctx, task, config)
	unlockClaim()
	if !acquired {
		return spawnOutcomeSuppressed, nil
	}

	spawned, err := h.spawnClaimedJob(ctx, task, config)
	if err != nil || !spawned {
		return spawnOutcomeSuppressed, err
	}
	return spawnOutcomeSpawned, nil
}

// spawnClaimedJob creates the Job for a task whose claim is already held, and
// records it. The caller holds the in-flight marker across this call — from
// before the claim through storeSpawnedJob — because between the claim and the
// store entry there is no Job name to compare against, so a terminal event for
// the previous Job would otherwise look current and release the claim.
func (h *taskEventHandler) spawnClaimedJob(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
) (bool, error) {
	// Generated once per spawn and threaded through the Job env and the frontmatter notification.
	sessionID := uuid.NewString()
	spawnAt := h.currentDateTime.Now().Time()
	// The Job deadline is capped by the window that admitted the task, so a task
	// with its own window is not cut off at the agent's window close.
	spawnConfig := *config
	spawnConfig.RunWindow = pkg.EffectiveRunWindow(task, config.RunWindow)
	jobName, err := h.jobSpawner.SpawnJob(ctx, task, spawnConfig, sessionID)
	if err != nil {
		metrics.TaskEventsTotal.WithLabelValues("error").Inc()
		// A claim taken for a Job that was never created must not stay held.
		// Every SpawnJob error but one precedes the Job create, and an
		// AlreadyExists answer is success; the accepted window is a lost
		// Create response, where the Job exists and this release drops its
		// claim until the lease expires. The pending marker is cleared first:
		// this is the one release that must go through.
		unlockRelease := h.lockClaimRelease(task.TaskIdentifier)
		h.clearSpawnPending(task.TaskIdentifier)
		h.releaseTaskClaimLocked(ctx, task.TaskIdentifier)
		unlockRelease()
		return false, errors.Wrapf(
			ctx,
			&spawnJobError{err: err},
			"spawn job for task %s failed",
			task.TaskIdentifier,
		)
	}

	// The Job exists from here on, so the claim may carry the marker that tells a
	// peer taking it over that this holder actually ran the task. Deliberately
	// after SpawnJob and before finishSpawn: a marker written at acquisition would
	// claim a Job that does not exist, which is the defect the guard's own
	// evidence rule exists to reject.
	h.markClaimSpawned(ctx, task)

	if err := h.finishSpawn(ctx, task, config, jobName, sessionID, spawnAt); err != nil {
		return false, err
	}
	return true, nil
}

// storeSpawnedJob records the task under the job that was actually spawned. The
// spawn notification is published to the vault asynchronously; without this the
// in-memory entry keeps the pre-spawn event's current_job (the previous job or
// none), so cleanupTerminalTask cannot tell a stale terminal event from a current
// one and evicts a task whose replacement job is still running — the
// respawned-second-success race.
//
// Clone the frontmatter: the event's task may still be held by a deferred-respawn
// entry, so mutating it in place would corrupt that entry.
func (h *taskEventHandler) storeSpawnedJob(task lib.Task, jobName string) {
	stored := task
	stored.Frontmatter = make(lib.TaskFrontmatter, len(task.Frontmatter))
	for k, v := range task.Frontmatter {
		stored.Frontmatter[k] = v
	}
	stored.Frontmatter["current_job"] = jobName
	stored.Frontmatter["job_started_at"] = h.currentDateTime.Now().
		UTC().
		Format("2006-01-02T15:04:05Z07:00")
	h.taskStore.Store(task.TaskIdentifier, stored)
}

// stampQueueEntry returns the task carrying a queued_at value, writing that
// value to the vault the first time the task is deferred behind the concurrency
// cap. queued_at is the moment the FIRST wait began: it is written once and never
// moved by a later re-deferral, so the field can be read as a queue-entry time.
//
// Four cases, in order:
//
//   - the task already carries queued_at (a re-deferred in-memory entry) — return
//     it unchanged and publish nothing.
//   - the task view already carries queued_at — return a copy carrying it. The
//     view is the authority here because a duplicate Kafka event can arrive after
//     the publish but before the controller has written the field; re-stamping
//     would move the timestamp forward.
//   - this executor already published queued_at for the task — return a copy
//     carrying that value and publish nothing. This is the case a missing task
//     file depends on: both checks above read state only a SUCCESSFUL vault write
//     updates, so for a task whose file was deleted (or whose write keeps failing)
//     neither ever becomes true and the deferral would stamp a fresh value on
//     every retry — once per concurrencyCapRetryDelay, indefinitely. Measured on
//     nukedev 2026-10-23: one update-frontmatter command per minute for a task id
//     with no file anywhere, each one a not-found at the controller.
//   - none of the above — stamp the injected clock's current UTC time, record it,
//     publish it, and return a copy carrying it.
//
// A failed publish is deliberately not retried. The returned copy still carries
// the value, so the next re-deferral sees it and publishes nothing: that wait
// reports no queue age rather than publishing a later, wrong one.
func (h *taskEventHandler) stampQueueEntry(ctx context.Context, task lib.Task) lib.Task {
	if v, ok := task.Frontmatter.String("queued_at"); ok && v != "" {
		return task
	}
	if v := h.queuedAtFromView(task.TaskIdentifier); v != "" {
		return taskWithFrontmatterValue(task, "queued_at", v)
	}
	if v := h.queuedAtStamp(task.TaskIdentifier); v != "" {
		return taskWithFrontmatterValue(task, "queued_at", v)
	}
	queuedAt := h.currentDateTime.Now().UTC().Format("2006-01-02T15:04:05Z07:00")
	h.recordQueuedAtStamp(task.TaskIdentifier, queuedAt)
	if err := h.resultPublisher.PublishQueueEntry(ctx, task, queuedAt); err != nil {
		glog.Warningf(
			"event=queued_at_publish_failed task=%s queued_at=%s err=%v",
			task.TaskIdentifier, queuedAt, err,
		)
	} else {
		glog.V(1).Infof(
			"event=queued_at_written task=%s queued_at=%s",
			task.TaskIdentifier, queuedAt,
		)
	}
	return taskWithFrontmatterValue(task, "queued_at", queuedAt)
}

// queuedAtFromView returns the queued_at the view holds for id, or "".
//
// It exists for a duplicate event that arrives after PublishQueueEntry but
// before the controller has applied the write: without this lookup that event
// would stamp a second, later timestamp. The view is already in memory, so this
// costs a map lookup on the deferral path rather than a vault read.
func (h *taskEventHandler) queuedAtFromView(id lib.TaskIdentifier) string {
	viewTask, ok := h.view.Get(id)
	if !ok {
		return ""
	}
	v, ok := viewTask.Frontmatter.String("queued_at")
	if !ok || v == "" {
		return ""
	}
	return v
}

// queuedAtStamp returns the queued_at this executor already published for id, or "".
//
// It is the fallback for a task whose write can never land. queuedAtFromView only
// knows a value the vault accepted, so a task whose file was deleted keeps
// returning "" there and would re-stamp on every deferral; the record written by
// recordQueuedAtStamp survives that, because it is executor-local.
func (h *taskEventHandler) queuedAtStamp(id lib.TaskIdentifier) string {
	h.deferredMu.Lock()
	defer h.deferredMu.Unlock()
	return h.queuedAtStamps[id]
}

// recordQueuedAtStamp remembers the queued_at published for id, so a later
// deferral reuses it instead of publishing a later, wrong one.
//
// Recorded before the publish is attempted, not after: a failed publish is
// deliberately not retried (see stampQueueEntry), and recording only on success
// would let a task whose publish keeps failing re-stamp on every deferral — the
// same unbounded loop this record exists to stop.
func (h *taskEventHandler) recordQueuedAtStamp(id lib.TaskIdentifier, value string) {
	h.deferredMu.Lock()
	defer h.deferredMu.Unlock()
	h.queuedAtStamps[id] = value
}

// admissionPriority is the tie-break that decides which waiting task gets a free
// slot when several are eligible at once.
//
// Key, in order: a task that has NEVER been attempted (no job_started_at) sorts
// ahead of every task that has; among attempted tasks the earliest queue-entry
// time wins — queued_at, the moment the first wait began, falling back to
// job_started_at for a task that ran without ever being deferred.
//
// The "never attempted first" clause is the load-bearing one. Without it the order
// is whichever order the caller happens to walk first: on the old reconcile floor
// that was vault path order, which for the trading vault is filename order, so a
// child delegated today (named 20261021-…) sorts behind every older child and is
// never admitted while any of them is still eligible. Measured on prod 2026-10-21:
// 67 eligible children against maxConcurrentJobs 1, and both admissions in a
// 20-minute window were the first two files in filename order. Those older tasks
// are the ones already given up on — maxConsecutiveRedrives retires a task after
// three spawns at an unchanged phase — so replaying them ahead of fresh work is
// exactly what starves the pipeline.
func admissionPriority(task lib.Task) time.Time {
	startedAt, err := task.Frontmatter.JobStartedAt()
	if err != nil || startedAt.IsZero() {
		return time.Time{}
	}
	if v, ok := task.Frontmatter.String("queued_at"); ok && v != "" {
		if queuedAt, parseErr := time.Parse(time.RFC3339, v); parseErr == nil {
			return queuedAt.UTC()
		}
	}
	return startedAt.UTC()
}

// ReconcileOnce runs a single reconcile pass over a point-in-time snapshot of
// the in-memory task view: it applies the eligibility filter and drives every
// eligible task owned by this executor. There are two outcomes for an eligible
// task: a parked task — one whose routing value was cleared but whose declared
// task_type resolves to a Config — gets that Config's assignee written back onto
// it (no Job is spawned; the write's TaskUpdated drives the normal spawn path),
// and every other eligible task is re-driven through the existing
// spawnIfNeeded path.
//
// The reconcile loop is the source-of-truth floor (spec 005): it derives state
// from the world — the replayed task topic and live Jobs via the spawner —
// rather than from the in-memory maps a restart wipes, so a task whose
// concurrency-cap deferral was lost across an executor restart is re-driven
// without a new Kafka event and without a current_job value. It does NOT consult
// deferredRespawns.
//
// View-side conditions degrade gracefully: a not-ready view, a snapshot with no
// task from this executor's vault, and a snapshot in which every task is
// unstamped each skip the pass with a log line and the next tick retries.
// ReconcileOnce returns nil for all of them so the loop can never tear down the
// executor via service.Run.
func (h *taskEventHandler) ReconcileOnce(ctx context.Context) error {
	// Bound the whole pass so a large view cannot hold it open indefinitely
	// (spec 005 Failure Modes: "Pass bounded by a per-pass timeout; logs
	// evaluate count so cost is visible"). The snapshot itself is in memory; the
	// deadline bounds the per-task Job lookups and spawns that follow.
	passCtx, cancel := context.WithTimeout(ctx, h.reconcilePassTimeout)
	defer cancel()

	// The accepted-pair set is published before every early return below. A view
	// that is not ready, an unstamped snapshot or a mismatched vault are
	// independent of which pairs the Configs accept, and the consumer needs the
	// second fact regardless of the first.
	if err := h.refreshConfigAccepted(passCtx); err != nil {
		glog.Warningf("event=config_accepted_refresh_failed err=%v", err)
	}

	// Every per-pass cache the candidates share; see reconcile_pass_caches.go.
	passCtx = withReconcilePassCaches(passCtx)

	if !h.view.Ready() {
		h.noteViewNotReady()
		return nil
	}
	// Readiness just arrived (or was already there): drive the events the gate
	// dropped before the snapshot pass, so a record whose event was refused is
	// spawned on its own event rather than waiting for the floor to reach it.
	h.driveViewNotReadyPending(passCtx)
	snapshot := h.view.Snapshot()
	outcome, seen := classifyVaults(snapshot, h.vaultMatcher)
	switch outcome {
	case vaultOutcomeUnstamped:
		metrics.ReconcilePassesTotal.WithLabelValues("task_vault_unstamped").Inc()
		glog.Warningf("event=task_vault_unstamped tasks=%d", len(snapshot))
		return nil
	case vaultOutcomeMismatch:
		metrics.ReconcilePassesTotal.WithLabelValues("task_vault_mismatch").Inc()
		glog.Warningf(
			"event=task_vault_mismatch task_vault=%s seen=%s",
			h.vaultMatcher.Vault(), strings.Join(seen, ","),
		)
		return nil
	}

	// Once per pass: forget successes older than the retention horizon, so the
	// record stays bounded. The horizon is the longest declared cadence, not the
	// re-run window: recentlySucceeded suppresses on this record and releases a
	// recurring task only when its cadence elapses, so pruning at the 1 h re-run
	// window would drop the record before any cadence could fire. Re-run
	// detection is unaffected — recordTaskRerun applies its own 1 h check.
	h.taskStore.PruneSucceededBefore(
		h.currentDateTime.Now().Time().Add(-successRecordRetention),
	)
	owned := h.ownedTasksNotingParkLanded(passCtx, snapshot)
	c := reconcileCounters{}
	// Two phases, deliberately. The gather below filters every task and holds
	// the eligible ones; the drive loop then admits them in admission order.
	// Spawning inside the gather loop would admit whichever task the map
	// iteration happened to yield first, so a child delegated today sorts behind
	// every older child and is never reached while any of them is still eligible.
	candidates := h.gatherCandidates(passCtx, owned, &c)
	if h.passDone(passCtx) {
		c.logAborted(len(candidates))
		return nil
	}
	sortCandidatesByAdmissionPriority(candidates)
	h.logReconcileWaiting(candidates)
	// One vault-api index read per pass that reaches the drive loop. Advisory:
	// a read failure is logged and the pass drives its candidates unchanged.
	if !h.passDone(passCtx) {
		h.checkViewDivergence(passCtx, owned)
	}
	for _, candidate := range candidates {
		if h.passDone(passCtx) {
			c.logAborted(len(candidates))
			return nil
		}
		c.add(h.driveCandidate(passCtx, candidate))
	}
	// Ghost current_job step: see ghost_current_job.go.
	h.clearGhostCurrentJobs(passCtx, owned)
	// Counted on every pass that got past the vault classification, so
	// rate(ok)==0 is a true "the backstop is not running" signal rather than an
	// absence of errors.
	metrics.ReconcilePassesTotal.WithLabelValues("ok").Inc()
	glog.Infof(
		"event=reconcile evaluated=%d re_driven=%d queued=%d deferred=%d skipped=%d capped=%d candidates=%d owned=%d task_vault=%q",
		c.evaluated,
		c.redriven,
		c.queued,
		c.deferred,
		c.skipped,
		c.capped,
		len(candidates),
		len(owned),
		h.vaultMatcher.Vault(),
	)
	return nil
}

// vaultPassOutcome is what a ready view snapshot says about task ownership.
type vaultPassOutcome int

const (
	vaultOutcomeOK vaultPassOutcome = iota
	vaultOutcomeMismatch
	vaultOutcomeUnstamped
)

// classifyVaults decides whether a ready view snapshot lets the pass run and
// returns the distinct non-empty vault slugs it saw, sorted.
//
// The mismatch and unstamped outcomes are unconditional: a view that holds
// tasks but none from this executor's vault means the deployment is
// misconfigured, and idling would look identical to a healthy quiet fleet.
func classifyVaults(tasks []lib.Task, matcher VaultMatcher) (vaultPassOutcome, []string) {
	if len(tasks) == 0 {
		return vaultOutcomeOK, nil
	}
	distinct := make(map[string]struct{}, len(tasks))
	owned := false
	for _, task := range tasks {
		if task.Vault == "" {
			continue
		}
		distinct[task.Vault] = struct{}{}
		if matcher.Accepts(task.Vault) {
			owned = true
		}
	}
	if len(distinct) == 0 {
		return vaultOutcomeUnstamped, nil
	}
	seen := make([]string, 0, len(distinct))
	for vault := range distinct {
		seen = append(seen, vault)
	}
	sort.Strings(seen)
	if !owned {
		return vaultOutcomeMismatch, seen
	}
	return vaultOutcomeOK, seen
}

// ownedTasks returns the tasks whose stamped vault this executor owns.
func ownedTasks(tasks []lib.Task, matcher VaultMatcher) []lib.Task {
	owned := make([]lib.Task, 0, len(tasks))
	for _, task := range tasks {
		if matcher.Accepts(task.Vault) {
			owned = append(owned, task)
		}
	}
	return owned
}

// passDone reports whether the reconcile pass has run out of time. It receives
// from Done rather than reading Err so the cancellation check keeps the shape the
// rest of this file uses; the pass is bounded by reconcilePassTimeout.
func (h *taskEventHandler) passDone(passCtx context.Context) bool {
	select {
	case <-passCtx.Done():
		return true
	default:
		return false
	}
}

// reconcileCounters is the per-pass tally. A struct rather than five locals so the
// gather helper, the drive loop and the abort path share it without ReconcileOnce
// growing past the funlen bound.
type reconcileCounters struct {
	evaluated, redriven, queued, deferred, skipped, capped int
}

// add folds one outcome into the tally. reconcileOutcomeCollected is never passed
// here: a collected candidate is driven in the second phase, which reports its own
// outcome.
func (c *reconcileCounters) add(outcome reconcileOutcome) {
	switch outcome {
	case reconcileOutcomeRedriven:
		c.evaluated++
		c.redriven++
	case reconcileOutcomeQueued:
		c.evaluated++
		c.queued++
	case reconcileOutcomeDeferred:
		c.evaluated++
		c.deferred++
	case reconcileOutcomeCapped:
		c.evaluated++
		c.capped++
	default:
		c.skipped++
	}
}

// logAborted records a pass cut short by its context, with the tally reached so far.
//
// candidates is the size of the gathered set, and it is the term the tally
// cannot supply: `evaluated` counts only the candidates the drive loop reached,
// so an aborted pass's `evaluated + skipped` is short of the owned set by the
// candidates it never drove. Without it the owned-set arithmetic of an aborted
// pass is unreadable, and the shortfall is indistinguishable from a cut gather —
// which is the wrong diagnosis, because the gather's own early return prints the
// same line with evaluated=0. Measured on dev 2026-10-24: trading aborted at
// `evaluated=16 skipped=436` with 465 owned, and the missing 13 were collected
// candidates nothing logged.
func (c *reconcileCounters) logAborted(candidates int) {
	metrics.ReconcilePassesTotal.WithLabelValues("aborted").Inc()
	glog.Infof(
		"event=reconcile_aborted reason=context_cancelled evaluated=%d re_driven=%d deferred=%d skipped=%d candidates=%d",
		c.evaluated,
		c.redriven,
		c.deferred,
		c.skipped,
		candidates,
	)
}

// gatherCandidates runs the pass's filter phase, returning the eligible tasks
// and tallying everything else into c. It stops early when the pass context is
// done; the caller checks passDone to tell an early stop from a complete gather.
func (h *taskEventHandler) gatherCandidates(
	passCtx context.Context,
	tasks []lib.Task,
	c *reconcileCounters,
) []reconcileCandidate {
	candidates := make([]reconcileCandidate, 0, len(tasks))
	suppressions := &indexTerminalSuppression{}
	defer suppressions.report()
	for _, task := range tasks {
		if h.passDone(passCtx) {
			return candidates
		}
		candidate, outcome := h.gatherCandidate(passCtx, task, suppressions)
		if outcome == reconcileOutcomeCollected {
			candidates = append(candidates, candidate)
			continue
		}
		// The parked-assignee restore publishes a routing value and consumes no
		// spawn budget, so it reports from here rather than competing for a slot.
		c.add(outcome)
	}
	return candidates
}

// reconcileOutcome is what one task contributed to a pass's counters.
// The three decision outcomes count as evaluated; Skipped covers an ineligible
// task or a spawn error.
//
// One deliberate difference from the pre-extraction accounting: a spawn error
// used to increment BOTH evaluated and skipped, because evaluated was incremented
// before spawnIfNeeded was called. It now counts as skipped only, so evaluated is
// lower by one per spawn error.
type reconcileOutcome int

const (
	reconcileOutcomeSkipped reconcileOutcome = iota
	reconcileOutcomeQueued
	reconcileOutcomeRedriven
	reconcileOutcomeDeferred
	reconcileOutcomeCapped
	// reconcileOutcomeCollected means the task is eligible and has been held for
	// the pass's admission-ordered drive phase; it contributes nothing to the
	// counters yet.
	reconcileOutcomeCollected
)

// reconcileCandidate is one eligible task waiting to be driven. The pass
// collects these first and sorts them before spawning anything, so admission
// follows the queue's own order rather than map iteration order.
type reconcileCandidate struct {
	task   lib.Task
	config *pkg.AgentConfiguration
	// claim is the removal epoch captured at gather time, so an eviction landing
	// between the gather and the drive invalidates the drive.
	claim deferredClaim
}

// sortCandidatesByAdmissionPriority orders the pass's candidates in place so the
// first one driven is the one that most deserves a free slot. See
// admissionPriority for the rule and the measurement behind it.
func sortCandidatesByAdmissionPriority(candidates []reconcileCandidate) {
	sort.SliceStable(candidates, func(i, j int) bool {
		return admissionPriority(candidates[i].task).Before(admissionPriority(candidates[j].task))
	})
}

// gatherCandidate applies the eligibility filter to one snapshot task,
// returning the candidate for the pass's drive phase. It owns everything that
// does not compete for a spawn slot: the filter and the parked-assignee restore.
//
// Snapshot tasks are treated as read-only. The snapshot is a shallow copy and
// its frontmatter map is shared with the view, so nothing here may write into it
// in place.
func (h *taskEventHandler) gatherCandidate(
	ctx context.Context,
	task lib.Task,
	suppressions *indexTerminalSuppression,
) (reconcileCandidate, reconcileOutcome) {
	task, config, ok, err := h.reconcileTask(ctx, task)
	if err != nil {
		glog.Warningf(
			"event=reconcile_skip task=%s reason=resolve_error task_type=%s err=%v",
			task.TaskIdentifier,
			task.Frontmatter.TaskType(),
			err,
		)
		return reconcileCandidate{}, reconcileOutcomeSkipped
	}
	if !ok {
		// Left the eligibility filter — it advanced, or it carries no routing
		// information at all (an empty assignee whose declared task_type resolves
		// to no Config). Nothing to clear here: the streak's phase key is what
		// retires a task that genuinely moved on, and a task that left the filter
		// is not spawned again either way.
		return reconcileCandidate{}, reconcileOutcomeSkipped
	}
	if h.indexGateSuppresses(ctx, task, suppressions) {
		return reconcileCandidate{}, reconcileOutcomeSkipped
	}
	// A parked task whose declared task_type resolved to a Config: restoring the
	// routing value is the whole action. The restore consumes no spawn budget, so
	// it happens here in the gather phase rather than being ordered against the
	// admission queue — a task the floor already re-drove maxConsecutiveRedrives
	// times at this phase must still get its routing value back, otherwise it
	// stays parked forever, which is exactly the re-drive-and-re-park class this
	// recovery path exists for. No Job is spawned here: the restore changes the
	// file, the controller publishes TaskUpdated for it, and that event drives the
	// normal spawn path.
	if task.Frontmatter.Assignee() == "" {
		return reconcileCandidate{}, h.restoreParkedAssignee(ctx, task, config)
	}
	candidate := reconcileCandidate{task: task, config: config}
	// Pin the removal epoch now: a retag eviction between this gather and the
	// drive must invalidate the drive rather than being lost.
	if task.TaskIdentifier != "" {
		h.deferredMu.Lock()
		candidate.claim = deferredClaim{
			id:    task.TaskIdentifier,
			epoch: h.deferredEpochs[task.TaskIdentifier],
		}
		h.deferredMu.Unlock()
	}
	return candidate, reconcileOutcomeCollected
}

// driveCandidate drives one collected candidate: the consecutive-re-drive cap and
// the spawn. ReconcileOnce calls it in admission order, so the first candidate
// that finds a free slot takes it and every later one is deferred by
// deferIfAtConcurrencyCap.
func (h *taskEventHandler) driveCandidate(
	ctx context.Context,
	candidate reconcileCandidate,
) reconcileOutcome {
	glog.Infof("event=reconcile_drive task=%s", candidate.task.TaskIdentifier)
	if h.startWorkers > 0 {
		// Hand the candidate to the start queue: the starter runs the claim with
		// its own deadline (RECONCILE_CANDIDATE_TIMEOUT), so neither the pass
		// deadline nor a slow claim stops the pass evaluating the rest of its
		// candidates. The queue coalesces by task id and carries the candidate's
		// deferredClaim epoch pin, so an evicted task cannot start under it. The
		// redrive is counted by the starter once the spawn actually happened.
		h.startQueue.enqueue(candidate.task, candidate.config, &candidate.claim, true)
		glog.Infof("event=reconcile_queued task=%s", candidate.task.TaskIdentifier)
		return reconcileOutcomeQueued
	}
	outcome, err := h.spawnIfNeededClaimed(
		ctx,
		candidate.task,
		candidate.config,
		&candidate.claim,
	)
	if err != nil {
		glog.Warningf(
			"event=reconcile_skip task=%s reason=spawn_error err=%v",
			candidate.task.TaskIdentifier,
			err,
		)
		return reconcileOutcomeSkipped
	}
	switch outcome {
	case spawnOutcomeSpawned:
		metrics.ReconcileRedrivenTotal.Inc()
		glog.Infof("event=reconcile_redrive task=%s", candidate.task.TaskIdentifier)
		return reconcileOutcomeRedriven
	case spawnOutcomeCapped:
		return reconcileOutcomeCapped
	default:
		return reconcileOutcomeDeferred
	}
}

// restoreParkedAssignee publishes the resolved configuration's assignee back onto
// a parked task and reports the outcome. See reconcileOne for why it branches
// before the consecutive-re-drive cap and why no Job is spawned here.
//
// A publish failure is a skip, not a pass failure: ReconcileOnce never returns a
// vault-side error, and the next tick retries.
func (h *taskEventHandler) restoreParkedAssignee(
	ctx context.Context,
	task lib.Task,
	config *pkg.AgentConfiguration,
) reconcileOutcome {
	if err := h.resultPublisher.PublishRestoreAssignee(ctx, task, config.Assignee); err != nil {
		glog.Warningf(
			"event=reconcile_skip task=%s reason=restore_error err=%v",
			task.TaskIdentifier,
			err,
		)
		return reconcileOutcomeSkipped
	}
	metrics.ReconcileRedrivenTotal.Inc()
	glog.Infof(
		"event=reconcile_redrive task=%s reason=restore_assignee assignee=%s",
		task.TaskIdentifier,
		config.Assignee,
	)
	return reconcileOutcomeRedriven
}

// reconcileTask applies the reconcile eligibility filter to one snapshot task.
// Returns (task, config, ok, err): ok=false when the task is not eligible (status
// not in the Config's trigger set, phase not in the Config's trigger set, stage
// mismatch, or no routing information — an empty assignee whose declared
// task_type resolves to no Config) — mirroring parseAndFilter's gates, except
// that a parked task whose declared task_type resolves IS eligible here and is
// not eligible on the Kafka path.
//
// The trigger sets come from the resolved Config via effectiveTriggerPhases /
// effectiveTriggerStatuses, NOT from the hardcoded defaults. Those helpers still
// fall back to the defaults when the Config carries no trigger, so a Config that
// omits the block behaves exactly as before; a Config that declares a narrower
// list is now honoured on this path too.
//
// This supersedes spec 005 AC 1, which wrote the default set into the criterion
// ("phase in {planning, execution, ai_review}"). That wording predates per-Config
// trigger narrowing and made the Config authoritative on the Kafka path only:
// parseAndFilter honoured trigger.phases while this floor ignored it, so a Config
// narrowing had no effect here and a task sitting at a dropped phase was re-driven
// every tick forever. Observed 2026-09-24 on the build-fix lane — narrowing its
// Config to [execution] left a `planning` fixture re-driven at ~1/min by
// `event=reconcile_redrive`, because this function gated on the default set.
// The floor's purpose (recover tasks a restart orphaned) is unaffected: an
// orphaned task is at a phase its own Config lists, so it is still re-driven.
func (h *taskEventHandler) reconcileTask(
	ctx context.Context,
	task lib.Task,
) (lib.Task, *pkg.AgentConfiguration, bool, error) {
	if h.isForeignCluster(task) {
		// Backstop for a reconcile-driven cap deferral that stored the pre-retag
		// snapshot after the Kafka retag event was already consumed.
		h.removeDeferredEntry(task.TaskIdentifier)
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateForeignCluster)
	}
	// Stage filter before Config resolution — the floor's twin of parseAndFilter's
	// placement: resolveConfigForReconcile counts a skipped_unknown_assignee, and a
	// task on another stage is not this executor's to resolve.
	if h.stageFilter && task.Frontmatter.Stage() != string(h.branch) {
		if h.pinOutsidePool(task, task.Frontmatter.Stage()) {
			h.logPinOutsidePool(task, task.Frontmatter.Stage())
			metrics.TaskEventsTotal.WithLabelValues("pin_outside_pool").Inc()
		}
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateStageMismatch)
	}
	// A terminal status is never a candidate, even when a Config lists it in
	// trigger.statuses. This keeps a finished task out of the candidate set the
	// re-drive cap is charged against, and sits ABOVE resolveConfigForReconcile
	// because that call counts a skipped_unknown_assignee — the floor's half of
	// the same defect.
	// A terminal VIEW status is refused unless the vault index reports the same
	// task non-terminal: the vault is the authority (the view is a projection),
	// so a re-armed task whose view has not replayed yet must be evaluated, not
	// refused. The gate returns the task carrying the vault's status and phase,
	// so every gate below it — and the Job's phase annotation — reads the
	// authoritative pair rather than the stale view. See
	// terminal_gate_divergence.go.
	task, terminalRefused := h.applyTerminalStatusGate(ctx, task)
	if terminalRefused {
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateTerminalStatus)
	}

	config, skip, err := h.resolveConfigForReconcile(ctx, task)
	if err != nil {
		return task, nil, false, err
	}
	if skip {
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateUnresolvedConfig)
	}
	// Type gate — the floor's twin of parseAndFilter's check. The Kafka path has
	// always refused a record whose task_type is absent or outside the Config's
	// effective set, and published the failure onto the record; this floor did
	// not, so the same record was refused there and spawned here. The Job started
	// with an empty TASK_TYPE, the agent rejected it at startup, the pod exited 1
	// in one second, and the dead Job then held the assignee's only concurrency
	// slot for the full ttlSecondsAfterFinished (1800 s by default).
	//
	// The failure is published here for the same reason the Kafka path publishes
	// it: that write clears the assignee and sets previous_assignee, which is what
	// stops the record being re-candidated on every pass. Refusing without it
	// would suppress the record forever with no record-level trace.
	if mismatch := taskTypeMismatchReason(task, config); mismatch != "" {
		if err := h.resultPublisher.PublishTypeMismatchFailure(ctx, task, mismatch); err != nil {
			metrics.TaskEventsTotal.WithLabelValues("error").Inc()
			return task, nil, false, errors.Wrapf(
				ctx, err, "publish type mismatch failure for task %s", task.TaskIdentifier,
			)
		}
		glog.V(2).Infof(
			"event=reconcile_type_mismatch task=%s reason=%q", task.TaskIdentifier, mismatch,
		)
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateTypeMismatch)
	}
	if !effectiveTriggerStatuses(config).Contains(task.Frontmatter.Status()) {
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateStatusNotTriggered)
	}
	phase := task.Frontmatter.Phase()
	if phase == nil || !effectiveTriggerPhases(config).Contains(*phase) {
		return h.refuseReconcile(task, metrics.ReconcileRefusedGatePhaseNotTriggered)
	}
	// A terminal task is never driven, even when a Config lists its phase in
	// trigger.phases. The event path already refuses these in applyPhaseGate; this
	// floor needs the same rule because the task view retains a task's body only
	// while it can still spawn, so driving a terminal task here would hand the
	// agent an empty task file instead of the task text.
	if IsTerminal(*phase) {
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateTerminalPhase)
	}
	// A parked task (empty routing value) is eligible when its declared
	// task_type resolved to a Config on this floor-only path. resolveConfig
	// returns no Config for an empty assignee, so a non-nil config here means
	// the declared type resolved. A task with neither is still ineligible.
	if task.Frontmatter.Assignee() == "" && config == nil {
		return h.refuseReconcile(task, metrics.ReconcileRefusedGateNoRouting)
	}
	h.clearReconcileRefusal(task.TaskIdentifier)
	return task, config, true, nil
}

// skipForeignVaultTask reports whether the spawn must be dropped because the
// task is not owned by this executor, recording the skip signal when it must.
//
// Ownership is a plain comparison: the task's stamped vault must equal this
// executor's TASK_VAULT. The Kafka consumer group is shared across every
// executor deployment — a task's events reach whichever instance owns the
// partition, not the instance whose vault holds the file — so without this test
// every instance drives every vault's tasks. Ownership is decided by the vault
// matcher, not by string equality, so a task stamped with a known alias of this
// executor's vault is still owned; a task with no stamped vault never is.
//
// It is the cheapest and the widest gate in spawnIfNeeded — a foreign task is
// not this instance's to spawn, whatever path delivered the event — so it runs
// first, and it is factored out only to keep spawnIfNeeded inside funlen.
func (h *taskEventHandler) skipForeignVaultTask(task lib.Task) bool {
	if h.vaultMatcher.Accepts(task.Vault) {
		return false
	}
	metrics.TaskEventsTotal.WithLabelValues("skipped_foreign_vault").Inc()
	glog.V(2).Infof(
		"skip task %s: foreign vault vault=%s task_vault=%s",
		task.TaskIdentifier, task.Vault, h.vaultMatcher.Vault(),
	)
	return true
}

// RunReconcileLoop runs one reconcile pass immediately at startup, then every
// reconcile interval until ctx is cancelled. ReconcileOnce returns nil for all
// view-side conditions, so this loop cannot crash the executor — the next tick
// just retries (spec 005 Failure Modes).
func (h *taskEventHandler) RunReconcileLoop(ctx context.Context) error {
	if err := h.ReconcileOnce(ctx); err != nil {
		glog.Errorf("event=reconcile initial pass failed: %v", err)
	}
	ticker := time.NewTicker(h.reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := h.ReconcileOnce(ctx); err != nil {
				glog.Errorf("event=reconcile tick failed: %v", err)
			}
		}
	}
}

// triggerScopeRefLen is how much of the ref is kept in a scope key. A short prefix
// is enough to distinguish commits while keeping the frontmatter value readable in
// the task file, where an operator has to be able to eyeball it.
const triggerScopeRefLen = 8

// triggerScope keys the spawn budget to the work being attempted rather than to the
// task's whole lifetime.
//
// A re-dispatch that represents real progress — a new lifecycle phase, or a new
// commit on the target repo — produces a different scope and earns a fresh budget.
// A deterministic failure retried against the same phase and the same ref keeps the
// same scope and burns the budget down. That difference is what lets the cap run by
// default instead of opt-in.
//
// Phase comes from the normalizing accessor, so a phase alias does not split a scope
// and silently hand out a second budget. ref is absent on human-authored tasks
// (it is written by the agents that clone a repo, alongside clone_url and base_ref);
// those tasks scope on phase alone, which is the correct degradation — there is no
// commit for them to make progress against.
func triggerScope(fm lib.TaskFrontmatter) string {
	var phase string
	if p := fm.Phase(); p != nil {
		phase = string(*p)
	}
	ref, _ := fm.String("ref")
	if len(ref) > triggerScopeRefLen {
		ref = ref[:triggerScopeRefLen]
	}
	return phase + ":" + ref
}

// recordTriggerSpawn publishes the counter write that charges one spawn against
// the task's scoped budget. Called only after SpawnJob succeeded.
//
// Exactly one publish per spawn in every branch. Splitting "write the scope"
// and "count the spawn" into two commands would emit two writes for one spawn
// and let them interleave with a concurrent write.
func (h *taskEventHandler) recordTriggerSpawn(ctx context.Context, task lib.Task) error {
	currentScope := triggerScope(task.Frontmatter)
	storedScope, hasScope := task.Frontmatter.String("trigger_scope")
	scopeChanged := hasScope && storedScope != currentScope

	count, useScopeWrite := triggerBudgetWrite(task.Frontmatter, scopeChanged, hasScope)
	if !useScopeWrite {
		if err := h.resultPublisher.PublishIncrementTriggerCount(ctx, task); err != nil {
			return errors.Wrapf(
				ctx, err, "publish increment trigger_count for task %s", task.TaskIdentifier,
			)
		}
		return nil
	}

	glog.V(2).Infof("task %s: trigger scope %q -> %q, trigger_count -> %d",
		task.TaskIdentifier, storedScope, currentScope, count,
	)
	if err := h.resultPublisher.PublishSetTriggerScope(ctx, task, currentScope, count); err != nil {
		return errors.Wrapf(
			ctx, err, "publish set trigger scope for task %s", task.TaskIdentifier,
		)
	}
	return nil
}

// triggerBudgetWrite decides which counter write a spawn needs. useScopeWrite
// reports whether the scope itself must be persisted alongside the count.
//
//   - scope changed: fresh budget at 1, counting the spawn about to happen.
//   - scope absent: adopt at count+1 — carry the existing attempts forward rather
//     than resetting, so the migration to this field grants nobody a free budget.
//   - scope unchanged: no scope write; the ordinary increment path applies.
func triggerBudgetWrite(
	fm lib.TaskFrontmatter,
	scopeChanged bool,
	hasScope bool,
) (int, bool) {
	switch {
	case scopeChanged:
		return 1, true
	case !hasScope:
		return fm.TriggerCount() + 1, true
	default:
		return 0, false
	}
}

// taskCluster returns the task's optional "cluster" frontmatter value, or ""
// when the task names no cluster.
func taskCluster(task lib.Task) string {
	v, _ := task.Frontmatter["cluster"].(string)
	return v
}

// isForeignCluster reports whether the task names a cluster other than the one
// this executor runs in. A task without a cluster is foreign only when the
// executor opted out of untagged tasks (RUN_UNTAGGED=false), so tasks filed
// before the field existed keep their previous routing on every other cluster.
func (h *taskEventHandler) isForeignCluster(task lib.Task) bool {
	c := taskCluster(task)
	if c == "" {
		return !h.runUntagged
	}
	return c != h.cluster
}

// skipForeignCluster logs and counts a task routed to another cluster and
// reports whether the Kafka path must skip it.
func (h *taskEventHandler) skipForeignCluster(task lib.Task) bool {
	if !h.isForeignCluster(task) {
		return false
	}
	if taskCluster(task) == "" {
		glog.V(2).
			Infof("skip task %s: untagged (executor cluster %s runs only tagged tasks)", task.TaskIdentifier, h.cluster)
		metrics.TaskEventsTotal.WithLabelValues("skipped_untagged").Inc()
		return true
	}
	glog.V(2).Infof(
		"skip task %s: foreign cluster %s (executor cluster %s)",
		task.TaskIdentifier, taskCluster(task), h.cluster,
	)
	metrics.TaskEventsTotal.WithLabelValues("skipped_foreign_cluster").Inc()
	return true
}

// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"sync"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	corev1listers "k8s.io/client-go/listers/core/v1"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
)

//counterfeiter:generate -o ../mocks/zombie_sweeper.go --fake-name FakeZombieSweeper . ZombieSweeper

// ZombieSweeper is a background goroutine that periodically classifies stuck
// tasks as zombies and emits failure events. It is the safety net for the
// informer-driven paths in JobWatcher (which handle the cases k8s notifies us
// about). The sweeper handles: pods unschedulable beyond a grace window,
// executor restart losing watch on a Job, and any deadline path the informer
// misses (Job-condition deferred indefinitely, informer cache drift).
type ZombieSweeper interface {
	// Run blocks until ctx is cancelled. Each tick (interval sourced from the
	// first non-nil ConfigSpec.ZombieSweeperIntervalSeconds across the resolver's
	// configs, else DefaultZombieSweeperIntervalSeconds) it calls SweepOnce.
	Run(ctx context.Context) error
	// SweepOnce performs a single sweep pass. Exposed for unit tests so they
	// do not have to manage tickers. Returns an error only on context
	// cancellation paths; per-task classification errors are logged.
	SweepOnce(ctx context.Context) error
}

//counterfeiter:generate -o ../mocks/success_lookup.go --fake-name FakeSuccessLookup . SuccessLookup

// SuccessLookup answers whether a task has a recorded successful Job for the
// phase its Job was spawned for, from memory and the shared success store. It
// is what the sweeper consults when a Job is already gone: a gone Job with a
// success record for this run's phase is a finished run, not a lost watch.
type SuccessLookup interface {
	// LastSuccess returns the task's latest successful Job across every phase,
	// from memory and the shared success store. A read error is returned, never
	// treated as "no success": the sweeper must not call a run lost on a failed
	// read.
	LastSuccess(ctx context.Context, task lib.Task) (SucceededJob, bool, error)
	// SpawnPhase returns the phase the task's current Job was spawned for,
	// read from trigger_scope by the handler's spawnPhase, or "" when the scope
	// was recorded for another ref (stale by one spawn).
	SpawnPhase(task lib.Task) string
}

// ZombieSweeperOption configures a ZombieSweeper.
type ZombieSweeperOption func(*zombieSweeper)

// WithZombieSweeperSuccessLookup supplies the shared success-record lookup the
// sweeper consults when a Job is already gone.
func WithZombieSweeperSuccessLookup(lookup SuccessLookup) ZombieSweeperOption {
	return func(s *zombieSweeper) { s.successLookup = lookup }
}

// NewZombieSweeper creates a ZombieSweeper. The JobWatcher is held by reference
// (not its lister) because a namespace's lister is only populated after that
// namespace's cache syncs; service.Run starts all components concurrently, so
// extracting a lister at wiring time would capture nil. SweepOnce resolves each
// task's lister from the namespace its Job lives in and skips only that task
// when the namespace's cache is not yet ready.
//
// The ConfigResolver is the spawn path's resolver: the sweeper resolves each
// task's Config through ResolveConfigForTask, so it reads the same Config — and
// the same jobNamespace — the spawn path used to create the Job. It also reads
// its tick interval from the resolver's Configs.
func NewZombieSweeper(
	jobWatcher JobWatcher,
	namespace libk8s.Namespace,
	taskStore *TaskStore,
	publisher ResultPublisher,
	resolver ConfigResolver,
	currentDateTime libtime.CurrentDateTimeGetter,
	opts ...ZombieSweeperOption,
) ZombieSweeper {
	s := &zombieSweeper{
		jobWatcher:      jobWatcher,
		namespace:       namespace,
		taskStore:       taskStore,
		publisher:       publisher,
		resolver:        resolver,
		currentDateTime: currentDateTime,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

type zombieSweeper struct {
	jobWatcher      JobWatcher
	namespace       libk8s.Namespace
	taskStore       *TaskStore
	publisher       ResultPublisher
	resolver        ConfigResolver
	currentDateTime libtime.CurrentDateTimeGetter
	successLookup   SuccessLookup

	mu             sync.Mutex
	published      map[lib.TaskIdentifier]publishedFailure
	noConfigWarned map[lib.TaskIdentifier]string
}

// publishedFailure is the last result the sweeper published for a task's Job.
// A given result is published once per Job: repeated sweeps over the same
// snapshot must not rewrite the task record every tick.
type publishedFailure struct {
	jobName string
	reason  ZombieReason
}

const (
	// podNotScheduledGraceWindow is the age threshold past which a Pending Pod
	// with PodScheduled=False is classified pod_not_scheduled. Must exceed
	// typical scheduler latency comfortably; 2 minutes is empirically generous.
	podNotScheduledGraceWindow = 2 * time.Minute

	// podNotScheduledArmWindow is how long a Pod must stay unschedulable before
	// the sweeper publishes pod_not_scheduled AHEAD of the task's deadline, so
	// the trigger cap can arm.
	//
	// It is deliberately much longer than podNotScheduledGraceWindow. The grace
	// window is only a scheduler-latency floor; the arm window must also clear
	// cluster-autoscaler scale-up, which routinely takes several minutes. Arming
	// at the grace window would classify a pod that is merely waiting for a node
	// as one that can never run: the record would take a spurious failure, lose
	// `current_job` while its Job is still active, and accrue `max_triggers: 3` —
	// three slow spawns would clear the assignee for a task that would have run.
	// Ten minutes still caps a genuinely stuck task well inside the default
	// 1800 s deadline, which is the whole point of the early path.
	podNotScheduledArmWindow = 10 * time.Minute
)

// NOTE on "no recent heartbeat" from spec DB #9 / AC #6:
// The spec predicate is `elapsed > deadline AND pod not Running AND no recent
// heartbeat`. This codebase has NO separate heartbeat channel today — the only
// liveness signal for a running job is "is a Pod currently Running?". Therefore
// "no recent heartbeat" is implemented as "no Pod in PodRunning phase observed
// for this task". If a per-job heartbeat is added later (a follow-up spec),
// this predicate gets a real check; for now `classify` treats `pod not Running`
// as covering both halves of the conjunction.

func (s *zombieSweeper) Run(ctx context.Context) error {
	// Interval is resolved once at startup. CRD changes to ZombieSweeperIntervalSeconds
	// take effect only after pod restart. Acceptable because executor pods are short-lived
	// relative to CRD reconciliation cycles.
	interval, err := s.resolveSweeperInterval(ctx)
	if err != nil {
		return errors.Wrapf(ctx, err, "resolve sweeper interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	glog.V(2).Infof("zombie sweeper started interval=%s", interval)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.SweepOnce(ctx); err != nil {
				// Per-tick failures (transient lister errors, ctx-scoped
				// failures from publisher) must NOT kill the sweeper goroutine
				// — that would tear down the executor via service.Run. Log and
				// continue.
				glog.Errorf("zombie sweeper tick: %v", err)
			}
		}
	}
}

func (s *zombieSweeper) SweepOnce(ctx context.Context) error {
	snapshot := s.taskStore.Snapshot()
	now := s.currentDateTime.Now().Time()
	s.pruneState(snapshot)
	for taskID, task := range snapshot {
		s.sweepTask(ctx, taskID, task, now)
	}
	return nil
}

// sweepTarget is what the sweeper needs about a task's Job: the namespace the
// spawn path created it in, its Config's deadline, and the elapsed time.
type sweepTarget struct {
	namespace libk8s.Namespace
	deadline  time.Duration
	elapsed   time.Duration
}

// resolveSweepTarget resolves the Config the spawn path used for the task —
// assignee, else task_type with previous_assignee — and from it the Job's
// namespace and deadline. It reports false when the task is left alone: no
// Config matches, the Config's namespace is unusable, or the Job is inside the
// grace floor. A task no Config matches must not be classified from an empty
// namespace: an unresolved namespace lists zero pods and would publish a false
// executor_watch_lost.
func (s *zombieSweeper) resolveSweepTarget(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	task lib.Task,
	jobName string,
	jobStartedAt, now time.Time,
) (sweepTarget, bool) {
	cfg, ok, err := ResolveConfigForTask(ctx, s.resolver, task)
	if err != nil {
		glog.Errorf(
			"zombie sweeper: resolve config for task %s (job %s): %v",
			taskID, jobName, err,
		)
		return sweepTarget{}, false
	}
	if !ok {
		s.warnNoConfig(taskID, jobName, task)
		return sweepTarget{}, false
	}
	deadline := time.Duration(cfg.EffectiveZombieJobTimeoutSeconds()) * time.Second
	elapsed := now.Sub(jobStartedAt)
	// A pod younger than the grace window cannot be classified unschedulable,
	// so skip the namespace resolution and the pod read for it. The floor is
	// clamped to the task's own deadline so a Config with a deadline shorter
	// than the grace window keeps its configured detection latency.
	floor := podNotScheduledGraceWindow
	if deadline < floor {
		floor = deadline
	}
	if elapsed < floor {
		return sweepTarget{}, false
	}
	namespace, err := ResolveJobNamespace(ctx, s.namespace, cfg.JobNamespace)
	if err != nil {
		glog.Errorf(
			"zombie sweeper: task %s job namespace for config %s: %v; leaving job %s alone",
			taskID, cfg.Assignee, err, jobName,
		)
		return sweepTarget{}, false
	}
	return sweepTarget{namespace: namespace, deadline: deadline, elapsed: elapsed}, true
}

// sweepTask decides whether one task is a zombie and publishes its failure.
// Extracted from SweepOnce so the per-tick loop stays legible: the decision has
// three independent gates (grace floor, classification, deadline-or-arm-window)
// and inlining them pushed the loop past the complexity limit.
func (s *zombieSweeper) sweepTask(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	task lib.Task,
	now time.Time,
) {
	jobName := task.Frontmatter.CurrentJob()
	if jobName == "" {
		// No active job recorded; nothing to sweep.
		return
	}
	jobStartedAt, err := task.Frontmatter.JobStartedAt()
	if err != nil || jobStartedAt.IsZero() {
		glog.V(3).Infof(
			"zombie sweeper: task %s job_started_at unparseable or zero; skipping",
			taskID,
		)
		return
	}
	target, ok := s.resolveSweepTarget(ctx, taskID, task, jobName, jobStartedAt, now)
	if !ok {
		return
	}
	namespace, elapsed, deadline := target.namespace, target.elapsed, target.deadline

	// A Job already waiting in the job-end queue is not lost: the workers are
	// about to handle it.
	if s.jobWatcher.IsJobEndPending(namespace, jobName) {
		return
	}

	// Read the Job before classifying. A finished Job is the normal success or
	// failure path, a running Job is left alone, and only a Job that is really
	// gone (and has no result) is "lost". A failed API read is never "lost".
	job, jobErr := s.jobWatcher.GetJob(ctx, namespace, jobName)
	if jobErr != nil && !apierrors.IsNotFound(jobErr) {
		glog.Errorf(
			"zombie sweeper: read job %s/%s for task %s: %v",
			namespace, jobName, taskID, jobErr,
		)
		return
	}
	if jobErr == nil && job != nil {
		if IsJobSucceeded(job) || IsJobFailed(job) {
			// The normal terminal path handles it: success clears the record,
			// failure publishes the Job's own reason.
			s.jobWatcher.EnqueueJobEnd(job)
			return
		}
		// Still running: leave it alone. Only the never-scheduled early arm
		// (a Pending, unschedulable pod past the arm window) still publishes
		// ahead of the deadline.
		s.sweepRunningJob(ctx, taskID, task, jobName, namespace, elapsed, deadline, now)
		return
	}

	// The Job is really gone. A gone Job whose run already has a result is a
	// finished run, not a lost watch: converge the record and do not publish.
	if !s.jobGoneAndLost(ctx, task, taskID, jobName, jobStartedAt) {
		return
	}

	lister := s.jobWatcher.PodLister(namespace)
	if lister == nil {
		glog.V(2).Infof(
			"zombie sweeper: task %s namespace %s pod lister not synced; skipping",
			taskID, namespace,
		)
		return
	}
	reason := s.classify(lister, namespace, taskID, now)
	if reason == "" {
		return
	}
	// The never-scheduled class may be published ahead of the deadline. The Job
	// controller deletes the pod one second BEFORE it stamps the Job's
	// DeadlineExceeded condition (measured on nuke dev 2026-11-04), so by the
	// deadline the pod this classification needs is already gone.
	//
	// It waits podNotScheduledArmWindow, not the classification's 2-minute grace
	// window: unschedulable is not the same as will-never-schedule, and a pod
	// waiting on cluster-autoscaler scale-up can sit Pending for several minutes
	// and then run. Arming that early would take a spurious failure, clear
	// current_job under a still-active Job, and accrue max_triggers — three slow
	// spawns would clear the assignee for a task that would have run.
	armWindow := podNotScheduledArmWindow
	if deadline < armWindow {
		armWindow = deadline
	}
	early := reason == ZombieReasonPodNotScheduled && elapsed >= armWindow
	if !early && elapsed < deadline {
		return
	}
	s.publishFailure(ctx, taskID, task, jobName, reason, elapsed)
}

// sweepRunningJob handles a Job that is still active. It leaves it alone except
// for the never-scheduled early arm, which the pod state can classify ahead of
// the deadline.
func (s *zombieSweeper) sweepRunningJob(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	task lib.Task,
	jobName string,
	namespace libk8s.Namespace,
	elapsed, deadline time.Duration,
	now time.Time,
) {
	lister := s.jobWatcher.PodLister(namespace)
	if lister == nil {
		return
	}
	reason := s.classify(lister, namespace, taskID, now)
	if reason != ZombieReasonPodNotScheduled {
		return
	}
	armWindow := podNotScheduledArmWindow
	if deadline < armWindow {
		armWindow = deadline
	}
	if elapsed < armWindow {
		return
	}
	s.publishFailure(ctx, taskID, task, jobName, reason, elapsed)
}

// jobGoneAndLost reports whether a gone Job has no result and may be classified
// as lost. A failed success-record read is logged and returns false: a failed
// read is never "lost".
func (s *zombieSweeper) jobGoneAndLost(
	ctx context.Context,
	task lib.Task,
	taskID lib.TaskIdentifier,
	jobName string,
	jobStartedAt time.Time,
) bool {
	ended, err := s.jobEndedWithResult(ctx, task, taskID, jobName, jobStartedAt)
	if err != nil {
		glog.Errorf(
			"zombie sweeper: read success record for task %s (job %s): %v",
			taskID, jobName, err,
		)
		return false
	}
	return !ended
}

// jobEndedWithResult reports whether the task's run already produced a result,
// so a gone Job must not be published as a lost watch. It checks the in-memory
// success record, the shared success record, a terminal task status, and the
// agent's own last_result_status. On a recorded success it converges the
// record: clears current_job and evicts the store entry.
func (s *zombieSweeper) jobEndedWithResult(
	ctx context.Context,
	task lib.Task,
	taskID lib.TaskIdentifier,
	jobName string,
	jobStartedAt time.Time,
) (bool, error) {
	// A success recorded for THIS run: its completion is at or after the Job's
	// start. The task snapshot's trigger_scope can be stale by one spawn, so the
	// phase is not trusted to decide this; the completion time is.
	if succeeded, ok := s.taskStore.LastSucceeded(taskID); ok &&
		!succeeded.CompletedAt.Before(jobStartedAt) {
		s.clearCurrentJob(ctx, task, taskID, jobName)
		return true, nil
	}
	if s.successLookup != nil {
		succeeded, ok, err := s.successLookup.LastSuccess(ctx, task)
		if err != nil {
			// A failed shared-store read is never "lost".
			return false, err
		}
		if ok && !succeeded.CompletedAt.Before(jobStartedAt) {
			s.clearCurrentJob(ctx, task, taskID, jobName)
			return true, nil
		}
	}
	if status, ok := task.Frontmatter.String("status"); ok &&
		(status == "completed" || status == "aborted") {
		return true, nil
	}
	// last_result_status is cleared at spawn, but a stale snapshot can still
	// carry an earlier run's value. Only trust it when the task's phase moved
	// past the phase this Job was spawned for: then the result is this run's.
	if result, ok := task.Frontmatter.String("last_result_status"); ok && result != "" &&
		s.phaseAdvanced(task) {
		s.clearCurrentJob(ctx, task, taskID, jobName)
		return true, nil
	}
	return false, nil
}

// phaseAdvanced reports whether the task's phase moved past the phase its Job
// was spawned for — the sign that the agent delivered a result for this run.
// The spawn phase comes from the handler's spawnPhase (trigger_scope), so the
// sweeper keeps no second copy of that rule. A scope recorded for another ref
// is stale by one spawn and says nothing about this run, so it returns false.
func (s *zombieSweeper) phaseAdvanced(task lib.Task) bool {
	if s.successLookup == nil {
		return false
	}
	spawnPhase := s.successLookup.SpawnPhase(task)
	if spawnPhase == "" {
		return false
	}
	return taskPhaseString(task) != spawnPhase
}

// taskPhaseString returns the task's current phase, or "" when it carries none.
func taskPhaseString(task lib.Task) string {
	if phase := task.Frontmatter.Phase(); phase != nil {
		return string(*phase)
	}
	return ""
}

// clearCurrentJob converges a task whose Job is gone but whose run succeeded.
func (s *zombieSweeper) clearCurrentJob(
	ctx context.Context,
	task lib.Task,
	taskID lib.TaskIdentifier,
	jobName string,
) {
	if err := s.publisher.PublishClearCurrentJob(ctx, task, jobName); err != nil {
		glog.Errorf(
			"zombie sweeper: clear current_job for task %s (job %s): %v",
			taskID, jobName, err,
		)
		return
	}
	s.taskStore.DeleteIfCurrentJob(taskID, jobName)
}

// publishFailure publishes a zombie failure for one task, at most once for a
// given (Job, reason). A failed publish is not marked, so the next sweep
// retries it; a successful one is, so repeated sweeps over the same snapshot do
// not rewrite the task record every tick.
func (s *zombieSweeper) publishFailure(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	task lib.Task,
	jobName string,
	reason ZombieReason,
	elapsed time.Duration,
) {
	if !s.beginPublish(taskID, jobName, reason) {
		return
	}
	// No pod: the sweeper writes no log tail, and the arm no longer needs one.
	if err := s.publisher.PublishFailure(ctx, task, jobName, reason.String(), nil); err != nil {
		s.abortPublish(taskID, jobName, reason)
		glog.Errorf(
			"zombie sweeper: publish failure for task %s (job %s reason %s): %v",
			taskID, jobName, reason, err,
		)
		return
	}
	glog.V(2).Infof(
		"zombie sweeper: published failure for task %s (job %s reason %s elapsed=%s)",
		taskID, jobName, reason, elapsed,
	)
}

// beginPublish reports whether this (task, Job, reason) has not been published
// yet, recording it as published when it has not.
func (s *zombieSweeper) beginPublish(
	taskID lib.TaskIdentifier,
	jobName string,
	reason ZombieReason,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.published == nil {
		s.published = make(map[lib.TaskIdentifier]publishedFailure)
	}
	if prev, ok := s.published[taskID]; ok && prev.jobName == jobName && prev.reason == reason {
		return false
	}
	s.published[taskID] = publishedFailure{jobName: jobName, reason: reason}
	return true
}

// abortPublish clears the published mark after a failed publish so the next
// sweep retries it.
func (s *zombieSweeper) abortPublish(
	taskID lib.TaskIdentifier,
	jobName string,
	reason ZombieReason,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, ok := s.published[taskID]; ok && prev.jobName == jobName && prev.reason == reason {
		delete(s.published, taskID)
	}
}

// warnNoConfig logs, once per Job, that no Config matches a task the sweeper
// therefore leaves alone.
func (s *zombieSweeper) warnNoConfig(
	taskID lib.TaskIdentifier,
	jobName string,
	task lib.Task,
) {
	s.mu.Lock()
	if s.noConfigWarned == nil {
		s.noConfigWarned = make(map[lib.TaskIdentifier]string)
	}
	changed := s.noConfigWarned[taskID] != jobName
	if changed {
		s.noConfigWarned[taskID] = jobName
	}
	s.mu.Unlock()
	if !changed {
		return
	}
	glog.Warningf(
		"zombie sweeper: task %s: no agent config matches assignee=%q task_type=%q; leaving job %s alone",
		taskID,
		string(task.Frontmatter.Assignee()),
		string(task.Frontmatter.TaskType()),
		jobName,
	)
}

// pruneState drops the published and no-config marks of tasks no longer in the
// store snapshot, so the maps stay bounded by the tasks the sweeper sees.
func (s *zombieSweeper) pruneState(snapshot map[lib.TaskIdentifier]lib.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for taskID := range s.published {
		if _, ok := snapshot[taskID]; !ok {
			delete(s.published, taskID)
		}
	}
	for taskID := range s.noConfigWarned {
		if _, ok := snapshot[taskID]; !ok {
			delete(s.noConfigWarned, taskID)
		}
	}
}

func (s *zombieSweeper) resolveSweeperInterval(ctx context.Context) (time.Duration, error) {
	cfgs, err := s.resolver.Configs(ctx)
	if err != nil {
		return 0, errors.Wrapf(ctx, err, "list configs")
	}
	for _, cfg := range cfgs {
		if cfg.ZombieSweeperIntervalSeconds != nil {
			return time.Duration(*cfg.ZombieSweeperIntervalSeconds) * time.Second, nil
		}
	}
	return time.Duration(agentv1.DefaultZombieSweeperIntervalSeconds) * time.Second, nil
}

// classify determines whether a past-deadline task is a zombie and which
// reason applies. Returns "" when the task is NOT a zombie (Pod still Running
// — implicit heartbeat). Inspects Pod state via the shared Pod informer's
// lister (introduced by prompt 2). Spec Failure-Mode row "k8s API rate-limit
// (429)" mandates: "Sweeper relies on informer cache (no per-cycle list)" —
// we MUST NOT issue API LIST calls here.
func (s *zombieSweeper) classify(
	lister corev1listers.PodLister,
	namespace libk8s.Namespace,
	taskID lib.TaskIdentifier,
	now time.Time,
) ZombieReason {
	selector := labels.SelectorFromSet(labels.Set{
		"agent.benjamin-borbe.de/task-id": string(taskID),
	})
	pods, err := lister.Pods(namespace.String()).List(selector)
	if err != nil {
		glog.Errorf("zombie sweeper: lister pods for task %s: %v", taskID, err)
		return ""
	}
	// Zero pods AND past-deadline AND a Job was supposed to be running →
	// executor lost the watch (Job exists in k8s but Pod GC happened, or the
	// Job never created a Pod and was restarted across executor lifetimes).
	// "No recent heartbeat" reduces to "no Pod observed" since this codebase
	// has no separate heartbeat channel.
	if len(pods) == 0 {
		return ZombieReasonExecutorWatchLost
	}
	for _, pod := range pods {
		// Healthy Running — NOT a zombie. A Running pod is the implicit
		// heartbeat in the current system (no separate heartbeat channel).
		if pod.Status.Phase == corev1.PodRunning {
			return ""
		}
		// Pending past the unschedulable grace window with PodScheduled=False.
		if pod.Status.Phase == corev1.PodPending {
			age := now.Sub(pod.CreationTimestamp.Time)
			if age > podNotScheduledGraceWindow && hasPodScheduledFalse(pod) {
				return ZombieReasonPodNotScheduled
			}
		}
	}
	// Past deadline, no Running pod, no specific Pod-state reason — fall
	// back to deadline_exceeded.
	return ZombieReasonDeadlineExceeded
}

// hasPodScheduledFalse returns true when the Pod has a PodScheduled=False
// condition (kube-scheduler could not place the pod).
func hasPodScheduledFalse(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			return true
		}
	}
	return false
}

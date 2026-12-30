// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// TaskEventsTotal counts task event processing outcomes.
var TaskEventsTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "agent_executor_task_events_total",
		Help: "Total number of task events processed.",
	},
	[]string{"result"},
)

// JobsSpawnedTotal counts successfully spawned jobs, by target namespace and
// assignee.
//
// ⚠️ The namespace label is not decoration. Without it this counter answers "how
// many Jobs spawned" and cannot answer "where", so no query can prove that a fleet
// stopped creating Jobs in its control namespace after moving them into per-domain
// sandboxes — the read is then satisfied by any spawn anywhere. The value is the
// RESOLVED namespace (`ResolveJobNamespace`), not the Config's raw field, because an
// empty `jobNamespace` means "the executor's own namespace" and labelling it "" would
// make the control-namespace spawns indistinguishable from the sandboxed ones.
//
// The assignee label is the resolved Config's `assignee`, passed through verbatim;
// it is "" when the Config's assignee is empty.
var JobsSpawnedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "agent_executor_jobs_spawned_total",
		Help: "Total number of jobs successfully spawned, by target namespace and assignee.",
	},
	[]string{"namespace", "assignee"},
)

// TaskContentTooLargeTotal counts spawns the executor refused because the task's
// TASK_CONTENT env entry would exceed the kernel's 128 KiB per-string limit
// (MAX_ARG_STRLEN). Without this counter the refusal is silent: no Job is
// created, so the fleet looks idle rather than blocked, and the task is
// re-driven forever with no evidence of why.
//
// Carries no labels, so it is registered at 0 and needs no init() seeding —
// unlike the CounterVecs there is no label combination to pre-initialise.
var TaskContentTooLargeTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Name: "agent_executor_task_content_too_large_total",
		Help: "Total number of spawns refused because the TASK_CONTENT env entry exceeded MAX_ARG_STRLEN.",
	},
)

// JobEndQueueLength is the number of finished Jobs waiting for or being handled
// by the job-end workers. A rising value is the early signal that the job-end
// handling is falling behind the rate Jobs finish.
var JobEndQueueLength = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "executor_job_end_queue_length",
	Help: "Number of finished Jobs waiting for or being handled by the job-end workers.",
})

// JobEndHandledDelaySeconds is the time from a Job's completion (or failure) to
// its handling by a job-end worker. Without this an alert cannot see a handler
// falling hours behind, because the handler stays busy and the queue keeps
// draining one event at a time.
var JobEndHandledDelaySeconds = promauto.NewHistogram(prometheus.HistogramOpts{
	Name:    "executor_job_end_handled_delay_seconds",
	Help:    "Seconds from a Job's completion (or failure) to its handling by a job-end worker.",
	Buckets: []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 14400},
})

// The closed set of outcomes a finished-Job handling pass can report.
const (
	JobEndResultSucceeded = "succeeded"
	JobEndResultFailed    = "failed"
	JobEndResultRetry     = "retry"
	JobEndResultDropped   = "dropped"
)

// JobEndHandledTotal counts finished-Job handling passes by outcome and assignee.
// A dropped pass is one that exhausted its retry budget; it is the alertable
// outcome.
//
// result is one of succeeded, failed, retry or dropped. assignee is the Job's
// `agent.benjamin-borbe.de/assignee` label value, "" when the Job carries no such
// label.
var JobEndHandledTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "executor_job_end_handled_total",
	Help: "Total number of finished-Job handling passes, by outcome and assignee.",
}, []string{"result", "assignee"})

// ReconcileRedrivenTotal counts tasks re-driven by the reconcile loop after a
// restart dropped their in-memory deferral state (spec 005).
var ReconcileRedrivenTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Name: "executor_reconcile_redriven_total",
		Help: "Total number of tasks re-driven by the reconcile loop.",
	},
)

// StartQueueLength is the number of tasks the event handler has accepted for
// start and not yet picked up by a starter. A growing value while the consumer
// keeps reading is the signature of slow claims.
var StartQueueLength = promauto.NewGauge(
	prometheus.GaugeOpts{
		Name: "executor_start_queue_length",
		Help: "Number of tasks queued for a starter.",
	},
)

// StartQueueOldestAgeSeconds is the age in seconds of the oldest task waiting
// in the start queue. It is the alert signal for a starter pool stuck on slow
// claims.
var StartQueueOldestAgeSeconds = promauto.NewGauge(
	prometheus.GaugeOpts{
		Name: "executor_start_queue_oldest_age_seconds",
		Help: "Age in seconds of the oldest task queued for a starter.",
	},
)

// RedriveCappedTotal counts spawns the executor declined because it had already
// spawned the task maxConsecutiveRedrives times in a row at an unchanged phase.
// Without this counter the cap is silent: a capped task produces no Job, so the
// burn stops and looks exactly like a healthy quiet fleet — the same failure
// shape ReconcilePassesTotal was introduced to make visible.
//
// Not reconcile-scoped, and named accordingly. The cap is enforced in
// spawnIfNeeded, which the Kafka consumer and the deferred-respawn loop pass
// through as well as the reconcile floor; on the dev fixture (2026-10-14) the
// floor initiated only two of four spawns, so a reconcile-only counter would
// have missed the loop's dominant path.
//
// Labelled by task type and phase because the unlabelled counter said only that
// something was capped: a reader of `capped=N` could not tell which kinds of
// work were stranded. The phase matters because the cap is keyed per
// (task, phase) — a record stuck at one phase is a different problem from one
// that advances and re-caps, and only the second is healthy progress.
//
// Deliberately NOT pre-initialised in init() with .Add(0). The distinct
// task_type values are whatever this executor actually spawns, resolved from
// the agent Config CRs at runtime rather than at compile time, and phase is free
// text from the task frontmatter. That is the unbounded side of the
// counter-pre-initialization rule's own boundary: pre-register bounded enums,
// use absent() in alerting for unbounded domains. Do not "fix" the omission.
var RedriveCappedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_redrive_capped_total",
		Help: "Total number of spawns skipped by the consecutive-re-drive cap, by task type and phase.",
	},
	[]string{"task_type", "phase"},
)

// The two reasons the consecutive-re-drive cap may close a record with. The
// vocabulary is closed at compile time, which is what lets
// RedriveAbortedTotal be pre-initialised.
const (
	// RedriveAbortReasonBrokenSignature means the most recent attempts all failed
	// with the same broken signature.
	RedriveAbortReasonBrokenSignature = "capped:broken-signature"
	// RedriveAbortReasonTransientExhausted means the failures were transient but
	// the bounded extension is spent.
	RedriveAbortReasonTransientExhausted = "capped:transient-retries-exhausted"
)

// RedriveAbortedTotal counts records the executor closed out because the
// consecutive-re-drive cap decided retrying would not help, labelled by abort
// reason.
//
// Unlike RedriveCappedTotal, it IS pre-initialised in init() with .Add(0) for
// both reason values. That is the bounded side of the counter-pre-initialization
// rule: this label domain is closed at compile time (two constants above), so
// every series can be registered before any abort. Its neighbour's labels —
// task_type from runtime Config CRs and free-text phase — are unbounded, which
// is why that one is deliberately left absent. Do not make the two match: the
// difference is the rule, not an oversight.
var RedriveAbortedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_redrive_aborted_total",
		Help: "Total number of records closed out by the consecutive-re-drive cap, by abort reason.",
	},
	[]string{"reason"},
)

// ReconcilePassesTotal counts reconcile pass outcomes, labelled by result. The
// failure reasons mirror ReconcileOnce's log events, and `ok` is counted on
// every pass that gets past the vault classification — so an alert can fire on a
// backstop that never succeeds. That is the exact shape of the 2026-09 outage:
// the reconcile loop logged `reconcile_list_failed` once a minute and no other
// reconcile outcome was ever recorded, for months. A failure-only counter cannot
// express it — it saturates and then looks identical to a healthy quiet fleet,
// which is why the pass is counted on both sides of the outcome.
var ReconcilePassesTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_reconcile_passes_total",
		Help: "Total number of reconcile passes by outcome (ok, aborted, view_not_ready, view_not_ready_stuck, task_vault_mismatch, task_vault_unstamped).",
	},
	[]string{"result"},
)

// ConfigAccepted is the set of (phase, task_type) pairs this executor's agent
// Config CRs currently accept, one series per pair with value 1, tagged with
// the publishing executor's task vault.
//
// It is a gauge, not a counter: it describes current state. It is the
// right-hand side of the cross-repo `unreachable-phase` join — the controller
// publishes agent_controller_open_tasks on the same three labels and subtracts
// this side with `unless on (phase, task_type)`. The label names are frozen by
// that merged rule, and the metric name carries no `_total`.
//
// Never call Reset() on it. A reset-then-set refresh leaves a window in which
// the family is empty, and under `unless` an empty right side returns every
// open record — the exact false all-records alert this metric exists to
// prevent. Removed pairs are deleted by label values instead.
var ConfigAccepted = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "executor_config_accepted",
		Help: "Accepted (phase, task_type) pairs per vault, value 1 per pair; the right-hand side of the unreachable-phase join.",
	},
	[]string{"phase", "task_type", "vault"},
)

// ConfigAcceptedRefreshTotal counts accepted-set refreshes by result. The
// result set is closed at compile time — `ok` and `read_error` — so both
// series are seeded in init(): without the seed a refresh that never ran is
// indistinguishable from one that ran and found nothing changed, and only the
// first of those is a fault. Deliberately carries no pair labels: this
// counter answers "did the refresh run", not "what did it publish".
var ConfigAcceptedRefreshTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_config_accepted_refresh_total",
		Help: "Total number of accepted-set refreshes by result (ok, read_error).",
	},
	[]string{"result"},
)

// ViewDivergenceTotal counts reconcile-pass view/vault divergence checks by
// result. The result set is closed at compile time: `ok` and `read_error`
// increment once per pass that reaches the check, `mismatch` and `absent`
// increment once per task id. An alert written against one reading is wrong
// under the other, so the unit is part of the contract. Task ids are never
// label values.
//
// A new name is required rather than reusing
// executor_reconcile_passes_total{result="task_vault_mismatch"}: that label
// describes vault-ownership classification over the in-memory snapshot, not
// a per-id file comparison, and merging the two would let a dashboard read
// one failure as the other.
var ViewDivergenceTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_view_divergence_total",
		Help: "Total number of view/vault divergence checks by result (ok, mismatch, absent, read_error).",
	},
	[]string{"result"},
)

// The eligibility gates that can refuse a spawn. The first eight are applied in
// order by reconcileTask; index_terminal runs later, at the gather stage after
// the filter has returned the task eligible, and again in the deferred-respawn
// evaluation. The vocabulary is closed at compile time, which is what lets
// ReconcileRefusedTotal be pre-initialised: every series exists before the first
// refusal, so a gate that never fires is distinguishable from a counter that was
// never wired up.
const (
	// ReconcileRefusedGateForeignCluster means the task names another cluster.
	ReconcileRefusedGateForeignCluster = "foreign_cluster"
	// ReconcileRefusedGateUnresolvedConfig means neither the assignee nor the
	// declared task_type resolved to a Config.
	ReconcileRefusedGateUnresolvedConfig = "unresolved_config"
	// ReconcileRefusedGateTerminalStatus means the task's status is terminal.
	ReconcileRefusedGateTerminalStatus = "terminal_status"
	// ReconcileRefusedGateStatusNotTriggered means the Config's trigger.statuses
	// does not list the task's status.
	ReconcileRefusedGateStatusNotTriggered = "status_not_triggered"
	// ReconcileRefusedGatePhaseNotTriggered means the Config's trigger.phases
	// does not list the task's phase.
	ReconcileRefusedGatePhaseNotTriggered = "phase_not_triggered"
	// ReconcileRefusedGateTerminalPhase means the task's phase is terminal.
	ReconcileRefusedGateTerminalPhase = "terminal_phase"
	// ReconcileRefusedGateStageMismatch means the task's stage sits outside this
	// executor's pool.
	ReconcileRefusedGateStageMismatch = "stage_mismatch"
	// ReconcileRefusedGateNoRouting means the task carries neither an assignee
	// nor a declared task_type.
	ReconcileRefusedGateNoRouting = "no_routing"
	// ReconcileRefusedGateIndexTerminal means the vault index reports the task's
	// state as terminal. It is the gather-stage gate: applied once the filter has
	// returned the task eligible, and again in the deferred-respawn evaluation. It
	// is not one of the gates reconcileTask applies.
	ReconcileRefusedGateIndexTerminal = "index_terminal"
	// ReconcileRefusedGateTypeMismatch means the task's task_type is absent or
	// outside the resolved Config's effective type set. It mirrors
	// parseAndFilter's type gate on the Kafka path, which the reconcile floor
	// did not apply — so a record with no task_type was refused there and
	// spawned here.
	ReconcileRefusedGateTypeMismatch = "type_mismatch"
	// ReconcileRefusedGateNeedsInput means the task's latest saved result is
	// needs_input and no operator re-delegation has changed it since: the task
	// waits for a person and is neither restored nor re-driven.
	ReconcileRefusedGateNeedsInput = "needs_input"
)

// ReconcileRefusedTotal counts spawn refusals by the eligibility gate that
// refused them, covering both the reconcile floor and the deferred-respawn path.
//
// Before this counter six of the then-existing eight returned silently, so a
// refused record was indistinguishable from one that was never in the candidate
// set at all. The gate label is a closed compile-time domain — never a task id,
// cluster, stage or assignee — so all ten series are pre-initialised at zero and
// a `rate(...) == 0` read on any one gate is honest rather than empty.
var ReconcileRefusedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_reconcile_refused_total",
		Help: "Total number of spawn refusals by the eligibility gate that refused them, on every spawn path that applies the gate.",
	},
	[]string{"gate"},
)

// SkippedUnknownAssigneeTotal counts tasks skipped because their assignee
// matches no agent Config CR, labelled by the unknown assignee name. The bare
// TaskEventsTotal{result="skipped_unknown_assignee"} counter says a skip
// happened but not which assignee is failing; this label makes the signal
// actionable. Observed 2026-08-26 → 2026-09-03: 12 tasks stranded 8 days with
// only the bare counter moving, invisible as a routable alert.
var SkippedUnknownAssigneeTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "agent_executor_skipped_unknown_assignee_total",
		Help: "Total number of tasks skipped because their assignee matches no agent Config CR, by assignee.",
	},
	[]string{"assignee"},
)

// DeadLetterTotal counts task events a provably unprocessable message caused to
// be recorded durably and skipped, by the source topic. It is the alertable
// half of the permanent-skip path: TaskEventsTotal{result="skipped_permanent"}
// says a skip happened, this says on which topic the poison is arriving.
var DeadLetterTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "agent_executor_dead_letter_total",
		Help: "Total number of task events recorded durably and skipped as unprocessable, by source topic.",
	},
	[]string{"topic"},
)

// ClaimTotal counts claim lease outcomes by result. The result set is closed;
// keys and task ids are never label values.
var ClaimTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_claim_total",
		Help: "Total number of claim lease outcomes by result.",
	},
	[]string{"result"},
)

// lockTotal counts task-file lock outcomes by result. The result set is closed
// and pre-initialised in init(), so every series is visible before the first
// lock activity; task ids, lock ids and keys are never label values.
var lockTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_lock_total",
		Help: "Total number of task-file lock outcomes by result.",
	},
	[]string{"result"},
)

// LockTotal returns the task-file lock outcome counter for result. Callers
// pass one of the closed result set that init() pre-initialises.
func LockTotal(result string) prometheus.Counter {
	return lockTotal.WithLabelValues(result)
}

// SpawnClaimTotal counts the spawn-claim decision, by outcome and by the stage
// that produced it. It exists because executor_claim_total answers "what did
// the lease manager do" but not "what did this spawn decide", and the two
// cannot be separated from it: a claim that was never acquired and a claim that
// was acquired and then not renewed both leave the same aggregate trace once
// the window is over.
//
// The outcome set is closed and exhaustive over the spawn path, so
// acquired + unclaimed + fail_open + mode_off equals the number of spawn
// attempts, and lapsed is the orthogonal post-spawn class. "unclaimed" and
// "fail_open" are the same failure decision under different modes: `on` blocks
// the spawn, `shadow` lets it through. That split is the whole reason this
// metric exists — without it, a fail-open spawn is indistinguishable from one
// that held a claim.
//
// No task id, claim key, assignee or cluster is ever a label value. Cluster
// arrives as the Prometheus external label.
var SpawnClaimTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_spawn_claim_total",
		Help: "Total number of spawn-claim decisions by outcome and failure stage.",
	},
	[]string{"result", "stage"},
)

// The closed spawn-claim outcome vocabulary. Each is the label value written by
// exactly one production branch; see SpawnClaimPairs for the reachable
// combinations.
const (
	// SpawnClaimResultAcquired — a claim is held and the spawn proceeds.
	SpawnClaimResultAcquired = "acquired"
	// SpawnClaimResultUnclaimed — no claim was obtained and the spawn is
	// blocked (claim mode on).
	SpawnClaimResultUnclaimed = "unclaimed"
	// SpawnClaimResultFailOpen — no claim was obtained and the spawn proceeds
	// anyway (claim mode shadow).
	SpawnClaimResultFailOpen = "fail_open"
	// SpawnClaimResultModeOff — the spawn proceeds without attempting a claim
	// at all (claim mode off).
	SpawnClaimResultModeOff = "mode_off"
	// SpawnClaimResultLapsed — a held claim was lost or its renewal failed
	// after the spawn. The "acquired and not renewed" class.
	SpawnClaimResultLapsed = "lapsed"
)

// The closed spawn-claim stage vocabulary. It mirrors the stages
// claimFailureDecision already logs, plus the two post-spawn renewal stages and
// the none value the non-failure branches carry.
const (
	SpawnClaimStageNone         = "none"
	SpawnClaimStageLeaseManager = "lease_manager"
	SpawnClaimStageClaimScheme  = "claim_scheme"
	SpawnClaimStageDeriveKey    = "derive_key"
	SpawnClaimStageTakeover     = "takeover"
	SpawnClaimStageClaim        = "claim"
	SpawnClaimStageRenew        = "renew"
	SpawnClaimStageLost         = "lost"
)

// SpawnClaimPairs is the closed, reachable (result, stage) enumeration. It is
// the seeding list: every pair is published at 0, so an absent series means the
// metric stopped being exported rather than "this has not happened yet".
//
// It is deliberately not the full cross product. acquired and mode_off can only
// carry stage none, and lapsed can only carry renew or lost, so seeding those
// combinations would publish permanently-zero series that no branch can ever
// move — which is a worse lie than an absent series, because it reads as
// evidence the branch exists.
var SpawnClaimPairs = [][2]string{
	{SpawnClaimResultAcquired, SpawnClaimStageNone},
	{SpawnClaimResultModeOff, SpawnClaimStageNone},
	{SpawnClaimResultUnclaimed, SpawnClaimStageLeaseManager},
	{SpawnClaimResultUnclaimed, SpawnClaimStageClaimScheme},
	{SpawnClaimResultUnclaimed, SpawnClaimStageDeriveKey},
	{SpawnClaimResultUnclaimed, SpawnClaimStageTakeover},
	{SpawnClaimResultUnclaimed, SpawnClaimStageClaim},
	{SpawnClaimResultFailOpen, SpawnClaimStageLeaseManager},
	{SpawnClaimResultFailOpen, SpawnClaimStageClaimScheme},
	{SpawnClaimResultFailOpen, SpawnClaimStageDeriveKey},
	{SpawnClaimResultFailOpen, SpawnClaimStageTakeover},
	{SpawnClaimResultFailOpen, SpawnClaimStageClaim},
	{SpawnClaimResultLapsed, SpawnClaimStageRenew},
	{SpawnClaimResultLapsed, SpawnClaimStageLost},
}

// CountSpawnClaim increments the spawn-claim outcome counter. It is the single
// write path, so the closed vocabulary above is the only way a series can be
// created.
func CountSpawnClaim(result string, stage string) {
	SpawnClaimTotal.WithLabelValues(result, stage).Inc()
}

// ClaimMismatchTotal counts held-claim / running-Job mismatches, one per case.
var ClaimMismatchTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Name: "executor_claim_mismatch_total",
		Help: "Total number of held-claim / running-Job mismatches.",
	},
)

// ClaimKeyFallbackTotal counts pr-review tasks whose body carried no usable
// pull-request URL, so their claim fell back to their task id.
var ClaimKeyFallbackTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "executor_claim_key_fallback_total",
	Help: "Total number of pr-review claim keys that fell back to the task-id key.",
})

// ClaimSchemeTotal counts claim-key scheme guard outcomes by result. The result
// set is closed: confirmed, bootstrapped, mismatch, unreadable. It is the
// positive evidence that the guard ran at all — a fleet with no mismatch also
// produces zero mismatches when the guard never executes, so the confirmed and
// bootstrapped series are what distinguish "checked and agreed" from "not
// checking".
var ClaimSchemeTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_claim_scheme_total",
		Help: "Total number of claim-key scheme guard outcomes by result.",
	},
	[]string{"result"},
)

// ParkedLostClaimTotal counts tasks parked at phase human_review after another
// executor took over their claim, labelled by outcome. The unset default parks,
// so an unexpected fleet-wide park must be alertable from a metric rather than
// only visible by grepping for the log line.
var ParkedLostClaimTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "executor_parked_lost_claim_total",
	Help: "Total number of tasks parked at human_review after a lost claim, by outcome.",
}, []string{"result"})

// ClaimAbsentEvictedTotal counts view entries evicted because the vault
// answered a non-retryable 404 to their claim across the whole grace window.
// The record was in the executor's Kafka view but had no task file, so it could
// never spawn, park or clear; eviction is the only terminal state available to
// it without deleting the topic key by hand.
var ClaimAbsentEvictedTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "executor_claim_absent_evicted_total",
	Help: "Total number of view entries evicted after the vault answered 404 to their claim across the grace window.",
})

// TaskRerunsTotal counts spawns of a task whose previous Job succeeded inside
// the re-run window. A re-run is a task that ran again after succeeding, which
// is what a claim regression looks like on live data.
//
// Scoped to this executor's own store: a task whose first success ran on
// another cluster is not recorded here and is not counted, so the counter
// under-reports cross-cluster re-runs. Those stay visible through
// ClaimTotal{result=~"taken_over|adopted"}. The Prometheus `cluster` external
// label distinguishes the clusters that do report.
var TaskRerunsTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "executor_task_reruns_total",
		Help: "Total number of task spawns after a success inside the re-run window.",
	},
	[]string{"task_type"},
)

// DeferredConcurrencyCapTotal counts tasks deferred because their assignee was
// already at its configured concurrency cap, labelled by that assignee. The
// bare TaskEventsTotal{result="deferred_concurrency_cap"} counter says a
// deferral happened but not which agent is queuing, so an alert on it cannot
// exclude an agent that is throttled on purpose — github-update-go-agent runs
// at maxConcurrentJobs: 1 by the owner's explicit choice, and its intended
// backpressure reads as a fault. Observed 2026-09-08: AgentQueueHigh fired on
// nukeprod for update-go alone, costing a manual silence every morning.
// Filtering the bare counter instead is not an option: it carries no assignee
// label, so an `assignee!="..."` matcher matches no series and silently
// disables the alert entirely.
//
// Deliberately NOT pre-initialised, unlike ReconcilePassesTotal. That counter
// seeds a 0 series because its alert is `rate(...) == 0` — an absent series
// would make a dead backstop look healthy. This one backs a positive threshold
// (`increase(...) > 5`), where an absent series correctly means "no deferrals"
// and silence is the right answer. The assignee domain is also dynamic — it
// comes from agent Config CRs, so it cannot be enumerated at init — and it is
// bounded by the number of those CRs, which keeps cardinality in check.
var DeferredConcurrencyCapTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "agent_executor_deferred_concurrency_cap_total",
		Help: "Total number of tasks deferred because their assignee was at its concurrency cap, by assignee.",
	},
	[]string{"assignee"},
)

// JobLookupDeniedTotal counts active-job reads the API server refused on
// authentication (401) or authorization (403), by assignee and namespace. Such
// a read is not transient: retrying cannot help until the credential or the
// grant is restored, so the caller suppresses the spawn instead of failing the
// message, and this counter is the only surface saying an assignee went quiet
// because its identity broke — the deferral itself is silent.
//
// The series is seeded at 0 by PreInitJobLookupDenied on every successful read,
// not in init(): the assignee domain comes from agent Config CRs and the
// namespace is resolved per task, so neither can be enumerated at init — the
// same constraint recorded on DeferredConcurrencyCapTotal. Without the seed,
// `increase(...[5m]) > 0` cannot be told apart from a metric nobody publishes.
// Cardinality is bounded by the Config CRs times the namespaces they dispatch to.
var JobLookupDeniedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "agent_executor_job_lookup_denied_total",
		Help: "Total number of active-job reads refused with 401/403, by assignee and namespace.",
	},
	[]string{"assignee", "namespace"},
)

// PreInitJobLookupDenied seeds JobLookupDeniedTotal at 0 for one served
// assignee/namespace pair. It is called after a successful read, so the seeded
// pairs are exactly the pairs this executor actually reads: an assignee it
// never serves gets no series, which is the truthful answer.
func PreInitJobLookupDenied(assignee, namespace string) {
	JobLookupDeniedTotal.WithLabelValues(assignee, namespace).Add(0)
}

// TaskViewSkippedTotal counts task event messages the in-memory task view
// could not decode. A skipped message never blocks readiness.
var TaskViewSkippedTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "executor_task_view_skipped_total",
	Help: "Total number of task event messages the task view could not decode.",
})

// seedWindowStartGateSeries pre-initialises the run-window start gate's only
// suppression value. Seeded for the reason the init block exists: an absent
// series makes a `rate(...) == 0` alert on the gate skip silently instead of
// firing when it stops suppressing.
func seedWindowStartGateSeries() {
	TaskEventsTotal.WithLabelValues("skipped_window_started").Add(0)
}

// seedDeferredAndRefusalOutcomes pre-initialises the closed set of deferred-respawn
// and refusal-write outcomes. Same reason as the blocks in init: an absent series
// makes a `rate(...) == 0` alert skip silently instead of firing on a fleet where
// the outcome never happened. The two refusal-write labels are the same failure
// surfaced on its two non-fatal paths — the deferred-respawn loop and the Kafka
// consumer — and neither may be allowed to look like a healthy zero.
func seedDeferredAndRefusalOutcomes() {
	TaskEventsTotal.WithLabelValues("deferred_concurrency_cap").Add(0)
	TaskEventsTotal.WithLabelValues("deferred_claim_invalidated").Add(0)
	TaskEventsTotal.WithLabelValues("deferred_respawn_spawn_failed").Add(0)
	TaskEventsTotal.WithLabelValues("deferred_respawn_refusal_write_failed").Add(0)
	TaskEventsTotal.WithLabelValues("event_refusal_write_failed").Add(0)
	TaskEventsTotal.WithLabelValues("park_refused_complete_gate").Add(0)
	TaskEventsTotal.WithLabelValues("park_released_complete_gate").Add(0)
	TaskEventsTotal.WithLabelValues("parked_complete_gate").Add(0)
	// A second start of a task while its first start is still in flight is
	// suppressed under the spawn reservation; seed its series for the same
	// reason as the rest of the closed outcome set.
	TaskEventsTotal.WithLabelValues("skipped_start_in_flight").Add(0)
	// A task waiting for a person (latest saved result needs_input) is not
	// started again; seed the series for the same closed-set reason.
	TaskEventsTotal.WithLabelValues("skipped_needs_input").Add(0)
	seedWindowStartGateSeries()
}

// initReconcileRefusedGateSeries pre-initialises the closed reconcile-refusal
// gate set: the gate vocabulary is fixed at compile time, so every gate can be
// registered before the first refusal and an absent series never masquerades as
// a healthy zero.
func initReconcileRefusedGateSeries() {
	for _, gate := range []string{
		ReconcileRefusedGateForeignCluster,
		ReconcileRefusedGateUnresolvedConfig,
		ReconcileRefusedGateTerminalStatus,
		ReconcileRefusedGateStatusNotTriggered,
		ReconcileRefusedGatePhaseNotTriggered,
		ReconcileRefusedGateTerminalPhase,
		ReconcileRefusedGateStageMismatch,
		ReconcileRefusedGateNoRouting,
		ReconcileRefusedGateIndexTerminal,
		ReconcileRefusedGateTypeMismatch,
		ReconcileRefusedGateNeedsInput,
	} {
		ReconcileRefusedTotal.WithLabelValues(gate).Add(0)
	}
}

// initViewDivergenceSeries pre-initialises the closed divergence result set:
// `rate(...) == 0` must be able to fire on a check that never ran, and an absent
// series would make the never-ran case indistinguishable from a healthy quiet
// fleet.
func initViewDivergenceSeries() {
	for _, result := range []string{"ok", "mismatch", "absent", "read_error"} {
		ViewDivergenceTotal.WithLabelValues(result).Add(0)
	}
}

// initJobEndOutcomeSeries pre-initialises the closed job-end outcome set so a
// rate() alert can see a dropped pass even before the first drop.
func initJobEndOutcomeSeries() {
	for _, result := range []string{
		JobEndResultSucceeded,
		JobEndResultFailed,
		JobEndResultRetry,
		JobEndResultDropped,
	} {
		JobEndHandledTotal.WithLabelValues(result, "unresolved").Add(0)
	}
}

func init() {
	// Both label dimensions are seeded with the fixed sentinel "unresolved". The
	// namespace and assignee vocabularies are unbounded at compile time, so seeding
	// them is not possible — but a CounterVec with no series registers no metric
	// family at all, and a counter that is absent until the first spawn is
	// indistinguishable from one that was never wired up. "unresolved" is the only
	// bounded value on each dimension, so it is the one that can be seeded honestly.
	JobsSpawnedTotal.WithLabelValues("unresolved", "unresolved").Add(0)
	TaskEventsTotal.WithLabelValues("spawned").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_status").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_phase").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_assignee").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_unknown_assignee").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_active_job").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_recent_success").Add(0)
	TaskEventsTotal.WithLabelValues("parked_succeeded").Add(0)
	TaskEventsTotal.WithLabelValues("park_republished").Add(0)
	TaskEventsTotal.WithLabelValues("park_grace_hold").Add(0)
	TaskEventsTotal.WithLabelValues("success_before_cache_sync").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_stage").Add(0)
	TaskEventsTotal.WithLabelValues("pin_outside_pool").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_foreign_cluster").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_foreign_vault").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_view_not_ready").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_untagged").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_trigger_cap").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_missing_plan").Add(0)
	TaskEventsTotal.WithLabelValues("error").Add(0)
	TaskEventsTotal.WithLabelValues("type_mismatch").Add(0)
	TaskEventsTotal.WithLabelValues("spawn_suppressed_terminal_phase").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_terminal_status").Add(0)
	TaskEventsTotal.WithLabelValues("unknown_phase").Add(0)
	TaskEventsTotal.WithLabelValues("respawn_grace_window").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_foreign_job").Add(0)
	// The claim probe's only failure value. Seeded for the reason the whole block
	// exists: this series is the sole signal that a fleet is holding spawns
	// because its claim store is unreadable, and an absent series makes a
	// `rate(...) == 0` alert on it skip silently.
	TaskEventsTotal.WithLabelValues("claim_probe_failed").Add(0)
	TaskEventsTotal.WithLabelValues("respawn_after_grace_window").Add(0)
	TaskEventsTotal.WithLabelValues("skipped_permanent").Add(0)
	seedDeferredAndRefusalOutcomes()
	// Pre-initialise every reconcile outcome so rate() sees a 0 series rather
	// than no data — an absent series makes `rate(...)==0` skip silently and the
	// "backstop never succeeds" alert never fire.
	for _, result := range []string{
		"ok",
		"aborted",
		"view_not_ready",
		"view_not_ready_stuck",
		"task_vault_mismatch",
		"task_vault_unstamped",
	} {
		ReconcilePassesTotal.WithLabelValues(result).Add(0)
	}
	initViewDivergenceSeries()
	initReconcileRefusedGateSeries()
	// Pre-initialise the closed refresh result set so `rate(...) == 0` can fire on
	// a refresh that never ran, rather than skipping silently on an absent series.
	for _, result := range []string{"ok", "read_error"} {
		ConfigAcceptedRefreshTotal.WithLabelValues(result).Add(0)
	}
	// Pre-initialise the closed abort vocabulary so both series are visible
	// before any abort. Unlike RedriveCappedTotal, whose labels are unbounded.
	for _, reason := range []string{
		RedriveAbortReasonBrokenSignature,
		RedriveAbortReasonTransientExhausted,
	} {
		RedriveAbortedTotal.WithLabelValues(reason).Add(0)
	}
	ClaimKeyFallbackTotal.Add(0)
	initJobEndOutcomeSeries()
	initClaimSchemeSeries()
	initLockResultSeries()
	for _, result := range []string{"parked", "failed"} {
		ParkedLostClaimTotal.WithLabelValues(result).Add(0)
	}
	// Pre-initialise the closed claim result set so every series is visible
	// before any claim activity.
	for _, result := range []string{
		"claimed",
		"conflict",
		"renewed",
		"recovered",
		"renew_failed",
		"claim_lost",
		"fenced",
		"taken_over",
		"takeover_too_early",
		"released",
		"already_released",
		"adopted",
		"error",
		"jobless_released",
	} {
		ClaimTotal.WithLabelValues(result).Add(0)
	}
	// Pre-initialise the closed spawn-claim enumeration, so a zero is
	// distinguishable from an absent series after a pod restart. Without this,
	// "this cluster has recorded no spawn decision" and "this build no longer
	// exports the metric" are the same reading.
	for _, pair := range SpawnClaimPairs {
		SpawnClaimTotal.WithLabelValues(pair[0], pair[1]).Add(0)
	}
}

// initLockResultSeries pre-initialises the closed task-file lock result set so
// every series is visible before any lock activity.
func initLockResultSeries() {
	for _, result := range []string{
		"taken",
		"refused",
		"failed",
		"stale_task",
		"phase_moved",
		"expired_before_start",
		"unresolved_released",
		"unresolved_dropped",
		"released",
		"release_mismatch",
		"release_pending",
		"expired",
	} {
		lockTotal.WithLabelValues(result).Add(0)
	}
}

// initClaimSchemeSeries seeds the closed claim-scheme result set, including the
// two results that mean "the guard ran and agreed". A CounterVec with no series
// registers no metric family at all, so without this a guard that had not yet
// checked would look identical to one that was never wired up.
func initClaimSchemeSeries() {
	for _, result := range []string{"confirmed", "bootstrapped", "mismatch", "unreadable"} {
		ClaimSchemeTotal.WithLabelValues(result).Add(0)
	}
}

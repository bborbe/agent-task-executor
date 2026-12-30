// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package metrics_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

var _ = Describe("Metrics", func() {
	It("registers all expected metric names in the default registry", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		names := make(map[string]bool, len(mfs))
		for _, mf := range mfs {
			names[mf.GetName()] = true
		}

		Expect(names).To(HaveKey("agent_executor_task_events_total"))
		Expect(names).To(HaveKey("agent_executor_jobs_spawned_total"))
		Expect(names).To(HaveKey("executor_reconcile_redriven_total"))
		Expect(names).To(HaveKey("executor_claim_total"))
		Expect(names).To(HaveKey("executor_claim_mismatch_total"))
		Expect(names).To(HaveKey("executor_claim_key_fallback_total"))
		Expect(names).To(HaveKey("executor_lock_total"))
	})

	It("pre-initializes all 12 lock result series at zero", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		results := []string{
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
		}
		Expect(gatherLabels(mfs, "executor_lock_total", "result")).To(ConsistOf(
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
		))
		for _, result := range results {
			Expect(testutil.ToFloat64(metrics.LockTotal(result))).To(
				Equal(float64(0)), "result=%s", result,
			)
		}
	})

	It("pre-initializes the claim-key fallback counter at zero", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		for _, mf := range mfs {
			if mf.GetName() != "executor_claim_key_fallback_total" {
				continue
			}
			Expect(mf.GetMetric()).To(HaveLen(1))
			Expect(mf.GetMetric()[0].GetCounter().GetValue()).To(Equal(float64(0)))
			return
		}
		Fail("executor_claim_key_fallback_total not registered")
	})

	It("pre-initializes all 14 claim result series", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		labels := gatherLabels(mfs, "executor_claim_total", "result")
		Expect(labels).To(ContainElements(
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
		))
	})

	It("pre-initializes all task_events_total label combinations", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		labels := gatherLabels(mfs, "agent_executor_task_events_total", "result")
		Expect(labels).To(ContainElements(
			"spawned",
			"skipped_status",
			"skipped_phase",
			"skipped_assignee",
			"skipped_unknown_assignee",
			"skipped_active_job",
			"skipped_recent_success",
			"park_republished",
			"success_before_cache_sync",
			"error",
			"type_mismatch",
			"deferred_claim_invalidated",
			"deferred_respawn_spawn_failed",
			"deferred_respawn_refusal_write_failed",
			"event_refusal_write_failed",
			"skipped_needs_input",
		))
	})

	It("AC13: pre-initializes the reconcile pass outcomes and drops the git-rest ones", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		labels := gatherLabels(mfs, "executor_reconcile_passes_total", "result")
		Expect(labels).To(ContainElements(
			"ok",
			"aborted",
			"view_not_ready",
			"task_vault_mismatch",
			"task_vault_unstamped",
		))
		Expect(labels).NotTo(ContainElement("vault_unavailable"))
		Expect(labels).NotTo(ContainElement("list_failed"))
	})

	It("exposes the concurrency-cap deferral counter labelled by assignee", func() {
		// Asserted here rather than in the registry-name spec above: a
		// CounterVec with no observed label values emits no metric family at
		// all, so the family only exists once a label value has been touched.
		metrics.DeferredConcurrencyCapTotal.WithLabelValues("test-assignee").Add(0)

		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(
			gatherLabels(mfs, "agent_executor_deferred_concurrency_cap_total", "assignee"),
		).To(ContainElement("test-assignee"))
	})

	It("pre-initialises executor_redrive_aborted_total for both abort reasons", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(
			gatherLabels(mfs, "executor_redrive_aborted_total", "reason"),
		).To(ConsistOf(
			metrics.RedriveAbortReasonBrokenSignature,
			metrics.RedriveAbortReasonTransientExhausted,
		))
	})

	It("moves only the matching abort series", func() {
		// Both reasons are pre-initialised, so ToFloat64 on the bare collector
		// panics; read the child series instead. Deltas, never absolutes: these
		// counters are process-global and never reset.
		brokenBefore := testutil.ToFloat64(
			metrics.RedriveAbortedTotal.WithLabelValues(
				metrics.RedriveAbortReasonBrokenSignature,
			),
		)
		transientBefore := testutil.ToFloat64(
			metrics.RedriveAbortedTotal.WithLabelValues(
				metrics.RedriveAbortReasonTransientExhausted,
			),
		)

		metrics.RedriveAbortedTotal.WithLabelValues(
			metrics.RedriveAbortReasonBrokenSignature,
		).Inc()

		Expect(testutil.ToFloat64(
			metrics.RedriveAbortedTotal.WithLabelValues(
				metrics.RedriveAbortReasonBrokenSignature,
			),
		)).To(Equal(brokenBefore + 1))
		Expect(testutil.ToFloat64(
			metrics.RedriveAbortedTotal.WithLabelValues(
				metrics.RedriveAbortReasonTransientExhausted,
			),
		)).To(Equal(transientBefore))
	})

	It("pre-initialises exactly the four view-divergence results at zero", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(
			gatherLabels(mfs, "executor_view_divergence_total", "result"),
		).To(ConsistOf("ok", "mismatch", "absent", "read_error"))

		// The series are pre-initialised, so ToFloat64 on the bare collector
		// panics; read each child series instead.
		for _, result := range []string{"ok", "mismatch", "absent", "read_error"} {
			Expect(testutil.ToFloat64(
				metrics.ViewDivergenceTotal.WithLabelValues(result),
			)).To(Equal(float64(0)), "result=%s", result)
		}
	})

	It("pre-initialises exactly the eleven reconcile-refusal gates at zero", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(
			gatherLabels(mfs, "executor_reconcile_refused_total", "gate"),
		).To(ConsistOf(
			"foreign_cluster",
			"unresolved_config",
			"terminal_status",
			"status_not_triggered",
			"phase_not_triggered",
			"terminal_phase",
			"stage_mismatch",
			"no_routing",
			"index_terminal",
			"type_mismatch",
			"needs_input",
		))

		// The series are pre-initialised, so ToFloat64 on the bare collector
		// panics; read each child series instead.
		for _, gate := range []string{
			metrics.ReconcileRefusedGateForeignCluster,
			metrics.ReconcileRefusedGateUnresolvedConfig,
			metrics.ReconcileRefusedGateTerminalStatus,
			metrics.ReconcileRefusedGateStatusNotTriggered,
			metrics.ReconcileRefusedGatePhaseNotTriggered,
			metrics.ReconcileRefusedGateTerminalPhase,
			metrics.ReconcileRefusedGateStageMismatch,
			metrics.ReconcileRefusedGateNoRouting,
			metrics.ReconcileRefusedGateIndexTerminal,
			metrics.ReconcileRefusedGateTypeMismatch,
			metrics.ReconcileRefusedGateNeedsInput,
		} {
			Expect(testutil.ToFloat64(
				metrics.ReconcileRefusedTotal.WithLabelValues(gate),
			)).To(Equal(float64(0)), "gate=%s", gate)
		}
	})

	It("registers executor_config_accepted with exactly the three join labels and value 1", func() {
		// The family does not exist until a series is set, so seed one and
		// remove it again — this spec owns the family shape, not the published
		// tuples (the handler fixtures own those).
		metrics.ConfigAccepted.WithLabelValues("execution", "github-update-go", "cfgtest").Set(1)
		defer metrics.ConfigAccepted.DeleteLabelValues(
			"execution", "github-update-go", "cfgtest",
		)

		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		for _, mf := range mfs {
			if mf.GetName() != "executor_config_accepted" {
				continue
			}
			Expect(mf.GetHelp()).NotTo(BeEmpty())
			Expect(mf.GetMetric()).To(HaveLen(1))

			labelNames := make([]string, 0, len(mf.GetMetric()[0].GetLabel()))
			for _, lp := range mf.GetMetric()[0].GetLabel() {
				labelNames = append(labelNames, lp.GetName())
			}
			Expect(labelNames).To(ConsistOf("phase", "task_type", "vault"))
			Expect(mf.GetMetric()[0].GetGauge().GetValue()).To(Equal(float64(1)))
			return
		}
		Fail("executor_config_accepted not registered")
	})

	It("registers no total-suffixed variant of the accepted gauge", func() {
		metrics.ConfigAccepted.WithLabelValues("execution", "github-update-go", "cfgtest").Set(1)
		metrics.ConfigAccepted.DeleteLabelValues("execution", "github-update-go", "cfgtest")

		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		names := make(map[string]bool, len(mfs))
		for _, mf := range mfs {
			names[mf.GetName()] = true
		}
		// Built by concatenation: the absence assertion must not itself
		// introduce the forbidden name into a grep of the tree.
		Expect(names).NotTo(HaveKey("executor_config_accepted" + "_total"))
	})

	It("pre-initialises both accepted-refresh results at zero", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(
			gatherLabels(mfs, "executor_config_accepted_refresh_total", "result"),
		).To(ConsistOf("ok", "read_error"))

		for _, result := range []string{"ok", "read_error"} {
			Expect(testutil.ToFloat64(
				metrics.ConfigAcceptedRefreshTotal.WithLabelValues(result),
			)).To(Equal(float64(0)), "result=%s", result)
		}
	})

	It("labels the redrive-cap counter with task_type then phase", func() {
		// The touch is required: this vec is deliberately not pre-initialised,
		// so it emits no metric family until a label pair is observed. The two
		// sentinels pin the declaration order — a swap would still be reachable
		// by every caller, but Prometheus would then report task_type="execution".
		metrics.RedriveCappedTotal.WithLabelValues("probe-type", "probe-phase").Add(0)

		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(
			gatherLabels(mfs, "executor_redrive_capped_total", "task_type"),
		).To(ContainElement("probe-type"))
		Expect(
			gatherLabels(mfs, "executor_redrive_capped_total", "phase"),
		).To(ContainElement("probe-phase"))
	})

	It("labels the spawn and job-end counters with assignee", func() {
		metrics.JobsSpawnedTotal.WithLabelValues("probe-ns", "probe-assignee").Inc()
		metrics.JobEndHandledTotal.WithLabelValues(
			metrics.JobEndResultSucceeded, "probe-assignee",
		).Inc()

		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(sampleLabelNames(mfs, "agent_executor_jobs_spawned_total", map[string]string{
			"namespace": "probe-ns",
			"assignee":  "probe-assignee",
		})).To(ConsistOf("namespace", "assignee"))

		Expect(sampleLabelNames(mfs, "executor_job_end_handled_total", map[string]string{
			"result":   metrics.JobEndResultSucceeded,
			"assignee": "probe-assignee",
		})).To(ConsistOf("result", "assignee"))

		for _, mf := range mfs {
			if mf.GetName() != "agent_executor_task_events_total" {
				continue
			}
			for _, m := range mf.GetMetric() {
				names := make([]string, 0, len(m.GetLabel()))
				for _, lp := range m.GetLabel() {
					names = append(names, lp.GetName())
				}
				Expect(names).To(ConsistOf("result"))
			}
		}
	})

	It("seeds the spawn and job-end counter families with the unresolved assignee", func() {
		mfs, err := prometheus.DefaultGatherer.Gather()
		Expect(err).NotTo(HaveOccurred())

		Expect(sampleLabelNames(mfs, "agent_executor_jobs_spawned_total", map[string]string{
			"namespace": "unresolved",
			"assignee":  "unresolved",
		})).To(ConsistOf("namespace", "assignee"))
		Expect(testutil.ToFloat64(
			metrics.JobsSpawnedTotal.WithLabelValues("unresolved", "unresolved"),
		)).To(Equal(float64(0)))

		for _, outcome := range []string{
			metrics.JobEndResultSucceeded,
			metrics.JobEndResultFailed,
			metrics.JobEndResultRetry,
			metrics.JobEndResultDropped,
		} {
			Expect(sampleLabelNames(mfs, "executor_job_end_handled_total", map[string]string{
				"result":   outcome,
				"assignee": "unresolved",
			})).To(ConsistOf("result", "assignee"), "result=%s", outcome)
			Expect(testutil.ToFloat64(
				metrics.JobEndHandledTotal.WithLabelValues(outcome, "unresolved"),
			)).To(Equal(float64(0)), "result=%s", outcome)
		}
	})
})

// sampleLabelNames returns the label names of the sample in metricName whose
// labels match every entry in want, or nil when no such sample exists.
func sampleLabelNames(
	mfs []*dto.MetricFamily,
	metricName string,
	want map[string]string,
) []string {
	for _, mf := range mfs {
		if mf.GetName() != metricName {
			continue
		}
		for _, m := range mf.GetMetric() {
			if !sampleLabelsMatch(m, want) {
				continue
			}
			names := make([]string, 0, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				names = append(names, lp.GetName())
			}
			return names
		}
	}
	return nil
}

func sampleLabelsMatch(m *dto.Metric, want map[string]string) bool {
	for name, value := range want {
		matched := false
		for _, lp := range m.GetLabel() {
			if lp.GetName() == name && lp.GetValue() == value {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func gatherLabels(mfs []*dto.MetricFamily, metricName string, labelName string) []string {
	for _, mf := range mfs {
		if mf.GetName() != metricName {
			continue
		}
		var values []string
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == labelName {
					values = append(values, lp.GetValue())
				}
			}
		}
		return values
	}
	return nil
}

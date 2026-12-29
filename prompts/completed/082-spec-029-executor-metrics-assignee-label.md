---
status: completed
spec: [029-executor-metrics-assignee-label]
summary: 'Added the assignee label to agent_executor_jobs_spawned_total (namespace, assignee) and executor_job_end_handled_total (result, assignee), updated both init() seeds to the unresolved sentinel, wired the spawn and job-end sites, added metrics/handler/job-watcher tests, and recorded the change under ## Unreleased.'
execution_id: b8b2afa1-88a4-5af2-b69e-d9b2fb913a75-exec-082-spec-029-executor-metrics-assignee-label
dark-factory-version: dev
created: "2026-12-29T03:21:07Z"
queued: "2026-12-29T03:46:31Z"
started: "2026-12-29T03:46:32Z"
completed: "2026-12-29T03:59:16Z"
branch: dark-factory/executor-metrics-assignee-label
task: b8b2afa1-88a4-5af2-b69e-d9b2fb913a75
---

# Label the executor spawn and job-end counters with the assignee

<summary>
- The executor's spawn counter now breaks down by agent type as well as by namespace.
- The executor's finished-job handling counter now breaks down by outcome and by agent type.
- A spawn is attributed to the assignee the resolved agent configuration carries.
- A finished job is attributed to the assignee label stamped on the Job; a Job with no such label is still counted under an empty assignee.
- Both counters register with the new label set before any event arrives, so alerts never see a missing series.
- The concurrency-cap deferral counter and the task-event counter are unchanged.
- Tests cover the declared label sets, the pre-registered seed series, one spawn through the handler, and every finished-job outcome including the unlabelled case.

</summary>

<objective>
Add the `assignee` label to two existing executor counters: `agent_executor_jobs_spawned_total` gets labels `namespace`, `assignee` (spawn site passes the resolved Config's `assignee`), and `executor_job_end_handled_total` gets labels `result`, `assignee` (job-end site passes the Job's `agent.benjamin-borbe.de/assignee` label, empty when absent). Update the `init()` seeds to register both families with the new label set using the sentinel assignee `unresolved`, and add tests for the label sets, the seeds, a spawn, all four job-end outcomes, and the unlabelled-Job case.
</objective>

<context>
Read `/home/node/.claude/CLAUDE.md` for the container agent's execution rules if present; this repository has no project-level `CLAUDE.md`. Read the approved spec `specs/in-progress/029-executor-metrics-assignee-label.md` in full before changing anything.

Read these files in full before changing anything:

- `pkg/metrics/metrics.go` — `JobsSpawnedTotal` (currently `[]string{"namespace"}`, line ~31), `JobEndHandledTotal` (currently `[]string{"result"}`, line ~82), the closed outcome constants `JobEndResultSucceeded`/`JobEndResultFailed`/`JobEndResultRetry`/`JobEndResultDropped` (lines ~73-78), `initJobEndOutcomeSeries` (lines ~645-654), and the `init()` block where `JobsSpawnedTotal.WithLabelValues("unresolved").Add(0)` is seeded (lines ~656-662).
- `pkg/handler/finish_spawn.go` — `finishSpawn`, line ~53: `metrics.JobsSpawnedTotal.WithLabelValues(h.spawnedNamespace(ctx, config)).Inc()`.
- `pkg/handler/spawned_namespace.go` — `spawnedNamespace(ctx, config)` returns the resolved namespace string or `"unresolved"`; the handler's namespace is `h.namespace`.
- `pkg/job_watcher.go` — the constant block near line 189 (`jobWatcherResyncPeriod`, `jobWatcherTaskIDLabel`), `runJobEndWorker` (lines ~666-706) with the three `metrics.JobEndHandledTotal.WithLabelValues(...)` increments (completed result, `JobEndResultRetry`, `JobEndResultDropped`), and `jobEndResult(job)` (lines ~708-719). `job.Labels` is a `map[string]string` (nil map reads return `""`).
- `pkg/spawner/job_spawner.go` — `const assigneeLabelKey = "agent.benjamin-borbe.de/assignee"` (line 39) and `applyAssigneeLabel` (line 593): the Job label is set at spawn only for a non-empty assignee, so an empty assignee leaves the label absent.
- `pkg/metrics/metrics_test.go` and `pkg/metrics/metrics_suite_test.go` — the Ginkgo suite (`TestMetrics`, `package metrics_test`), the existing `gatherLabels` helper, and the existing label-order spec `labels the redrive-cap counter with task_type then phase` as the style reference.
- `pkg/handler/task_event_handler_test.go` — the `package handler_test` Ginkgo suite (`TestHandler`), its `BeforeEach` (`h` is built with namespace `"dev"`, `fakeResolver`, `fakeSpawner`, `testTaskVault`), `buildMsg`, and the existing spawn specs under `Describe("ConsumeMessage", ...)` that assert `fakeSpawner.SpawnJobCallCount()`.
- `pkg/job_watcher_end_queue_test.go` — the `package pkg_test` Ginkgo file (`TestPkg` in `pkg/suite_test.go` runs it), its `finishedJob(name, namespace, taskID, at)` helper and `slowClaimReleaser`.
- `pkg/claim_releaser.go` — the `ClaimReleaser` interface: `ReleaseTaskClaim(ctx, taskID)`, `ReleaseTaskClaimAfterSuccess(ctx, taskID, phase, completedAt) error`, `ReleaseTaskLock(...) error`.
- `pkg/job_watcher.go` — `NewJobWatcher(kubeClient, namespace, configProvider, taskStore, publisher, claimReleaser, currentDateTimeGetter, opts...)`, `Run(ctx) error`, `EnqueueJobEnd(job)`, `HandleJob(ctx, job)` (note: `HandleJob` does NOT increment `JobEndHandledTotal`; only the job-end worker in `runJobEndWorker` does, so the outcome tests must run the worker pool via `Run`).

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2 / Gomega conventions
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-prometheus-metrics-guide.md` — counter pre-initialization rules
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-licensing-guide.md` — BSD header on new files

Verified facts (do not re-derive):
- `config.Assignee` is a `string` field on `pkg.AgentConfiguration`; `finishSpawn` already reads `config.Assignee` at line 32 (`h.bumpSpawnGen(config.Assignee)`), so `config` is non-nil there.
- `ResolveJobNamespace(ctx, "dev", "")` returns `"dev"` (empty `jobNamespace` means the executor's own namespace); a `jobNamespace` equal to the executor namespace is rejected and `spawnedNamespace` reports `"unresolved"`.
- `promauto.NewCounterVec(opts, []string{...})` label order is the `WithLabelValues` argument order: `WithLabelValues(a, b)` maps `a` to the first declared label, `b` to the second.
- `testutil.ToFloat64(metrics.JobsSpawnedTotal.WithLabelValues(ns, assignee))` and `testutil.ToFloat64(metrics.JobEndHandledTotal.WithLabelValues(result, assignee))` read the child series; the counters are process-global and never reset, so assert deltas (`before` captured before the action) or the seeded value 0.
- The default Prometheus registry is process-global and Ginkgo randomizes spec order within a suite: a test that increments a series with non-sentinel label values creates extra samples in the same family, so the seed spec must locate its expected samples by label values (`assignee="unresolved"`) and must not assert that the family contains exactly four samples.
- `pkg/suite_test.go` is `package pkg_test`; Ginkgo specs declared in `package pkg` internal test files (e.g. `pkg/job_end_queue_internal_test.go`) are not discovered by `TestPkg`. Put the new Ginkgo job-end specs in `package pkg_test`.
- `NewJobWatcher` seeds `watched[executorNamespace]` and `synced[executorNamespace]` to true, so a Job in the watcher's own namespace is processed immediately once a worker is running; `Run` starts the workers after `reconcileNamespaceSet`, and `EnqueueJobEnd` may be called before or after the worker starts because the queue holds the Job.
- `processJob` for a succeeded Job calls `releaseSucceededJobClaim` → `claimReleaseAllowed` (returns false when `claimReleaser == nil`, so a nil releaser yields a clean `succeeded` outcome). For a failed Job, `handleTerminal` returns nil when the failure is old or the fake publisher succeeds, so it yields a clean `failed` outcome. A succeeded Job with a `ReleaseTaskClaimAfterSuccess` error returns an error from `processJob`: within the retry window (`CompletionTime + claim.SuccessGracePeriod`, 900 s) the queue outcome is `retry`; when the `CompletionTime` is older than 900 s the outcome is `dropped` on the first pass.
- `mocks.FakeResultPublisher` exists and returns nil from every method by default.
</context>

<requirements>
1. **Change the two counter declarations in `pkg/metrics/metrics.go`.**
   - `JobsSpawnedTotal`: change the label slice from `[]string{"namespace"}` to `[]string{"namespace", "assignee"}` (that order). Update the GoDoc comment on `JobsSpawnedTotal` to describe the full label set and value sources: `namespace` is the resolved namespace from `ResolveJobNamespace`; `assignee` is the resolved Config's `assignee`, passed through verbatim and `""` when the Config's assignee is empty. Update the `Help` string to mention the assignee (e.g. `"Total number of jobs successfully spawned, by target namespace and assignee."`).
   - `JobEndHandledTotal`: change the label slice from `[]string{"result"}` to `[]string{"result", "assignee"}` (that order). Update the GoDoc comment on `JobEndHandledTotal` to describe the full label set and value sources: `result` is one of `succeeded`, `failed`, `retry`, `dropped`; `assignee` is the Job's `agent.benjamin-borbe.de/assignee` label value, `""` when the Job carries no such label. Update the `Help` string to mention the assignee (e.g. `"Total number of finished-Job handling passes, by outcome and assignee."`).
   - Do NOT touch `TaskEventsTotal`, `DeferredConcurrencyCapTotal`, or any other metric declaration.

2. **Update the `init()` seeds in `pkg/metrics/metrics.go`.**
   - In `initJobEndOutcomeSeries()`: seed each of the four `JobEndResult*` outcomes with the sentinel assignee: `JobEndHandledTotal.WithLabelValues(result, "unresolved").Add(0)`.
   - In `init()`: replace `JobsSpawnedTotal.WithLabelValues("unresolved").Add(0)` with `JobsSpawnedTotal.WithLabelValues("unresolved", "unresolved").Add(0)`. Update the comment above it to state that both label dimensions are seeded with the fixed sentinel `unresolved` (the only bounded values; the namespace and assignee vocabularies are unbounded at compile time, and a CounterVec with no series registers no metric family at all).

3. **Pass the assignee at the spawn site in `pkg/handler/finish_spawn.go`.**
   - Change line ~53 to:
     `metrics.JobsSpawnedTotal.WithLabelValues(h.spawnedNamespace(ctx, config), config.Assignee).Inc()`
   - Do not special-case an empty `config.Assignee`: `""` is a valid label value and the increment must still happen (spec Failure Modes: a Config with an empty assignee counts under `assignee=""`).

4. **Pass the Job's assignee label at the job-end site in `pkg/job_watcher.go`.**
   - Add a constant next to `jobWatcherTaskIDLabel` in the existing `const (...)` block:
     `jobWatcherAssigneeLabel = "agent.benjamin-borbe.de/assignee"`
   - Add a helper near `jobEndResult`:
     ```go
     // jobEndAssignee returns the Job's agent assignee label value, or "" when the
     // Job carries no assignee label (an older or foreign Job).
     func jobEndAssignee(job *batchv1.Job) string {
     	return job.Labels[jobWatcherAssigneeLabel]
     }
     ```
     (a nil `job.Labels` map reads as `""`, no panic).
   - In `runJobEndWorker`, pass `jobEndAssignee(job)` as the second label value at all three increments:
     - completed: `metrics.JobEndHandledTotal.WithLabelValues(result, jobEndAssignee(job)).Inc()`
     - retry: `metrics.JobEndHandledTotal.WithLabelValues(metrics.JobEndResultRetry, jobEndAssignee(job)).Inc()`
     - dropped: `metrics.JobEndHandledTotal.WithLabelValues(metrics.JobEndResultDropped, jobEndAssignee(job)).Inc()`
   - No other call site of `JobEndHandledTotal` exists; do not add new ones.

5. **Tests in `pkg/metrics/metrics_test.go` (`package metrics_test`, Ginkgo).**
   - Add a spec that increments both counters with non-sentinel values (`metrics.JobsSpawnedTotal.WithLabelValues("probe-ns", "probe-assignee").Inc()` and `metrics.JobEndHandledTotal.WithLabelValues(metrics.JobEndResultSucceeded, "probe-assignee").Inc()`), gathers `prometheus.DefaultGatherer.Gather()`, and asserts:
     - the `agent_executor_jobs_spawned_total` sample carrying `namespace="probe-ns"` and `assignee="probe-assignee"` has label-name set `ConsistOf("namespace", "assignee")`;
     - the `executor_job_end_handled_total` sample carrying `result="succeeded"` and `assignee="probe-assignee"` has label-name set `ConsistOf("result", "assignee")`;
     - every sample of `agent_executor_task_events_total` still has label-name set `ConsistOf("result")` only.
     Add a small helper that finds the family by name and the sample matching a `map[string]string` of label values, then returns its label names (from `m.GetLabel()`'s `GetName()`).
   - Add a seed spec that gathers `prometheus.DefaultGatherer.Gather()` without spawning and asserts:
     - the `agent_executor_jobs_spawned_total` family is present and contains a sample with `namespace="unresolved"` and `assignee="unresolved"` whose counter value is 0;
     - the `executor_job_end_handled_total` family contains, for each of `succeeded`, `failed`, `retry`, `dropped` (use `metrics.JobEndResult*` constants), a sample with `result=<outcome>` and `assignee="unresolved"` whose counter value is 0.
     Locate the samples by their label values; do not assert that the family has exactly four samples (the increment spec above adds a non-sentinel sample and Ginkgo order is random).
   - Use `testutil.ToFloat64` for value assertions where convenient; `prometheus.DefaultGatherer` and `dto` are already imported in this file.

6. **Test the spawn site in `pkg/handler` (`package handler_test`, Ginkgo).**
   - Add one `It` under the existing `Describe("ConsumeMessage", ...)` in `pkg/handler/task_event_handler_test.go` (or a new Ginkgo `Describe` in a new `package handler_test` file; `TestHandler` discovers both).
   - Setup: `fakeSpawner.IsJobActiveReturns(false, nil)`, `fakeSpawner.SpawnJobReturns("sentry-analyzer-job-1", nil)`, `fakeResolver.ResolveReturns(pkg.AgentConfiguration{Assignee: "sentry-analyzer-agent", Image: "my-image:latest"}, nil)`.
   - Task: `TaskIdentifier: "test-task-uuid-1234"`, frontmatter `status: in_progress`, `phase: string(domain.TaskPhaseAIReview)`, `assignee: sentry-analyzer-agent`, `stage: prod` (the handler is built with namespace `"dev"` and the empty Config `JobNamespace` resolves to `"dev"`).
   - Capture `before := testutil.ToFloat64(metrics.JobsSpawnedTotal.WithLabelValues("dev", "sentry-analyzer-agent"))`, call `err := h.ConsumeMessage(ctx, buildMsg(task))`, expect `err` nil, and expect `testutil.ToFloat64(metrics.JobsSpawnedTotal.WithLabelValues("dev", "sentry-analyzer-agent"))` to equal `before + 1`. Reading the series with the `("dev", "sentry-analyzer-agent")` argument order also pins the declaration order: a swapped declaration would put the values under the wrong label names and this read would stay at `before`.

7. **Test the job-end site in `pkg/job_watcher_end_queue_test.go` (`package pkg_test`, Ginkgo).**
   - Add a `Describe` (or new `package pkg_test` file, e.g. `pkg/job_watcher_assignee_label_test.go`) with specs for the four outcomes and the unlabelled case. Reuse `finishedJob` and `slowClaimReleaser` where possible; add a local `failingSuccessReleaser` implementing `pkg.ClaimReleaser` whose `ReleaseTaskClaim` is a no-op, `ReleaseTaskLock` returns nil, and `ReleaseTaskClaimAfterSuccess` returns an error (e.g. `errors.New("record success: store down")`).
   - Driver pattern for each case (the metric increment lives in `runJobEndWorker`, which only `Run` starts; `HandleJob` does not increment):
     - build `watcher := pkg.NewJobWatcher(fake.NewClientset(), "test-ns", pkg.NewEventHandlerConfig(), pkg.NewTaskStore(), &mocks.FakeResultPublisher{}, releaser, libtime.NewCurrentDateTime())`;
     - `ctx, cancel := context.WithCancel(context.Background())`; `defer cancel()`; `go func() { _ = watcher.Run(ctx) }()`;
     - capture `before := testutil.ToFloat64(metrics.JobEndHandledTotal.WithLabelValues(outcome, assignee))` (use `metrics.JobEndResult*` constants for `outcome`);
     - build the Job with `Namespace: "test-ns"`, a unique `Name` and `agent.benjamin-borbe.de/task-id` label, and `Labels["agent.benjamin-borbe.de/assignee"] = "build-fix-agent"` (except the unlabelled case);
     - `watcher.EnqueueJobEnd(job)`;
     - `Eventually(func() float64 { return testutil.ToFloat64(metrics.JobEndHandledTotal.WithLabelValues(outcome, assignee)) - before }, 5*time.Second, 10*time.Millisecond).Should(BeNumerically(">=", 1))`;
     - for the retry case, `cancel()` immediately after the assertion returns so the 2 s retry delay does not produce a second increment before the test ends (a `>= 1` assertion is robust to the timing).
   - Cases:
     - `succeeded`, assignee `build-fix-agent`: a Job with a true `batchv1.JobComplete` condition and `CompletionTime` 10 s ago (a `finishedJob` with the assignee label added); pass a `nil` claimReleaser so `releaseSucceededJobClaim` is a clean no-op.
     - `failed`, assignee `build-fix-agent`: a Job with a true `batchv1.JobFailed` condition (`Reason: "BackoffLimitExceeded"`, `LastTransitionTime` 10 s ago) and `CompletionTime` 10 s ago; `nil` claimReleaser is fine (the fake publisher succeeds and the failure is old enough or fresh enough to return nil either way).
     - `retry`, assignee `build-fix-agent`: a succeeded Job with `CompletionTime` 10 s ago and `failingSuccessReleaser` — `processJob` returns the release error and the deadline (completion + 900 s) is still in the future, so the queue outcome is `retry`.
     - `dropped`, assignee `build-fix-agent`: a succeeded Job with `CompletionTime` 2 hours ago and `failingSuccessReleaser` — the deadline (completion + 900 s) is already past, so the first pass's outcome is `dropped`.
     - unlabelled Job: a succeeded Job with no `agent.benjamin-borbe.de/assignee` label (and `nil` claimReleaser); assert the `executor_job_end_handled_total{result="succeeded", assignee=""}` series delta is `>= 1` and no panic occurs.
   - Use unique Job names and task IDs per case; the counters are process-global so always assert deltas.

8. Before finishing, re-run `<verification>` and walk requirements 1-7 against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `make precommit` must exit 0.
- Frozen label names and order: `namespace`, `assignee` on `agent_executor_jobs_spawned_total`; `result`, `assignee` on `executor_job_end_handled_total`.
- Frozen label sources: the resolved Config's `assignee` at the spawn site; the Job's `agent.benjamin-borbe.de/assignee` label at the job-end site.
- Existing behaviour untouched: `agent_executor_deferred_concurrency_cap_total{assignee}`, `agent_executor_task_events_total`, the job-end queue gauges (`executor_job_end_queue_length`, `executor_job_end_handled_delay_seconds`) and the claim metrics are unchanged.
- No configuration knob — the label set is fixed in code.
- Single Go module; `make precommit` runs from the repo root.
- No new E2E scenario; both label additions are covered in-process by the handler and job-watcher specs.
- Do NOT add a release tag or edit `CHANGELOG.md` or `docs/` in this prompt (the follow-up prompt does that).
- Do not hand-edit `mocks/`; `make precommit` regenerates them. No mocked interface changes in this prompt.
- Keep new code within the repo's lint budgets (`funlen` 80 lines / 50 statements, `gocognit` 20, `nestif` 4).
- The default Prometheus registry is process-global: always assert deltas for the two counters and locate seeded samples by label values, never by family length.
</constraints>

<verification>
Run `make precommit` — must pass.

- `go test -count=1 ./pkg/metrics/...` — exits 0.
- `go test -count=1 ./pkg/handler/...` — exits 0.
- `go test -count=1 ./pkg/...` — exits 0.
- `grep -n 'agent_executor_jobs_spawned_total' pkg/metrics/metrics.go` — prints ≥1 line.
- `grep -n 'executor_job_end_handled_total' pkg/metrics/metrics.go` — prints ≥1 line.
- `grep -c 'unresolved' pkg/metrics/metrics.go` — prints ≥ 2.
- `grep -c 'config.Assignee' pkg/handler/finish_spawn.go` — prints ≥ 1.
- `grep -c 'jobWatcherAssigneeLabel' pkg/job_watcher.go` — prints ≥ 2.
- `grep -c 'jobEndAssignee(job)' pkg/job_watcher.go` — prints ≥ 3.
</verification>

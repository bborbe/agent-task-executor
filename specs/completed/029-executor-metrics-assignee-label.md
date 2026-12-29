---
status: completed
approved: "2026-12-29T03:12:32Z"
generating: "2026-12-29T03:16:21Z"
prompted: "2026-12-29T03:34:10Z"
verifying: "2026-12-29T04:03:01Z"
completed: "2026-12-29T04:03:08Z"
branch: dark-factory/executor-metrics-assignee-label
task: b8b2afa1-88a4-5af2-b69e-d9b2fb913a75
---

## Summary

- Add the `assignee` label to two existing executor counters — `agent_executor_jobs_spawned_total` (today `{namespace}`) and `executor_job_end_handled_total` (today `{result}`) — so the executor's spawn and failure counters carry the same assignee (agent-type) dimension as the controller's `agent_controller_unstarted_*` gauges.
- `agent_executor_deferred_concurrency_cap_total{assignee}` already carries the label; it is unchanged.
- At the spawn site the value is the resolved config's `assignee`; at the job-end site it is the Job's `agent.benjamin-borbe.de/assignee` label, empty when the Job carries none.
- Go change plus the contract note in `docs/executor-metrics-contract.md` and one `## Unreleased` `CHANGELOG.md` bullet. The dashboard, the alert rules, the `write_relabel_configs` keep-rule and the image pin bumps stay the vault task's own subtasks.

## Problem

The executor counts spawns by namespace (`agent_executor_jobs_spawned_total{namespace}`) and finished-Job handling by outcome (`executor_job_end_handled_total{result}`), but neither carries the agent type. A noisy or failing pool therefore cannot be told from a healthy one by agent: the per-assignee view exists only on `agent_executor_deferred_concurrency_cap_total{assignee}`. The vault task's SC3 needs all three counters on the same `assignee` dimension as the controller's unstarted-queue gauges, so a dashboard can join spawns, failures and cap escalations per agent type.

## Goal

After this work:

- `agent_executor_jobs_spawned_total` carries labels `namespace`, `assignee` — the spawn site sets `assignee` to the resolved config's `assignee`.
- `executor_job_end_handled_total` carries labels `result`, `assignee` — the job-end site sets `assignee` to the Job's `agent.benjamin-borbe.de/assignee` label, empty when absent.
- Both families still register before the first event (the `init()` seeds are updated for the new label set).
- `docs/executor-metrics-contract.md` states the label contract, and `CHANGELOG.md` records the change under `## Unreleased`.
- `make test` and `make precommit` are green.

This spec delivers the executor-side label change only. The dashboard, the alert rules, the keep-rule and the image pin bumps belong to the vault task's other subtasks.

## Non-goals

- **`agent_executor_deferred_concurrency_cap_total{assignee}`** — already carries the label; unchanged.
- **Any other executor metric** — `agent_executor_task_events_total` keeps its `{result}` label.
- **Changing the existing `namespace` or `result` label names or values** — the labels are additive; existing queries that aggregate (e.g. `sum by (cluster) (increase(agent_executor_jobs_spawned_total[1h]))`) keep working.
- **The dashboard, the alert rules, the `write_relabel_configs` keep-rule, the image pin bumps and the deploys** — the vault task's own subtasks.
- **Any configuration knob** — the label set is fixed in code.
- **A release tag.** `## Unreleased` is in scope; cutting the tag is not.

## Acceptance Criteria

- [ ] `make test` exits 0 at the repo root — evidence: exit code.
- [ ] `agent_executor_jobs_spawned_total` is declared with labels `namespace`, `assignee` and `executor_job_end_handled_total` with labels `result`, `assignee` — evidence: a `pkg/metrics` spec gathers `prometheus.DefaultGatherer` after incrementing both counters and asserts each family's label-name set with `ConsistOf` (`namespace`, `assignee` and `result`, `assignee`), and that the `agent_executor_task_events_total` family still carries only the `result` label; `go test -count=1 ./pkg/metrics/...` exits 0.
- [ ] A spawn increments `agent_executor_jobs_spawned_total{namespace="<resolved namespace>", assignee="<config assignee>"}` — evidence: focused Ginkgo run exits 0, asserting the series value with `testutil.ToFloat64` after one spawn for a config whose `assignee` is `sentry-analyzer-agent`.
- [ ] Every finished-Job handling outcome (`succeeded`, `failed`, `retry`, `dropped`) increments `executor_job_end_handled_total{result="<outcome>", assignee="<job assignee label>"}` — evidence: focused Ginkgo run exits 0, asserting the series value for a Job labelled `agent.benjamin-borbe.de/assignee=build-fix-agent` for each of `result=failed`, `result=succeeded`, `result=retry` and `result=dropped`.
- [ ] A Job without the `agent.benjamin-borbe.de/assignee` label yields `assignee=""` and the increment is still counted — evidence: focused Ginkgo run exits 0.
- [ ] The `init()` seeds register both families with the new label set before any event — evidence: a `pkg/metrics` spec gathers `prometheus.DefaultGatherer` without spawning and asserts the `agent_executor_jobs_spawned_total` family is present and the `executor_job_end_handled_total` family holds one sample for each of `result=succeeded`, `result=failed`, `result=retry`, `result=dropped`, each seeded with the sentinel assignee `unresolved`; `go test -count=1 ./pkg/metrics/...` exits 0.
- [ ] `docs/executor-metrics-contract.md` states the two label sets, the value sources and the empty-assignee rule, and its existing "no assignee is ever a label value" cardinality statements are reconciled with the new assignee label — evidence: `grep -n 'agent_executor_jobs_spawned_total' docs/executor-metrics-contract.md` returns ≥1, and the section body contains `namespace`, `assignee`, `result`, `executor_job_end_handled_total`, `agent.benjamin-borbe.de/assignee` and `assignee=""`; each `grep -cF` returns ≥1.
- [ ] The change is recorded under `## Unreleased` in `CHANGELOG.md` — evidence: `grep -n '^## Unreleased' CHANGELOG.md` returns ≥1 and `sed -n '/^## Unreleased/,/^## v/p' CHANGELOG.md | grep -c 'assignee'` returns ≥1.
- [ ] `make precommit` exits 0 — evidence: exit code.

Scenario coverage: **NO new E2E scenario.** Both label additions are reachable in-process through the existing handler and job-watcher specs with a fake metrics/Job fixture.

## Verification

```bash
make test
make precommit
go test -count=1 ./pkg/metrics/...
go test -count=1 ./pkg/handler/...
go test -count=1 ./pkg/...
grep -n 'agent_executor_jobs_spawned_total' pkg/metrics/metrics.go
grep -n 'executor_job_end_handled_total' pkg/metrics/metrics.go
grep -n '^## Unreleased' CHANGELOG.md
```

Expected: both make targets exit 0; all `go test` runs exit 0; each grep prints at least one line.

## Desired Behavior

1. **`agent_executor_jobs_spawned_total` gains the `assignee` label.** The counter is declared with labels `namespace`, `assignee` in that order. The spawn site passes the resolved config's `assignee` as the second label value. The existing namespace value is unchanged.
2. **`executor_job_end_handled_total` gains the `assignee` label.** The counter is declared with labels `result`, `assignee` in that order. Every outcome increment (succeeded, failed, retry, dropped) passes the Job's `agent.benjamin-borbe.de/assignee` label value; a Job without that label yields the empty string and is still counted.
3. **The `init()` seeds follow the new label set.** Both families are registered with a seed series before the first event: the four `executor_job_end_handled_total` outcomes are seeded with the sentinel assignee value `unresolved`, and the `agent_executor_jobs_spawned_total` seed carries `namespace="unresolved"`, `assignee="unresolved"` — the same sentinel the existing namespace seed uses.
4. **The contract is written down and the change is recorded.** `docs/executor-metrics-contract.md` gains a section stating the two label sets, the value sources and the empty-assignee rule, and reconciles the existing "no assignee is ever a label value" cardinality statements; the Go doc comments on both counters describe their full label sets; `CHANGELOG.md` gains a `## Unreleased` entry.

## Constraints

- **Frozen label names:** `namespace`, `assignee` on `agent_executor_jobs_spawned_total`; `result`, `assignee` on `executor_job_end_handled_total`.
- **Frozen label source:** the resolved config's `assignee` at spawn; the Job's `agent.benjamin-borbe.de/assignee` label at job-end.
- **Existing behaviour untouched:** `agent_executor_deferred_concurrency_cap_total`, `agent_executor_task_events_total`, the job-end queue gauges and the claim metrics are unchanged.
- **Single Go module; `make precommit` runs from the repo root.**

## Assumptions

- The Job's `agent.benjamin-borbe.de/assignee` label is set at spawn for every Job created from a non-empty assignee; an empty assignee leaves the label absent, and a Job that lacks it (older Job, foreign Job) is counted with the empty assignee value.
- `testutil.ToFloat64` from the Prometheus client library is available for value assertions.

## Failure Modes

| Trigger | Expected behavior | Recovery |
|---|---|---|
| A Job carries no `agent.benjamin-borbe.de/assignee` label | The increment is counted under `assignee=""`; no panic, no skip | None — expected state; the empty series is the signal that the Job predates the label |
| A spawn resolves a config whose `assignee` is empty | The increment is counted under `assignee=""` | None — expected state; fix the config if an assignee was intended |
| An existing alert rule matches a bare series of either counter | The rule now evaluates per assignee | Update the rule in the vault task's alert subtask, per `docs/executor-metrics-contract.md` |
| `make precommit` fails on a stale `mocks/` fake | Regenerate via `make generate` (covered by `make precommit`) | Re-run `make precommit` |

## Security / Abuse Cases

- **What can an attacker control?** The Job label `agent.benjamin-borbe.de/assignee` and the config's `assignee` — both are set by the executor's own config, not by task content. The label value is passed through verbatim.
- **What is the label cardinality?** Bounded by the number of configured agent assignees; no task identifier becomes a label.

## Suggested Decomposition

| # | Prompt focus | Covers DBs | Covers ACs | Depends on |
|---|---|---|---|---|
| 1 | The label change: both counter declarations, the spawn-site and job-end call sites, the `init()` seeds, the metrics and handler specs | 1, 2, 3 | 1-6 | — |
| 2 | The record: the contract section in `docs/executor-metrics-contract.md` and the `## Unreleased` `CHANGELOG.md` entry | 4 | 7, 8 | prompt 1 |

AC9 (`make precommit`) is the whole-repo gate satisfied once both prompts land.

## Do-Nothing Option

Not acceptable. Without the assignee label the executor's spawn and failure counters cannot be joined to the controller's per-assignee queue gauges, and the vault task's SC3 ("per-agent-type spawn rate, failure rate and cap-escalation rate") cannot be measured per agent type. The change is two label additions on counters that already exist.

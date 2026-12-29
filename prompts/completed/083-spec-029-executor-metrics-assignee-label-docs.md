---
status: completed
spec: [029-executor-metrics-assignee-label]
summary: Documented the assignee label sets, value sources, empty-assignee rule, init seeding, additive behavior, cardinality, and scoped cardinality statements in docs/executor-metrics-contract.md, and extended the existing Unreleased CHANGELOG bullet's change set with the contract doc.
execution_id: b8b2afa1-88a4-5af2-b69e-d9b2fb913a75-exec-083-spec-029-executor-metrics-assignee-label-docs
dark-factory-version: dev
created: "2026-12-29T03:21:07Z"
queued: "2026-12-29T03:53:20Z"
started: "2026-12-29T03:59:17Z"
completed: "2026-12-29T04:03:01Z"
branch: dark-factory/executor-metrics-assignee-label
task: b8b2afa1-88a4-5af2-b69e-d9b2fb913a75
---

# Document the executor assignee label and record the change

<summary>
- The metrics contract document explains the two label sets on the executor's spawn and finished-job counters.
- It states where each label value comes from and how a missing or empty assignee is represented.
- It states that both families are pre-registered with the new label set before any event arrives.
- The document's earlier statements that no assignee is ever a label value are scoped to the metrics they describe.
- The changelog records the change under a next-release heading.
- No Go code changes in this step.

</summary>

<objective>
Document the two new label sets, their value sources, the empty-assignee rule and the `init()` seeding in `docs/executor-metrics-contract.md`, reconcile the existing "no assignee is ever a label value" cardinality statements with the new `assignee` label, and add the `## Unreleased` entry in `CHANGELOG.md`. No Go code changes.
</objective>

<context>
Read `/home/node/.claude/CLAUDE.md` for the container agent's execution rules if present; this repository has no project-level `CLAUDE.md`. Read the approved spec `specs/in-progress/029-executor-metrics-assignee-label.md` in full before changing anything.

Read these files in full before changing anything:

- `docs/executor-metrics-contract.md` — the whole document: the intro ("Two contracts live here: `executor_config_accepted` ... and `executor_spawn_claim_total` ... Each section is independent."), the `executor_config_accepted` Cardinality section (line ~133, contains "No task id, assignee, Config name or namespace is ever a label value."), and the `executor_spawn_claim_total` Cardinality section (line ~205, contains "No task id, claim key, assignee, repo or cluster is ever a label value").
- `CHANGELOG.md` — the top of the file: `# Changelog`, a blank line, `All notable changes to this project will be documented in this file.`, a blank line, then `## v0.77.3` as the newest version heading. There is currently no `## Unreleased` heading.
- `pkg/metrics/metrics.go` — the final declarations and seeds delivered by the previous prompt: `JobsSpawnedTotal` labels `[]string{"namespace", "assignee"}`, `JobEndHandledTotal` labels `[]string{"result", "assignee"}`, `init()` seeds `JobsSpawnedTotal.WithLabelValues("unresolved", "unresolved").Add(0)`, and `initJobEndOutcomeSeries()` seeds the four `JobEndResult*` outcomes with `WithLabelValues(result, "unresolved").Add(0)`.
- `pkg/handler/finish_spawn.go` — the spawn-site increment passes `h.spawnedNamespace(ctx, config)` and `config.Assignee`.
- `pkg/job_watcher.go` — `jobWatcherAssigneeLabel = "agent.benjamin-borbe.de/assignee"` and `jobEndAssignee(job)`, used at the three `JobEndHandledTotal` increments in `runJobEndWorker`.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/documentation-guide.md` — docs layout and style
- `/home/node/.claude/plugins/marketplaces/coding/docs/changelog-guide.md` — changelog entry style (`## Unreleased` on feature branches, conventional prefix required)

Verified facts (do not re-derive):
- The two existing "no assignee is ever a label value" statements are at `docs/executor-metrics-contract.md` line ~136 (in the `executor_config_accepted` Cardinality section) and line ~207 (in the `executor_spawn_claim_total` Cardinality section). They describe those two metrics only; the new job counters do carry `assignee`.
- The release bot renames `## Unreleased` to `## vX.Y.Z` and does not re-add it; when the heading is absent it must be created, and there must never be a second `## Unreleased` heading.
- `## Unreleased` goes directly above the highest `## vX.Y.Z` heading (currently `## v0.77.3`), below the `# Changelog` preamble; nothing may be inserted above or inside the preamble block.
- The metric label names and orders are frozen: `agent_executor_jobs_spawned_total` carries `namespace`, `assignee`; `executor_job_end_handled_total` carries `result`, `assignee`.
- The assignee label value is passed through verbatim; cardinality is bounded by the number of configured agent assignees; no task identifier is a label value.
- `agent_executor_jobs_spawned_total` seed: `namespace="unresolved"`, `assignee="unresolved"`. `executor_job_end_handled_total` seeds: one series per outcome (`succeeded`, `failed`, `retry`, `dropped`), each with `assignee="unresolved"`.
</context>

<requirements>
1. **Add a section to `docs/executor-metrics-contract.md`** (for example `## Executor job counters: assignee label`) covering the two counters. The section body must literally contain all of these tokens: `agent_executor_jobs_spawned_total`, `executor_job_end_handled_total`, `namespace`, `assignee`, `result`, `agent.benjamin-borbe.de/assignee`, and `assignee=""`. State:
   - `agent_executor_jobs_spawned_total` has labels `namespace`, `assignee` in that declaration order. `namespace` is the resolved job namespace (`ResolveJobNamespace`); `assignee` is the resolved Config's `assignee`.
   - `executor_job_end_handled_total` has labels `result`, `assignee` in that declaration order. `result` is one of `succeeded`, `failed`, `retry`, `dropped`; `assignee` is the Job's `agent.benjamin-borbe.de/assignee` label value.
   - Empty-assignee rule: a Job that carries no `agent.benjamin-borbe.de/assignee` label yields `assignee=""` and the increment is still counted (no panic, no skip); a spawn whose resolved Config has an empty `assignee` also counts under `assignee=""`.
   - Seeding: both families are registered in `init()` before the first event; `agent_executor_jobs_spawned_total` is seeded once with `namespace="unresolved"` and `assignee="unresolved"`; `executor_job_end_handled_total` is seeded once per outcome with `assignee="unresolved"`.
   - Additive labels: existing queries that aggregate without naming `assignee` (e.g. `sum by (cluster) (increase(agent_executor_jobs_spawned_total[1h]))`) keep working because a selector without the label matches every value.
   - Cardinality and trust: the `assignee` value is passed through verbatim and its cardinality is bounded by the number of configured agent assignees; no task identifier is a label value.
   - Reconciliation: state that the "no assignee is ever a label value" statements in the `executor_config_accepted` and `executor_spawn_claim_total` sections are scoped to those two metrics; the two job counters documented here do carry `assignee`, bounded by the configured agent assignees.
2. **Rewrite the two existing cardinality statements in `docs/executor-metrics-contract.md`** so each explicitly names its own metric, e.g. "For `executor_config_accepted`, no task id, assignee, Config name or namespace is ever a label value." and "For `executor_spawn_claim_total`, no task id, claim key, assignee, repo or cluster is ever a label value." Do not delete the statements; scope them.
3. **Update the document intro** so it no longer says only "Two contracts live here" while three sections exist: name the new section alongside `executor_config_accepted` and `executor_spawn_claim_total` (or reword the sentence to say the document holds these contracts, each section independent).
4. **Record the change in `CHANGELOG.md`.** Insert a `## Unreleased` heading directly after the preamble block (`# Changelog` + the "All notable changes..." line) and directly above `## v0.77.3`; leave the preamble untouched. Add one bullet under it starting with `- feat:` that names both `agent_executor_jobs_spawned_total` and `executor_job_end_handled_total` and mentions `assignee`, and ends with a `Change set:` list naming the actual files changed by the previous prompt and this prompt (the Go files, the tests, `docs/executor-metrics-contract.md`, `CHANGELOG.md`). The bullet must contain the word `assignee`. There must be exactly one `## Unreleased` heading.
5. Do not change any Go code, metric declaration, test, or other document. Before finishing, re-run `<verification>` and walk requirements 1-4 against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `make precommit` must exit 0.
- Do NOT add a release tag or a `## vX.Y.Z` heading; only `## Unreleased`.
- Do not move, delete, or insert anything above or inside the `# Changelog` preamble block; `## Unreleased` goes directly above the newest `## vX.Y.Z` heading.
- No absolute or home-relative paths in docs; repo-relative paths only.
- Plain prose and tables; no code bodies in the docs.
- The new section body must literally contain `assignee=""`, `agent.benjamin-borbe.de/assignee`, `executor_job_end_handled_total`, `agent_executor_jobs_spawned_total`, `namespace`, `assignee`, and `result`.
- Do not change the documented behaviour of `agent_executor_deferred_concurrency_cap_total` or `agent_executor_task_events_total`.
</constraints>

<verification>
Run `make precommit` — must pass.

- `grep -n 'agent_executor_jobs_spawned_total' docs/executor-metrics-contract.md` — prints ≥1 line.
- `grep -cF 'executor_job_end_handled_total' docs/executor-metrics-contract.md` — prints ≥ 1.
- `grep -cF 'agent.benjamin-borbe.de/assignee' docs/executor-metrics-contract.md` — prints ≥ 1.
- `grep -cF 'assignee=""' docs/executor-metrics-contract.md` — prints ≥ 1.
- `grep -cF 'namespace' docs/executor-metrics-contract.md` — prints ≥ 1.
- `grep -cF 'result' docs/executor-metrics-contract.md` — prints ≥ 1.
- `grep -n '^## Unreleased' CHANGELOG.md` — prints ≥1 line.
- `sed -n '/^## Unreleased/,/^## v/p' CHANGELOG.md | grep -c 'assignee'` — prints ≥ 1.
- `test "$(grep -c '^## Unreleased$' CHANGELOG.md)" -eq 1` — exits 0.
</verification>

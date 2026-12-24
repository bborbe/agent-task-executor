# Agent Task Executor

Kafka event consumer + Kubernetes **Job spawner** for the
[bborbe/agent](https://github.com/bborbe/agent) task system. It consumes
`task.CreateCommand` events, matches each task's `assignee` to a registered agent
`Config` CR (`agent.benjamin-borbe.de/v1`), and spawns one Kubernetes Job per
task/phase using that agent's image, env, resources and secrets — propagating
`BRANCH` / `TOPIC_PREFIX` to the child Job.

Image tags: an agent `Config.spec.image` that already carries a tag (a semver
pin, e.g. `…/agent-claude:v0.1.1`) is used as-is; an **untagged** image gets the
running branch appended (`…/agent-backtest` → `…/agent-backtest:dev`). Deployed
via the `agent` Helm chart; published image `docker.io/bborbe/agent-task-executor`.

Runtime configuration (including `KAFKA_BROKERS`) and the Deployment itself live outside this repository; see [`docs/deployment-kafka-brokers.md`](docs/deployment-kafka-brokers.md) for the broker source of truth and the crash-loop remediation.

## Cluster routing

A task can name the cluster that runs it with the optional `cluster:` frontmatter field. The canonical values are `nukedev`, `nukeprod` and `sun`.

- `CLUSTER`: the cluster this executor runs in. A task whose `cluster` names a different cluster is skipped, logged as `skip task <id>: foreign cluster <name>`, and counted as `agent_executor_task_events_total{result="skipped_foreign_cluster"}`. A task without `cluster:` runs as before. Every filter skip — including a foreign-cluster event — drops any respawn still pending for that task from an earlier deferral.
- `CONSUMER_GROUP`: the Kafka consumer group (default `agent-task-executor`). Each cluster must use its own group, e.g. `agent-task-executor-sun`, so that every cluster receives every task event. Keep an existing cluster on its current group, because a new group starts from the oldest retained offset and re-reads the topic.

- `STAGE_FILTER` (default `true`): skip tasks whose `stage` frontmatter (default `prod`) differs from `BRANCH`. A task whose `cluster` names this executor while its `stage` sits outside this executor's pool can never run here: it is logged as `event=pin_outside_pool` and counted as `agent_executor_task_events_total{result="pin_outside_pool"}` instead of `skipped_stage`, so a dead pin surfaces instead of stalling invisibly. A task with no `cluster` is a plain stage skip and keeps counting as `skipped_stage`. Keep this `true` on every pool member, sun included — a cluster that sets it to `false` runs tasks of every stage rather than filtering them.

## Admission capacity

A cluster admits a task only when the assignee has a free slot, and the number of slots is the **smaller of** the Config's `maxConcurrentJobs` and the pod quota of the agent's priority class (`ResourceQuota` scoped `PriorityClass In [...]`, `status.hard.pods` falling back to `spec.hard`, cached for 30 s). A zero `maxConcurrentJobs` means no declared cap, not an uncapped executor — the quota still bounds it. A matching quota with `hard.pods: 0` is a hard zero (the class may run nothing) and defers every spawn; it is not treated as an absent quota. Because admission happens before the claim is taken, a task over the bound is **never claimed**: it is deferred and a peer cluster can take it immediately.

A deferral is counted by `agent_executor_task_events_total{result="deferred_concurrency_cap"}` and `agent_executor_deferred_concurrency_cap_total{assignee=...}`. Both `event=concurrency_admit` and `event=concurrency_cap` carry `running=`, `cap=`, `max=` and `quota=`, plus `quota_bound=` naming why: `ok` (the read succeeded, so `quota` is authoritative — a genuine `hard.pods: 0` reads `quota=0 cap=0 quota_bound=ok`), `failed` (the read was refused or errored, so `cap` fell back to `max`), or `none` (no limiter, no priority class, or no quota scoping the class). `cap` is the effective bound. A `quota=0` therefore never has to be guessed at: `quota_bound=failed` is a broken read, `quota_bound=ok` with `quota=0` is a real hard zero.

A denied quota read — for example before the executor's Role gains the `resourcequotas` grant — degrades to the declared cap and logs `event=pod_quota_read_failed`, so shipping the executor before the RBAC change is safe.

## Run window

A Config may declare `runWindow` (IANA `timezone`, `weekdayStart` / `weekdayEnd` as `HH:MM`, `weekendAllDay`). Outside it a spawn is deferred and re-driven when the window opens, and a Job admitted inside it gets an `activeDeadlineSeconds` capped at the window's close. A window whose times cannot be parsed admits nothing.

**A task may carry its own window**, which then replaces the agent's for that task. The executor reads the Config's window, reads the task, and when the task carries `run_window` **and** `run_window_set_by: operator`, the task's window is the effective one for admission and for the Job deadline:

```yaml
run_window:
  timezone: Europe/Berlin
  weekday_start: "00:00"   # quote the times; equal start and end admit every weekday minute
  weekday_end: "00:00"
  weekend_all_day: true
run_window_set_by: operator
```

- **Who may set it:** only the operator. Quote the times: a YAML 1.1 decoder reads an unquoted `00:00` as a number, which fails closed and blocks the task. A `run_window` with any other `run_window_set_by` (or none) is ignored and the agent's window applies. A task window can admit a run in hours the agent's window excludes on purpose — the strategy-prototype agent's night window exists because its LLM backend is permitted only outside business hours — so an override waives that rule for one task.
- **Fails closed:** an operator-set `run_window` that cannot be read — an unparseable or half-set weekday pair, an unknown zone, an unknown key, a wrong value type, or a scalar instead of a map — admits nothing. It never falls back to the agent's window.
- **What still holds:** `maxConcurrentJobs` and the pod quota, and `runBudgetSeconds`. The Job deadline is capped at the close of the effective window; an always-open window never closes, so the run budget alone caps the Job.
- **Token ceiling:** `tokenCeiling` stays per agent window and is not checked when a task window admits a run outside the agent's window. Instead that run is charged to the **next** agent window: the sum starts 30 minutes after the agent's previous window **closed** (`pkg.TokenWindowStart`, `TokenWindowTailGrace`), not where the current one opened. The grace keeps a night's last runs — stopped by their deadline at the close, `completed_at` just after it — with that night; `metrics_runs` records no start time to tell them apart otherwise. The trade: a task-window run that completes in the first 30 minutes after the agent's close is charged to no window, and for every ceilinged agent a run whose `completed_at` lands more than 30 minutes after the close (for example a write delayed while the executor was down) now counts against the next night.
- **Provenance is self-asserted:** the executor trusts the `run_window_set_by` value it reads, like `flag_set_by`. It keeps an agent from waiving the window by accident, not an agent that writes `operator` on purpose.

## Reconcile loop configuration

The reconcile loop re-derives running tasks from the in-memory task view and
live Jobs, so a task deferred behind `maxConcurrentJobs` whose in-memory
deferral was lost across an executor restart resumes without a Kafka event or
vault edit. The view is rebuilt at startup from
`{TOPIC_PREFIX}-agent-task-v1-event` and kept current from the same topic; the
executor no longer reads git-rest.

The view becomes ready once every partition has replayed to the high-water mark
captured at startup. A reader failure exits the process, so the pod restart
rebuilds the view.

| Env var | Default | Meaning |
|---|---|---|
| `TASK_VAULT` | `VAULT_NAME` | Vault slug this executor owns tasks for. Must match `^[a-z][a-z0-9-]*$`. A task is owned when its stamped `vault` equals this value; a task with no stamped vault is never owned. A ready view that holds tasks but none for this vault logs `event=task_vault_mismatch` and drives nothing; a view in which every task is unstamped logs `event=task_vault_unstamped` and drives nothing. |
| `RECONCILE_INTERVAL` | `60s` | Interval between reconcile passes. |
| `RECONCILE_PASS_TIMEOUT` | `45s` | Deadline for one reconcile pass. |
| `CLAIM_MODE` | `off` | Claim dispatch mode: `off` (no claim client constructed and no secret read, today's behaviour), `shadow` (claims, never blocks), `on` (a held claim is a precondition of the Job). Any other value stops the process at startup. |
| `LOCK_ENABLED` | `false` | When `true`, the executor gates spawns with the task-file lock through vault-api instead of the claim-ref path; `CLUSTER` and `VAULT_API_URL` are required at startup, and `VAULT_API_GATEWAY_SECRET` (the Secret NAME carrying the gateway secret) supplies the Job's optional `LOCK_CHECK_SECRET` secretKeyRef. Default `false` leaves the claim-ref path unchanged. See `docs/lock.md`. |
| `VAULT_API_URL` | — | vault-api base URL for the task-file lock calls. Required when `LOCK_ENABLED=true`; also the base URL the claim lease manager uses when `CLAIM_MODE` takes a claim. |
| `VAULT_API_GATEWAY_SECRET` | — | **NAME** of the K8s Secret carrying the vault-api gateway secret (data key `gateway-secret`), never the secret value. Supplies `LOCK_CHECK_SECRET` in lock mode and the claim client's auth in claim modes; empty disables gateway auth. |
| `GITREST_URL` | — | git-rest HTTP API base URL the claim ref client writes leased claim refs through. Required when `CLAIM_MODE` is `shadow` or `on` (startup fails without it); unused in `off`. This is the claim transport only — task state is read from the in-memory task view, never from git-rest. |
| `GITREST_GATEWAY_SECRET` | — | **NAME** of the K8s Secret carrying the git-rest gateway secret (data key `gateway-secret`), never the secret value. Read only when `CLAIM_MODE` is `shadow` or `on`; empty disables gateway auth. |

## Task frontmatter fields written by the executor

These keys are owned by the executor. An agent's own result write-back must never
emit them: the executor is the only writer, and a value arriving from a pod is a
clobber, not an update.

| Field | Written when | Format | Meaning |
|---|---|---|---|
| `queued_at` | The task is first deferred behind an agent's `maxConcurrentJobs` cap. | RFC3339, `2006-01-02T15:04:05Z07:00` | When the task started waiting. A re-deferral on a later reconcile cycle keeps the first value, so the field marks the queue entry and not the last retry. |
| `lock_cluster` | The task-file lock take commits in lock mode (`LOCK_ENABLED=true`). | Cluster name (`CLUSTER`) | The cluster that holds the task-file lock. |
| `lock_job` | The task-file lock take commits in lock mode. | Job name | The Job the holder will create; the created Job carries exactly this name. |
| `lock_id` | The task-file lock take commits in lock mode. | UUID | The lock identity; the holder releases by this id and workers check it before an outside effect. |
| `lock_valid_until` | The task-file lock take commits in lock mode. | RFC3339 UTC | When the lock ends (take instant + run deadline + 120 s); never renewed. |
| `lock_keys` | The task-file lock take commits in lock mode. | List of lock keys | The `task/`, `pr/` and `repo/` scopes the take claims. |

`queued_at` is stamped from the executor's injected clock through the same
`UpdateFrontmatterCommand` CQRS path `PublishSpawnNotification` uses, and only
when a vault read finds no existing value — the event payload alone does not
decide, because a deferred entry holds the pre-write copy of the task. The write
is logged at `V(1)` as `event=queued_at_written task=<id> queued_at=<value>`.

The guard is a vault read, not a lock, so it is best-effort rather than atomic:
two events processed inside one write's git-rest commit latency can each stamp,
and the value then advances by a few seconds right after the first write. It does
not move on later reconcile cycles.

Paired with `job_started_at` it yields a queue age, `job_started_at - queued_at`.
`job_started_at` is **not** executor-owned in practice: the agent pod rewrites the
frontmatter from its start-of-run snapshot, so that key reverts on write-back
while `queued_at` survives.

## Links

Dev:
https://dev.quant.benjamin-borbe.de/admin/agent-task-executor/setloglevel/3
https://dev.quant.benjamin-borbe.de/admin/agent-task-executor/agents
https://dev.quant.benjamin-borbe.de/admin/agent-task-executor/healthcheck-trigger

Prod:
https://prod.quant.benjamin-borbe.de/admin/agent-task-executor/setloglevel/3
https://prod.quant.benjamin-borbe.de/admin/agent-task-executor/agents
https://prod.quant.benjamin-borbe.de/admin/agent-task-executor/healthcheck-trigger

## License

This project is licensed under the BSD-style license. See the [LICENSE](LICENSE) file for details.

# Config CRD Specification

Config (`agent.benjamin-borbe.de/v1`) is a Kubernetes Custom Resource Definition that declares an agent type. Both the controller and job creator read these to know which agents exist and how to handle them.

The agent is **runtime-agnostic** — `spec.image` can point to any container: Claude Code CLI (agent-claude, agent-trade-analysis), Gemini API (agent-backtest), static rule validators, shell scripts, other AI providers, etc. The framework only defines the contract (receive `TASK_CONTENT`, print result JSON to stdout).

## CRD Definition

```yaml
apiVersion: agent.benjamin-borbe.de/v1
kind: Config
metadata:
  name: backtest-agent
  namespace: dev
spec:
  assignee: backtest-agent        # matches task assignee field
  taskType: backtest              # task_type value (deprecated: prefer taskTypes list)
  image: backtest-agent:latest    # container image for K8s Job
  heartbeat: 15m                  # re-spawn interval for in_progress tasks
  resources:
    cpu: 500m
    memory: 512Mi
    ephemeral-storage: 1Gi
  env:                            # per-agent env vars (merged with shared)
    LOG_LEVEL: info
  secretName: agent-backtest      # K8s Secret mounted via envFrom
```

## Who Uses the CRD

| Component | Uses | For |
|-----------|------|-----|
| Controller | `spec.assignee`, `spec.heartbeat`, `spec.taskType`, `spec.taskTypes` | Match tasks, enforce heartbeat |
| Job Creator | `spec.image`, `spec.resources`, `spec.env`, `spec.secretName`, `spec.volumeClaim`, `spec.volumeMountPath`, `spec.jobNamespace` | Spawn K8s Job with correct image/limits/env/secret/volume |
| Service Reconciler | `spec.type`, `spec.image`, `spec.resources`, `spec.env`, `spec.secretName`, `spec.volumeMountPath`, `spec.priorityClassName`, `spec.serviceNamespace` | Reconcile a long-running StatefulSet for a `type: service` agent |

## Fields

| Field | Required | Description |
|-------|----------|-------------|
| `spec.assignee` | yes | With a per-vault executor (one per Obsidian vault), matches the composed `{assignee}-{vaultName}` value — the task's plain `assignee` joined with the executor's `VAULT_NAME` (e.g. task `github-update-go-agent` + `VAULT_NAME=personal` → `github-update-go-agent-personal`). A Config CR whose `assignee` is the plain value without the vault suffix never matches. |
| `spec.image` | yes | Docker image for the K8s Job (tag appended at runtime from branch) |
| `spec.heartbeat` | yes | Interval between re-spawns for `in_progress` tasks |
| `spec.taskType` | conditional | Task type this agent handles; must match `^[a-z0-9-]+$`, max 63 chars. **Deprecated: prefer `spec.taskTypes` (list).** Stays functional indefinitely. Required unless `spec.taskTypes` is non-empty. |
| `spec.taskTypes` | no | List of task_type values this agent handles; overrides nothing, supplements `taskType`. Each element must match `^[a-z0-9-]+$`, max 63 chars. At least one of `taskType` or `taskTypes` must be non-empty. Filtering on this list is enforced by a follow-up spec. |
| `spec.resources` | no | CPU/memory/storage requests for the job pod |
| `spec.env` | no | Per-agent environment variables, merged with shared vars (`TASK_CONTENT`, `TASK_ID`, `CLAUDE_SESSION_ID`, `KAFKA_BROKERS`, `BRANCH`). `TASK_CONTENT` carries the full task markdown and is bounded at 128 KiB — see *Shared env vars* below. |
| `spec.secretName` | no | Name of an existing K8s Secret mounted on the container via `envFrom` |
| `spec.volumeClaim` | no | Name of an existing PVC mounted into the container |
| `spec.volumeMountPath` | conditional | Container path for `volumeClaim` mount — required when `volumeClaim` is set |
| `spec.priorityClassName` | no | — | Kubernetes PriorityClass name to stamp onto the pod templates of every workload this Config causes — spawned Job PodTemplates and the service StatefulSet's pod template. When set, a matching `ResourceQuota` scoped to this class enforces the concurrent pod cap. Absent means no PriorityClass (unbounded concurrency, pre-spec-013 behavior). |
| `spec.jobNamespace` | no | Namespace the executor creates this Config's Jobs in. Empty (the default) means the executor namespace — the Job lands beside the executor exactly as before, so an unset field is a no-op on deploy. A value equal to the executor namespace is rejected at spawn time with an ERROR log and no Job is created, so a Config can never opt out of isolation by naming the executor namespace. The namespace must already exist and already hold this Config's PVCs and Secrets before the field is set. Value syntax: a DNS-1123 label — lowercase alphanumerics and `-`, starting and ending alphanumeric, at most 63 characters (`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, `maxLength: 63`). Anything else is rejected at admission, e.g. `Dev_Sandbox`. |
| `spec.serviceNamespace` | no | Namespace the executor deploys this Config's long-running StatefulSet in, for a Config whose `spec.type` is `service`. Empty (the default) means the executor namespace — the StatefulSet lands beside the executor exactly as before, so an unset field is a no-op on deploy. A value equal to the executor namespace is rejected at reconcile time with an ERROR log and no StatefulSet is created, so a Config can never opt out of isolation by naming the executor namespace. The namespace must already exist, must already permit StatefulSets for the executor's service account, and must already hold this Config's Secrets before the field is set — the env Secret and the image pull secret, which defaults to `docker` when `spec.imagePullSecret` is unset and cannot be referenced across namespaces, so a private image fails to pull until it exists in the target namespace. Enabling this field also requires the executor's ServiceAccount to hold **cluster-wide `list` and `delete` on `statefulsets`**: the previous-namespace sweep and the orphan reap both query every namespace, which no per-namespace grant can express. Without it a namespace change silently leaves two agents running — both paths log the refusal at ERROR (`event=service_namespace_sweep_failed`, `event=service_orphan_reap_failed`) and the pass continues rather than failing a reconcile that already created its StatefulSet. Value syntax: a DNS-1123 label — lowercase alphanumerics and `-`, starting and ending alphanumeric, at most 63 characters (`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, `maxLength: 63`). Anything else is rejected at admission, e.g. `Dev_Sandbox`. |
| `spec.trigger` | no | Per-agent trigger conditions (optional nested object with `phases` and `statuses` lists). When absent or empty, defaults apply: phases `[planning, execution, ai_review]` and statuses `[in_progress]`. |
| `spec.targetVault` | no | Vault this Config's healthcheck probe records are written to. Empty (the default) means the probing executor's own task vault (`TASK_VAULT`), so an unset field is a no-op on deploy. It exists because every executor probes every Config that accepts `healthcheck`: without it, one logical probe is written once per executor, each copy in a different vault. Value syntax: lowercase letters, digits and `-`, starting with a letter (`^[a-z][a-z0-9-]*$`), rejected at admission. |
| `spec.trigger.phases` | no | Task phases that allow spawning. Valid values: `todo`, `planning`, `execution`, `ai_review`, `human_review`, `done`. `in_progress` is still accepted as a legacy alias for `execution` but must not be used in new writes. Empty or absent means default phases apply. |
| `spec.trigger.statuses` | no | Task statuses that allow spawning. Valid values: `todo`, `in_progress`, `backlog`, `completed`, `hold`, `aborted`. Empty or absent means default statuses apply. ⚠️ `completed` and `aborted` are accepted by validation but can never allow a spawn: a terminal status is refused unconditionally, before this list is consulted, so listing one has no effect. |
| `spec.rerunOnLostClaim` | no | Whether to run the task again after another executor takes over this agent's expired claim. Default `false`: park the task at phase `human_review` for a person to decide. Set `true` to re-dispatch it instead — appropriate for agents whose second run is cheap and idempotent. Independent of `max_triggers` and `spec.retries`; unset means `false`. Takes effect only when the executor runs `CLAIM_MODE=on`: a shadow-mode executor takes the claim without ever blocking a dispatch, so it re-dispatches regardless of this field. |

If `spec.trigger` is omitted, or if `trigger.phases` / `trigger.statuses` are absent or empty, the executor applies its built-in defaults (phases: `planning`, `execution`, `ai_review`; statuses: `in_progress`). There is no way to configure a Config that triggers on nothing — an empty list is equivalent to the field being absent.

With a per-vault executor, each instance serves one Obsidian vault: it learns its vault from the required `VAULT_NAME` environment variable and resolves Config CRs by the composed `{assignee}-{vaultName}` key. Config CR names follow the `{assignee}-{vault}` convention. A Config CR whose assignee is the plain value without the vault suffix never matches, so unmatched tasks keep the existing unknown-assignee skip behavior.

## Shared env vars

Every spawned Job receives `TASK_ID`, `TASK_CONTENT`, `CLAUDE_SESSION_ID`, `KAFKA_BROKERS`, `BRANCH`, `TOPIC_PREFIX`, `PHASE` and `TASK_TYPE`, plus whatever `spec.env` adds. `CLAUDE_SESSION_ID` is a fresh UUID generated once per spawn; the same value is recorded as `claude_session_id` in the task frontmatter, so a live agent session can be matched to the task it is running.

`TASK_CONTENT` carries the rendered task markdown (frontmatter + body) and is bounded at **128 KiB**. Linux caps any single `argv`/`envp` string at `MAX_ARG_STRLEN` — 32 pages — so an entry over that makes `execve` fail with `E2BIG`, surfacing as `exec /main: argument list too long` before the container's entrypoint runs. The Job then produces no log line the agent ever wrote, and every re-drive fails identically.

The executor therefore measures the **whole** `TASK_CONTENT=<value>` entry plus its NUL terminator — not the value alone, which is why a body a few bytes under the limit still fails — against that budget, on the string *after* control bytes are stripped. An oversized entry is refused before the Job is created: no Job, a named `task_content_too_large` error carrying the entry's byte count, and one increment of `agent_executor_task_content_too_large_total` so the refusal is counted rather than reading as an idle fleet. The refusal is classified as a **permanent** spawn error, so the event is dead-lettered and skipped once rather than retried: the condition depends only on the task body, and retrying would restart the executor on every redelivery.

**The guarantee is scoped to `TASK_CONTENT` alone.** `spec.env` values, values injected through `spec.secretName`'s `envFrom`, and the aggregate `ARG_MAX` across all `argv`+`envp` entries are not measured. A single large `spec.env` entry, or a combination that exceeds the aggregate budget, can still reach `E2BIG` without this guard firing — so a new oversized variable is not covered merely because `TASK_CONTENT` is.

There is no truncation path. A task whose body cannot fit must shrink, or the body must move out of the env var (a mounted file or a fetch by `TASK_ID`) — both are consumer-visible contract changes across every agent image, not executor-only.

## Job and Pod Observation

The executor's Job watcher observes Jobs and Pods in the executor's own namespace plus every distinct `spec.jobNamespace` named by a Config. The watched set is re-resolved every 60 seconds from the Configs, so a Config that starts naming a new namespace is observed without an executor restart. A namespace that a Config stops naming is not un-watched: its informer keeps running until restart. A namespace no Config names is never watched, and the executor requests no RBAC beyond what it already holds.

## Properties

**Declarative** — apply a Config CRD, system picks it up. Remove it, system stops watching.

**Cheap** — 100 Config CRs cost zero resources until a matching task exists.

**Independent** — adding an agent never requires controller or job creator changes.

## Examples

```yaml
apiVersion: agent.benjamin-borbe.de/v1
kind: Config
metadata:
  name: trade-analysis-agent
spec:
  assignee: trade-analysis-agent
  image: docker.quant.benjamin-borbe.de:443/agent-trade-analysis
  heartbeat: 5m
  resources:
    cpu: 1
    memory: 1Gi
  secretName: agent-trade-analysis
  volumeClaim: agent-trade-analysis
  volumeMountPath: /home/claude/.claude
```

```yaml
apiVersion: agent.benjamin-borbe.de/v1
kind: Config
metadata:
  name: youtube-processor
spec:
  assignee: youtube-processor
  image: youtube-processor:latest
  heartbeat: 1m
  resources:
    cpu: 2
    memory: 2Gi
```

```yaml
apiVersion: agent.benjamin-borbe.de/v1
kind: Config
metadata:
  name: pr-reviewer-agent
spec:
  assignee: pr-reviewer-agent
  taskType: pr-review
  taskTypes:
    - pr-review
    - oauth-probe
  image: pr-reviewer-agent:latest
  heartbeat: 5m
```

## Future Extensions

Concurrency is now enforced K8s-natively: set `spec.priorityClassName` on a Config CR and apply a `ResourceQuota` with a `scopeSelector` matching that PriorityClass. The quota caps how many pods of that class can run simultaneously in a namespace; Jobs beyond the cap create successfully but block on pod admission until a slot frees. See `agent/claude/k8s/` for the four-file bundle (PriorityClass + per-env ResourceQuota + updated Config CR). The same class is stamped onto a `type: service` agent's StatefulSet pod template, so a service agent competes at its declared priority too.

| Field | Purpose |
|-------|---------|
| `spec.timeout` | Max runtime before job is killed |
| `spec.retries` | Auto-retry count before human_review |
| `spec.serviceAccount` | K8s service account for job pods |

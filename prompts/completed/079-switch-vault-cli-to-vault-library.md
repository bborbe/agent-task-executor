---
status: completed
summary: Switched all 44 Go files from github.com/bborbe/vault-cli/pkg/domain to github.com/bborbe/vault/pkg/domain, bumped agent to v0.159.1 and vault to v0.7.0, updated the two SetStatus test calls with ctx, and recorded the change in CHANGELOG; existing tests exercise the new vault/pkg/domain types so no new test was needed.
execution_id: agent-task-executor-vault-library-exec-079-switch-vault-cli-to-vault-library
dark-factory-version: v0.201.8
created: "2026-12-25T22:40:56Z"
queued: "2026-12-25T22:40:56Z"
started: "2026-12-25T22:51:27Z"
completed: "2026-12-25T22:57:36Z"
---

# Switch vault-cli imports to github.com/bborbe/vault

<summary>
- The agent-task-executor code takes its shared vault types from the standalone vault library instead of the vault command-line tool
- The dependency on the agent library is bumped to the release that uses the shared vault library
- No source file imports the vault command-line tool's packages any more
- The dependency list names the new library and drops the old one
- Runtime behavior is unchanged and the existing test suite still passes
- A changelog entry records the switch
</summary>

<objective>
Move agent-task-executor's dependency on the vault domain types from the CLI module `github.com/bborbe/vault-cli` to the shared library `github.com/bborbe/vault`, and bump `github.com/bborbe/agent` to the release that uses the library, so it no longer depends on the CLI as a library.
</objective>

<context>
This repository has no root `CLAUDE.md` and no `docs/dod.md` — do not rely on either. Read the coding plugin docs at `/home/node/.claude/plugins/marketplaces/coding/docs/`: `changelog-guide.md` (the `## Unreleased` placement and conventional-prefix rules; this repo still uses the legacy hand-written `## Unreleased` path — existing entries end with `Change set:` — so the guide's from-commits section does not apply) and `go-precommit.md`.
`github.com/bborbe/vault-cli/pkg/domain` (v0.192.0) and `github.com/bborbe/vault/pkg/domain` (v0.7.0) are NOT type aliases: each defines its own named types, and `TaskPhase` and `TaskStatus` are distinct types in the two modules. The files behind the types this repo uses (`task_phase.go`, `task_status.go`; `task.go` and `content.go` are also identical copies in both modules) are identical in both modules, but `task_frontmatter.go` has diverged: `vault`'s `TaskFrontmatter.SetStatus` takes `ctx context.Context` as its first argument (`SetStatus(ctx context.Context, s TaskStatus) error`) and `SetLastCompleted` takes `ctx` too. The repo calls `domain.NewTaskFrontmatter` and `SetStatus` only in `pkg/result_publisher_test.go` (the `PublishAbort` close-out assertions), so those two calls need `ctx` added. The exported API now carries `vault/pkg/domain` types.
`github.com/bborbe/agent` is at v0.154.0, which still requires `vault-cli`; the target `v0.159.1` is the release that uses `github.com/bborbe/vault`. Bumping agent to v0.159.1 and switching this repo's import together keeps the domain types identical and lets `go mod tidy` drop `vault-cli` completely.
`go.mod` currently requires `github.com/bborbe/vault-cli v0.192.0` and `github.com/bborbe/agent v0.154.0`; the target releases are `github.com/bborbe/vault v0.7.0` and `github.com/bborbe/agent v0.159.1`.
</context>

<requirements>
1. In every Go file that imports `github.com/bborbe/vault-cli/pkg/domain`, replace the import path with `github.com/bborbe/vault/pkg/domain` (keep any existing import alias, if present). The files are:
   - k8s/apis/agent.benjamin-borbe.de/v1/types.go
   - k8s/apis/agent.benjamin-borbe.de/v1/types_test.go
   - k8s/apis/agent.benjamin-borbe.de/v1/zz_generated.deepcopy.go
   - k8s/client/applyconfiguration/agent.benjamin-borbe.de/v1/trigger.go
   - pkg/handler/claim_absent_evict_test.go
   - pkg/handler/config_accepted_test.go
   - pkg/handler/ghost_current_job_internal_test.go
   - pkg/handler/ghost_current_job_test.go
   - pkg/handler/index_terminal_deferred_test.go
   - pkg/handler/index_terminal_reconcile_test.go
   - pkg/handler/index_terminal_seed_internal_test.go
   - pkg/handler/index_terminal_spawn_test.go
   - pkg/handler/lock_spawn_test.go
   - pkg/handler/lock_wiring.go
   - pkg/handler/park_succeeded.go
   - pkg/handler/plan_admission.go
   - pkg/handler/plan_admission_test.go
   - pkg/handler/probe_phase_gate_internal_test.go
   - pkg/handler/run_claim_gate_test.go
   - pkg/handler/start_queue_test.go
   - pkg/handler/success_record_test.go
   - pkg/handler/task_event_handler.go
   - pkg/handler/task_event_handler_claim_test.go
   - pkg/handler/task_event_handler_deferred_test.go
   - pkg/handler/task_event_handler_job_lookup_denied_test.go
   - pkg/handler/task_event_handler_permanent_skip_test.go
   - pkg/handler/task_event_handler_phases.go
   - pkg/handler/task_event_handler_pin_outside_pool_test.go
   - pkg/handler/task_event_handler_reconcile_refusal_internal_test.go
   - pkg/handler/task_event_handler_stage_filter_test.go
   - pkg/handler/task_event_handler_terminal_status_test.go
   - pkg/handler/task_event_handler_test.go
   - pkg/handler/task_reconcile_test.go
   - pkg/handler/terminal_gate_divergence.go
   - pkg/handler/terminal_gate_divergence_test.go
   - pkg/handler/vault_index_cache.go
   - pkg/handler/view_not_ready_pending_test.go
   - pkg/handler/window_start_gate_test.go
   - pkg/probe/probe.go
   - pkg/probe/probe_test.go
   - pkg/result_publisher.go
   - pkg/result_publisher_test.go
   - pkg/trigger_phases.go
   - pkg/trigger_phases_test.go
   Then, in `pkg/result_publisher_test.go`, add the `ctx` argument that `vault`'s `SetStatus(ctx context.Context, s TaskStatus) error` requires to the two close-out assertions (`ctx` is already in scope from the `ResultPublisher` `Describe`'s `BeforeEach`):
   - `Expect(fm.SetStatus(domain.TaskStatusAborted)).To(Succeed())` → `Expect(fm.SetStatus(ctx, domain.TaskStatusAborted)).To(Succeed())`
   - `Expect(withoutGate.SetStatus(domain.TaskStatusAborted)).NotTo(Succeed())` → `Expect(withoutGate.SetStatus(ctx, domain.TaskStatusAborted)).NotTo(Succeed())`
2. Run `go get github.com/bborbe/vault@v0.7.0 github.com/bborbe/agent@v0.159.1` and then `go mod tidy`, so `go.mod` requires `github.com/bborbe/vault v0.7.0` and `github.com/bborbe/agent v0.159.1` and no longer names `github.com/bborbe/vault-cli`. The agent bump also raises shared direct and indirect dependencies (e.g. `bborbe/*`, `ginkgo`/`gomega`, `golang.org/x/*`, `getsentry/sentry-go`, `google/pprof`) in `go.mod`/`go.sum`; that is expected — do not pin them back.
3. Add a `## Unreleased` section directly below the `# Changelog` preamble and above the newest `## vX.Y.Z` header (currently `## v0.76.0`) in `CHANGELOG.md`, with one bullet:
   `- refactor: **switch vault domain types from github.com/bborbe/vault-cli/pkg/domain to github.com/bborbe/vault/pkg/domain and bump github.com/bborbe/agent to v0.159.1.** Change set: the 44 Go files listed in requirement 1, `go.mod`, `go.sum`, the regenerated `mocks/` files, `CHANGELOG.md`.`
4. Before finishing, re-run the <verification> commands and confirm they pass; walk each summary bullet against the change. No new test is required: this is an import-path, signature and dependency swap with no new behavior, and the existing suite (run by `make precommit`'s `test` target) compiles and exercises the new `vault/pkg/domain` types; say so in your final message.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git
- Do NOT change runtime behavior and do NOT add, remove or rename any types or methods — the only production code change is the `pkg/domain` import path; the two `SetStatus` calls in `pkg/result_publisher_test.go` get the `ctx` argument `vault`'s signature requires (the exported API keeps its names and now carries `vault/pkg/domain` types; that is expected)
- Do NOT bump the version or create a tag
- Keep the pre-existing `exclude` block in `go.mod` — it predates this change; do not remove it
- Do NOT run `go mod vendor`
- Do NOT hand-edit `go.mod` or `go.sum`; let `go get` and `go mod tidy` write them
- Do NOT touch any file other than the Go imports, `go.mod`, `go.sum`, and `CHANGELOG.md`; `make precommit` rewrites `mocks/` itself (see next bullet) — do not hand-edit those files
- `make precommit` deletes and regenerates `mocks/`; no mocked interface changed, so no mock's method set changes. Leave the regenerated files as the pinned counterfeiter writes them — `mocks/config_resolver.go`, `mocks/job_watcher.go`, `mocks/success_lookup.go`, `mocks/success_store.go` and `mocks/task_event_handler.go` will be rewritten in the generator's current style because their checked-in copies came from a newer counterfeiter; do not hand-edit or try to restore them
- Existing tests must still pass
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — must pass.
- `! grep -rq 'github.com/bborbe/vault-cli' --include='*.go' .` — must succeed (no Go import left).
- `! grep -q 'github.com/bborbe/vault-cli' go.mod` — must succeed (module no longer required).
- `! grep -q 'github.com/bborbe/vault-cli' go.sum` — must succeed (go.sum cleaned).
- `grep -q 'github.com/bborbe/vault v0.7.0' go.mod` — must succeed.
- `grep -q 'github.com/bborbe/agent v0.159.1' go.mod` — must succeed.
- `grep -q '^## Unreleased' CHANGELOG.md` — must succeed.
- `awk '/^## /{sec=$0} /vault\/pkg\/domain/{print "sits under: " sec}' CHANGELOG.md` — must print `sits under: ## Unreleased`.
</verification>

---
status: completed
spec: [026-bug-capture-run-once-log-before-container-termination]
summary: 'Wired the per-Job log capture into the Job watcher and failure publish: watcher starts on Running pod and releases at terminal/delete, publisher composes the captured tail before the API fallback, with one shared capture built in main.go.'
execution_id: agent-task-executor-log-capture-exec-071-spec-026-capture-lifecycle-wiring
dark-factory-version: v0.198.17
created: "2026-11-30T17:25:00Z"
queued: "2026-11-30T17:01:35Z"
started: "2026-11-30T17:14:57Z"
completed: "2026-11-30T17:22:50Z"
---

# Wire the log capture into the pod and Job lifecycle and the failure publish

<summary>
- A failed Job's failure record now carries the log tail even when the container was already terminated by the deadline, because the tail was captured while the pod was running.
- The publish path uses the captured buffer when one exists and falls back to today's API read when it does not, so an executor restart or a pod that never ran behaves exactly as before.
- The captured text flows through the same redaction and fence step as the API-read text — there is still exactly one place where the tail is composed.
- The failure publish reads the buffer before releasing it, and releases it on every return path, including a failed publish.
- A capture starts when the Job's pod reaches Running and is released when the Job reaches a terminal state, on a successful Job, and when the pod is deleted.
- A healthy Job's success publish is unchanged: no tail block, no new write, no line from the publish itself; the capture still logs its own started/released diagnostics at V(1).
- The executor constructs one shared capture and hands it to both the watcher and the publisher, so both see the same per-Job buffer.
- Existing constructors keep working unchanged for every caller that does not pass a capture.
</summary>

<objective>
Connect the per-Job log capture to the two places that need it: the Job watcher starts a capture when a spawned Job's pod reaches Running and releases it at terminal state, and the failure publisher composes the captured tail in preference to the API read. This is the fix itself: the tail is in memory before the deadline terminates the container, so the failure record no longer reads as "no output" when it only means "log unreadable".
</objective>

<context>
Read these files in full before changing anything:

- `pkg/log_capture.go` — created by the previous prompt. Its `LogCapture` interface is `Start(ctx, taskID, namespace, podName, jobName)`, `Tail(jobName) (string, bool)`, `Release(jobName)`. `mocks/log_capture.go` (`FakeLogCapture`) is generated.
- `pkg/result_publisher.go` — read `NewResultPublisher`, the `resultPublisher` struct, `PublishFailure` / `publishFailure`, `PublishStoreMissFailure`, and `logTailBlock`. The last three are the whole change on this side. Note `logTailBlock` currently returns `""` when `pod == nil`; that guard stays, so the store-miss path keeps writing no tail.
- `pkg/job_watcher.go` — read `NewJobWatcher`, the `jobWatcher` struct, `HandleJob`, `HandlePod`, `handleSucceededJob`, `handleSucceeded`, `ownerJobName`, and `startNamespaceInformer` (its `AddPodEventHandler` block).
- `pkg/factory/factory.go` — `CreateJobWatcher`, the factory wrapper that `main.go` calls.
- `main.go` — the `resultPublisher := pkg.NewResultPublisher(...)` block and the `jobWatcher := factory.CreateJobWatcher(...)` block (the comment above it explains the handler is built first because the watcher needs its release handle).
- `pkg/result_publisher_log_tail_test.go` — `logTailFixture` / `newLogTailFixture()`; note it hardcodes the five-argument constructor, so it cannot inject the new option — build the publisher directly in the new file. `capturingSyncProducer` and `decodeUpdateFrontmatterCommand` are declared in `pkg/result_publisher_test.go` (same `package pkg_test`) — reuse them; do not duplicate them.
- `pkg/job_watcher_test.go` — the `JobWatcher` fixture: `fake.NewClientset()`, `pkg.NewEventHandlerConfig()` as the config provider, `pkg.NewTaskStore()`, `mocks.FakeResultPublisher`, and `pkg.NewJobWatcher(fakeKubeClient, "test-ns", provider, store, publisher, nil, currentDateTime)`. Follow it.
- `pkg/glog_capture_test.go` — `captureGlogStderr`, if you assert a log line.
- `docs/log-capture.md` does not exist yet; the next prompt writes it. Do not create it here.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-functional-options-pattern.md` — the `WithXxx` option shape used by `pkg/handler`
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2 / Gomega conventions
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md` — `event=` key=value style and V-levels
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `errors.Wrapf(ctx, err, ...)`, never `fmt.Errorf`

Verified facts (do not re-derive):
- `NewResultPublisher(syncProducer, topicPrefix, currentDateTime, claimRefClientFactory, podLogReader)` appears 19 times — 18 call sites plus the definition (production plus tests); `NewJobWatcher(kubeClient, namespace, configProvider, taskStore, publisher, claimReleaser, currentDateTimeGetter)` appears 11 times — 10 call sites plus the definition. Both gain an optional functional-option parameter, so every existing call site compiles unchanged and no test fixture is rewritten.
- `pkg/handler` already uses the `WithXxx` option shape (`handler.WithClaimClientFactory`, `handler.WithPodQuotaLimiter`, `handler.WithVaultAliases`); this is the established pattern in this repo, not a new one.
- `NewJobWatcher` seeds `watched[namespace]` and `synced[namespace]` to true for its own namespace, so `namespaceReady("test-ns")` is true in the existing watcher fixture.
- `ownerJobName(pod)` returns the owning Job's name or `""`.
- `handleSucceeded` publishes `PublishClearCurrentJob` and then deletes the store entry; `handleSucceededJob` calls it only when the task is still in the store, and before that calls `MarkSucceeded` (only when `job.Status.CompletionTime != nil`) and `releaseSucceededJobClaim` (always).
- `HandlePod` currently begins with the `namespaceReady` early return, then the `agent.benjamin-borbe.de/task-id` label parse.
- `mocks.FakeLogCapture` exposes `StartCallCount()`, `StartArgsForCall(int) (context.Context, lib.TaskIdentifier, string, string, string)`, `TailReturns(string, bool)`, `ReleaseCallCount()`, `ReleaseArgsForCall(int) string`.
- `capturingSyncProducer` and `decodeUpdateFrontmatterCommand` are declared in `pkg_test` files, so a new `pkg_test` file can use them directly.
</context>

<requirements>
1. **`pkg/result_publisher.go` — add the option and the field.**

   ```go
   // ResultPublisherOption configures a ResultPublisher.
   type ResultPublisherOption func(*resultPublisher)

   // WithResultPublisherLogCapture makes the publisher compose a failure's log
   // tail from the per-Job capture when one exists, falling back to the
   // PodLogReader otherwise. A nil capture leaves every publish exactly as it was
   // before the capture.
   func WithResultPublisherLogCapture(capture LogCapture) ResultPublisherOption {
   	return func(p *resultPublisher) { p.logCapture = capture }
   }
   ```

   Add the field to `resultPublisher`, next to `podLogReader`:

   ```go
   	// logCapture holds the running Job pod's log, captured while the container
   	// ran. It is consulted before podLogReader because by publish time the
   	// container is terminated and the API refuses the read. Nil means no capture
   	// is wired and every publish behaves exactly as before.
   	logCapture LogCapture
   ```

   Change the signature to `func NewResultPublisher(syncProducer libkafka.SyncProducer, topicPrefix base.TopicPrefix, currentDateTime libtime.CurrentDateTimeGetter, claimRefClientFactory ClaimRefClientFactory, podLogReader PodLogReader, opts ...ResultPublisherOption) ResultPublisher` and apply the options to the constructed struct before returning it. Extend the constructor's doc comment with one sentence: a nil capture (the default) leaves the tail behaviour exactly as before.

2. **`pkg/result_publisher.go` — rewrite `logTailBlock` to consult the capture first.** Replace the body (keep the function name, parameters and the fence/redaction tail of the function) with:

   ```go
   func (p *resultPublisher) logTailBlock(
   	ctx context.Context,
   	task lib.Task,
   	jobName string,
   	pod *corev1.Pod,
   ) string {
   	if p.podLogReader == nil && p.logCapture == nil {
   		return ""
   	}
   	if pod == nil {
   		return ""
   	}
   	tail := ""
   	buffered := false
   	if p.logCapture != nil {
   		if captured, ok := p.logCapture.Tail(jobName); ok {
   			tail, buffered = captured, true
   		}
   	}
   	if !buffered {
   		if p.podLogReader == nil {
   			return ""
   		}
   		read, err := p.podLogReader.Tail(ctx, pod.Namespace, pod.Name)
   		if err != nil {
   			glog.V(1).Infof(
   				"event=log_tail_unavailable task=%s job=%s pod=%s/%s error=%v",
   				task.TaskIdentifier, jobName, pod.Namespace, pod.Name, err,
   			)
   			return ""
   		}
   		tail = read
   	}
   	tail = strings.TrimRight(redactLog(tail), "\n")
   	if tail == "" {
   		return ""
   	}
   	fence := logFence(tail)
   	return "\n- **Log tail:**\n\n" + fence + "\n" + tail + "\n" + fence + "\n"
   }
   ```

   Update the doc comment: the capture is consulted first because the container is terminated by publish time; the API read is the fallback for a capture that never started (an executor restart, a pod that never reached Running); a capture that exists but holds no output yields no block and does not fall back; redaction and fencing are unchanged and happen here, so there is still exactly one composition point. Keep the existing `event=log_tail_unavailable` line byte-identical.

3. **`pkg/result_publisher.go` — release the capture on every failure-publish return path.** Make the first statements of `publishFailure` be:

   ```go
   	if p.logCapture != nil {
   		defer p.logCapture.Release(jobName)
   	}
   ```

   This sits above the dedupe check on purpose: a deduped, an erroring and a successful publish all release, and the buffer is read (by `logTailBlock`, later in the same call) before the deferred release runs. Add a comment saying exactly that: the read must happen while the entry exists, and the deferred release is what makes the entry disappear once the publish returns.

4. **`pkg/job_watcher.go` — add the option and the field.** Mirror requirement 1:

   ```go
   // JobWatcherOption configures a JobWatcher.
   type JobWatcherOption func(*jobWatcher)

   // WithJobWatcherLogCapture makes the watcher start a log capture when a
   // spawned Job's pod reaches Running and release it when the Job reaches a
   // terminal state. A nil capture leaves the watcher's behaviour unchanged.
   func WithJobWatcherLogCapture(capture LogCapture) JobWatcherOption {
   	return func(w *jobWatcher) { w.logCapture = capture }
   }
   ```

   Add `logCapture LogCapture` to the `jobWatcher` struct with a comment that it is nil when no capture is wired, and extend `NewJobWatcher` with `opts ...JobWatcherOption`, applying each option to `w` before returning.

5. **`pkg/job_watcher.go` — start a capture when a pod reaches Running.** In `HandlePod`, reorder so the task-id label is parsed first, then the capture starts, then the existing `namespaceReady` gate runs:

   ```go
   func (w *jobWatcher) HandlePod(ctx context.Context, pod *corev1.Pod) {
   	taskIDStr, ok := pod.Labels["agent.benjamin-borbe.de/task-id"]
   	if !ok || taskIDStr == "" {
   		return
   	}
   	taskID := lib.TaskIdentifier(taskIDStr)

   	// Started ahead of the cache-sync barrier below: the initial LIST delivers
   	// pods while the informer is still draining, and a pod already Running in
   	// that window is exactly the one the deadline will terminate first. Starting
   	// a capture reads no cache, and Start is idempotent per job name.
   	if pod.Status.Phase == corev1.PodRunning && w.logCapture != nil {
   		if jobName := ownerJobName(pod); jobName != "" {
   			w.logCapture.Start(ctx, taskID, pod.Namespace, pod.Name, jobName)
   		}
   	}

   	if !w.namespaceReady(libk8s.Namespace(pod.Namespace)) {
   		return
   	}
   	// ... the rest of the existing body unchanged, EXCEPT the task-id label
   	// parse that now sits above the gate: delete those two lines (taskIDStr and
   	// taskID are already declared) or the file will not compile ...
   ```

   The failure classification and store logic below the gate stay byte-identical.

6. **`pkg/job_watcher.go` — release at terminal state and on pod deletion.** Add a helper:

   ```go
   // releaseLogCapture stops the log capture for jobName, if one is running. It is
   // idempotent: the failure path already releases inside PublishFailure, so this
   // call is the success path's release and the cleanup for a failure that never
   // published (a stale re-delivery whose task left the store).
   func (w *jobWatcher) releaseLogCapture(jobName string) {
   	if w.logCapture == nil || jobName == "" {
   		return
   	}
   	w.logCapture.Release(jobName)
   }
   ```

   Then:
   - in `HandleJob`, inside the `if IsJobFailed(job)` branch, call `w.releaseLogCapture(job.Name)` immediately after `w.handleTerminal(...)`;
   - in `HandleJob`, inside the `if IsJobSucceeded(job)` branch, call `w.releaseLogCapture(job.Name)` immediately after `w.handleSucceededJob(...)`;
   - in `startNamespaceInformer`, extend the pod informer's `cache.ResourceEventHandlerFuncs` with a `DeleteFunc` that type-asserts `*corev1.Pod` and calls `w.releaseLogCapture(ownerJobName(pod))`. A tombstone object is unwrapped when its `Obj` is a `*corev1.Pod` and released the same way — a tombstone is exactly the informer-gap delivery this row targets, so skipping it would disable the fallback in the one case it exists for. Exercise the registered `DeleteFunc` directly in spec (m): invoke it with a deleted pod and assert one release, then invoke it with a `cache.DeletedFinalStateUnknown` wrapping the same pod and assert a second release for the same Job name (Release is idempotent, so assert the call count, not the buffer state).

7. **`pkg/factory/factory.go` — thread the capture through the factory.** Add `logCapture pkg.LogCapture` as the last parameter of `CreateJobWatcher` and pass `pkg.WithJobWatcherLogCapture(logCapture)` as the last argument of `pkg.NewJobWatcher(...)`. This wrapper has exactly one call site, so an explicit parameter is right here.

8. **`main.go` — construct one shared capture and wire it to both consumers.** Immediately before the `resultPublisher := pkg.NewResultPublisher(...)` block:

   ```go
   	logCapture := pkg.NewLogCapture(kubeClient)
   ```

   Pass `pkg.WithResultPublisherLogCapture(logCapture)` as the last argument of `pkg.NewResultPublisher(...)`, and pass `logCapture` as the last argument of the `factory.CreateJobWatcher(...)` call. Do not construct a second capture anywhere.

9. **Create `pkg/log_capture_wiring_test.go`** (`package pkg_test`). One top-level node: `var _ = Describe("log capture wiring", func() { ... })`. In this `pkg_test` file use `&mocks.FakeLogCapture{}` throughout (the internal file in spec (m) must not import `mocks` — see spec m); for the ordering assertion in spec (d) set `capture.TailCalls(func(jobName string) (string, bool) { calls = append(calls, "tail"); return "buffered", true })` and `capture.ReleaseCalls(func(jobName string) { calls = append(calls, "release") })` on a `calls []string` declared in the `BeforeEach` (reset per spec, so spec (d)'s exact-equality assertion cannot see a sibling spec's appends) — the generated fake records cross-method order through the `*Calls` hooks, and the testing guide forbids a hand-written fake for an interface that already has a generated one. Write exactly these twelve specs here:

   a. `It("composes the buffered tail when the capture has one", ...)` — publisher built with `pkg.WithResultPublisherLogCapture(capture)` where `Tail` returns `"blocked on https://example.invalid/x"` and `true`; the fake reader returns `"from-the-api"`. Publish a failure; assert the decoded `## Failure` body contains `blocked on https://example.invalid/x` and does **not** contain `from-the-api`.

   b. `It("falls back to the API read when no capture exists", ...)` — same publisher, capture `Tail` returns `("", false)`; assert the body contains `from-the-api`. This is the pre-fix behaviour, unchanged.

   c. `It("redacts the buffered tail before composition", ...)` — capture `Tail` returns `"ANTHROPIC_AUTH_TOKEN=zz99887766554\nstill here\n"`; assert the composed body does not contain `zz99887766554`, does contain `<redacted>`, and still contains `still here`.

   d. `It("reads the buffer before releasing the capture", ...)` — assert `calls` equals `[]string{"tail", "release"}` after a successful publish, and that the composed body carried the buffered text (so the read happened while the entry existed).

   e. `It("releases the capture when the publish fails", ...)` — build the publisher with a failing sync producer (follow the existing failing-producer pattern in `pkg/result_publisher_test.go`), a capture returning `("buffered", true)`; assert `PublishFailure` returns an error and `calls` still ends with `"release"`.

   f. `It("carries the buffered tail for the crashed class", ...)` — reason `"pod_crash_no_stdout (Error/1)"` (a non-zero container exit, not a deadline kill), capture present; assert the body contains the buffered text and the reason line is unchanged.

   g. `It("starts a capture when the pod is running", ...)` — watcher built with `pkg.WithJobWatcherLogCapture(&mocks.FakeLogCapture{})`; call `HandlePod` with a `corev1.Pod` in `corev1.PodRunning` carrying the task-id label and an ownerRef `Kind: "Job"`, `Name: "job-1"`; assert `StartCallCount() == 1` and that `StartArgsForCall(0)` carries the task id, the namespace, the pod name and `job-1`.

   h. `It("starts no capture for a pending pod", ...)` — the same pod with `corev1.PodPending`; assert `StartCallCount() == 0`.

   i. `It("releases the capture when the job succeeds without publishing a failure", ...)` — `HandleJob` with a Job carrying the `JobComplete` condition and a task in the store; assert `PublishFailureCallCount() == 0`, `PublishClearCurrentJobCallCount() == 1`, and `ReleaseCallCount() == 1` with the Job's name. This is the success-path negative control: no tail block is composed because no failure body is written at all.

   j. `It("releases the capture when the job fails", ...)` — `HandleJob` with a Job carrying the `JobFailed` condition and the task stored (`taskStore.Store(testTaskID, testTask)`, as in spec i); assert `ReleaseCallCount() >= 1` for the Job's name and that `PublishFailureCallCount() == 1`. Without the stored task the publish takes the store-miss path, so the call count is not deterministic.

   k. `It("writes no block when the capture exists but is empty", ...)` — capture `Tail` returns `("", true)`; the fake reader returns `"from-the-api"`. Assert the body has no `- **Log tail:**` block and does **not** contain `from-the-api` — an existing-but-empty buffer must not fall back.

   l. `It("starts the capture ahead of the cache-sync gate", ...)` — call `HandlePod` with the Running pod in a namespace the watcher does not track (`other-ns`); assert `StartCallCount() == 1` even though the handler returns at the `namespaceReady` gate. This is the before/after discriminator for requirement 5's reorder.

   m. **Spec (m) lives in a second file, `pkg/log_capture_wiring_internal_test.go` (`package pkg`).** The registered handler is reachable only from inside the package: `NewJobWatcher(...)` returns the interface, and `newNamespaceInformer` is an unexported field. That file declares `var _ = Describe("log capture wiring (pod delete handler)", func() { ... })` with one spec: `It("releases the capture when the pod is deleted", ...)` — build the watcher with the checked assertion `jw, ok := NewJobWatcher(...).(*jobWatcher); Expect(ok).To(BeTrue())`, and pass a hand-written `recordingLogCapture` declared in this file (mutex-guarded `released []string`; `Start` and `Tail` no-ops, `Release` appends) via `WithJobWatcherLogCapture(capture)` — **do not import `mocks` here**: `mocks` imports `pkg` (every generated fake ends with `var _ pkg.X = new(FakeX)`), so an internal `package pkg` test importing it fails with `import cycle not allowed in test`; this is why `fakeResultPublisher` is hand-written in `pkg/job_watcher_internal_test.go`. Assign `jw.newNamespaceInformer = func(kubernetes.Interface, libk8s.Namespace) (jobWatcherNamespaceInformer, error) { return &handlerRecordingInformer{...}, nil }` (a local fake implementing the interface that stores the `cache.ResourceEventHandler` passed to `AddPodEventHandler`), call `jw.startNamespaceInformer(ctx, "test-ns")`, then invoke the stored handler's `DeleteFunc` — assert the stored handler to `cache.ResourceEventHandlerFuncs` with the checked two-value form and call its `DeleteFunc` — with a pod whose ownerRef names `job-1`; assert `len(capture.released) == 1` and `capture.released[0] == "job-1"`. Then invoke the same `DeleteFunc` with a `cache.DeletedFinalStateUnknown{Obj: pod}` tombstone and assert a second release for the same Job name. Internal `package pkg` Ginkgo files register into the same suite (`pkg/suite_test.go` is the only `RunSpecs`), so the focus still counts 13 specs — do not change the `Ran 13 of` assertion.

   For the watcher specs, build the fixture exactly as `pkg/job_watcher_test.go` does — including its own `testTaskID`/`testTask` locals, which are closure-scoped inside that file's `Describe("JobWatcher")` and are NOT visible from the new file, so spec (j)'s `taskStore.Store(testTaskID, testTask)` needs them declared here — as do `makeJob`, `failedCondition` and `succeededCondition`, which are closure-scoped there too and must be re-declared or inlined — and add `pkg.WithJobWatcherLogCapture(capture)` as the last argument.

10. **Do not change** `PublishFailure`'s five parameters, `PublishStoreMissFailure`'s signature, the zombie sweeper, `PublishClearCurrentJob`, or any other publish method. Do not add a metric, a config field, a CRD field, or an environment variable. Do not change `ZombieJobTimeoutSeconds` / `RunBudgetSeconds` semantics. The deferred release in requirement 3 lives in the shared `publishFailure`, so `PublishStoreMissFailure` and the zombie sweeper release too — intentional: both carry a nil pod, so `logTailBlock` writes no tail, and `Release` is idempotent, so a repeated release for the same job is a no-op. It is not a no-op when a capture exists: the sweeper's publish for a still-running Job does stop that Job's capture. Leave that as it is — the spec freezes the sweeper and Desired Behavior 4 stops the capture on any failure publish. Do not pass the sweeper a pod and do not add a second release path.

11. Before finishing, re-run `<verification>` and walk requirements 1-10 against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `ROOTDIR=/workspace make precommit` must exit 0.
- `PublishFailure` keeps its current signature — five parameters including `pod *corev1.Pod`. The capture adds no parameter and no new call site; `logTailBlock` consults the per-Job capture registry before the unchanged `PodLogReader.Tail` fallback.
- `logTailBlock` remains the single composition point; redaction happens there, before the section string is built. Do not add a second composition path and do not redact anywhere else.
- The success path and the `log_tail_unavailable` log line (when the fallback read fails) are unchanged in behaviour. Do not touch `PublishClearCurrentJob`.
- The capture is driven by pod lifecycle, never by a timer of its own. Do not read `EffectiveRunDeadlineSeconds()`, `ActiveDeadlineSeconds`, `ZombieJobTimeoutSeconds` or `RunBudgetSeconds` in any new code.
- The zombie sweeper is untouched: it publishes with a nil pod and never deletes a pod. Do not modify `pkg/zombie_sweeper.go`.
- No new RBAC: `pods/log` is already granted to the executor.
- Per-Job capture memory is bounded by `logTailMaxBytes`; the number of concurrent captures is bounded by the number of running Jobs the executor tracks. Do not add a cache, a pool, or a second registry.
- No new config field, environment variable, feature flag, CRD field, or Prometheus metric. Observability is log-only: `event=log_capture_started`, `event=log_capture_released`, `event=log_capture_unavailable`, `event=log_capture_stream_error`.
- Errors: `errors.Wrapf(ctx, err, ...)` from `github.com/bborbe/errors`; never `fmt.Errorf`. A capture failure must never fail a publish.
- Ginkgo/Gomega v2 for every spec. Do not rewrite existing fixtures to pass the new option — the option is additive on purpose.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — exits 0.
- `go test ./pkg/ -run TestPkg -v -args -ginkgo.focus='log capture' > /tmp/logcapwire.out 2>&1; grep -q 'Ran 13 of' /tmp/logcapwire.out && grep -q 'SUCCESS!' /tmp/logcapwire.out` — exits 0 only when exactly thirteen focused specs ran **and** all passed. Write the output to the file first: `grep -q` exits at the first match and the resulting SIGPIPE through `tee` can truncate the file before `SUCCESS!` is written, failing a passing run. Never put `--` before `-ginkgo.focus`. The focus uses a space so it does not match the previous prompt's `logCapture` specs.
- `grep -n 'p.logCapture.Tail(jobName)' pkg/result_publisher.go` — prints the line (the capture is consulted).
- `grep -n 'defer p.logCapture.Release(jobName)' pkg/result_publisher.go` — prints the line (release on every return path).
- `test "$(grep -c 'func WithResultPublisherLogCapture' pkg/result_publisher.go)" -eq 1 && test "$(grep -c 'func WithJobWatcherLogCapture' pkg/job_watcher.go)" -eq 1` — one option per constructor; the names must differ because both files are in package pkg and Go has no function overloading.
- `grep -n 'pkg.WithResultPublisherLogCapture(logCapture)' main.go` — prints the line (the publisher gets the shared capture).
- `grep -n 'logCapture := pkg.NewLogCapture(kubeClient)' main.go` — prints the line, and `test "$(grep -c 'NewLogCapture(' main.go)" -eq 1` — exactly one capture is constructed.
- `grep -n 'logCapture,' main.go` — prints the argument passed to `factory.CreateJobWatcher`.
- `grep -n 'w.logCapture.Start(ctx, taskID, pod.Namespace, pod.Name, jobName)' pkg/job_watcher.go` — prints the line (the capture starts on a Running pod).
- `grep -n 'w.releaseLogCapture(job.Name)' pkg/job_watcher.go` — prints two lines (failed and succeeded branches).
- `grep -n 'DeleteFunc' pkg/job_watcher.go` — prints the pod informer's delete handler.
- `test "$(grep -c 'mocks' pkg/log_capture_wiring_internal_test.go)" -eq 0` — the `package pkg` file does not import `mocks` (import cycle).
- `sed -n '/^\tPublishFailure($/,/^\t) error$/p' pkg/result_publisher.go | grep -cE '^\t\t[a-z]'` — prints `5`: the frozen five-parameter signature is unchanged.
- `test -f pkg/log_capture.go && ! grep -q 'EffectiveRunDeadlineSeconds' pkg/log_capture.go pkg/job_watcher.go pkg/result_publisher.go` — the capture is driven by pod lifecycle, not by a deadline (the `test -f` keeps the check from passing vacuously if prompt 1's file is absent).
</verification>

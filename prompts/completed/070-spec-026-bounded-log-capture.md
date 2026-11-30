---
status: completed
spec: [026-bug-capture-run-once-log-before-container-termination]
summary: Added bounded per-Job pod log capture (LogCapture + logTailBuffer) with Kubernetes follow stream, generated fake, and 8 passing focused specs.
execution_id: agent-task-executor-log-capture-exec-070-spec-026-bounded-log-capture
dark-factory-version: v0.198.17
created: "2026-11-30T17:20:00Z"
queued: "2026-11-30T17:01:27Z"
started: "2026-11-30T17:07:05Z"
completed: "2026-11-30T17:14:56Z"
---

# Capture a running Job pod's log into a bounded per-Job buffer

<summary>
- A new component streams one running Job pod's log while the container still runs, so the output survives the deadline that later terminates it.
- Each Job's capture keeps only its most recent output — the last 200 lines and the last 64 KiB — so a runaway log cannot grow the executor's memory.
- The capture is keyed by Job name, so the failure-publish path can ask for "this Job's tail" without knowing anything about the pod's lifecycle.
- Releasing a Job's capture stops its stream and drops its buffer, and releasing twice is harmless.
- Starting a capture twice for the same Job opens one stream, not two.
- When the stream cannot be opened at all, the capture marks itself absent so the caller falls back to today's read and logs one diagnostic line.
- A capture is never created for a pod that has not reached Running, so a Job that never runs behaves exactly as today.
- Nothing is wired into the failure-publish path yet; this prompt builds and proves the buffer in isolation.
</summary>

<objective>
Add a bounded, per-Job log capture to the `pkg` package: it streams a running pod's log through the Kubernetes log API into a ring buffer holding the most recent `logTailMaxLines` lines / `logTailMaxBytes` bytes, exposes that buffer by Job name, and releases the stream and the buffer on demand. This is the data source the failure publish will read in the next prompt; the deadline can no longer make the tail unreadable, because the tail is already in memory by then.
</objective>

<context>
Read these files in full before changing anything:

- `pkg/pod_log_reader.go` — the existing read path. `logTailMaxLines` (200) and `logTailMaxBytes` (64 * 1024) are already declared there as package-level untyped constants. **Reuse them; do not redeclare them.** `podLogReader.Tail` is the fallback the next prompt keeps unchanged.
- `pkg/result_publisher.go` — `logTailBlock` (the single composition point: it trims, redacts with `redactLog`, and fences with `logFence`). **Do not modify this file in this prompt.** It is the consumer that prompt 2 changes.
- `pkg/job_watcher.go` — `HandlePod`, `ownerJobName`, `startNamespaceInformer`. These are the future callers (prompt 2). **Do not modify this file in this prompt.**
- `pkg/log_redactor.go` — redaction is applied at composition, not here. The capture stores raw container output; the composition point redacts it. Do not redact inside the capture.
- `pkg/pod_log_reader_internal_test.go` — the repo's `fake.NewClientset()` + `k8stesting "k8s.io/client-go/testing"` reactor pattern for the pod-log subresource, including its `logReactor` helper (which lives in `package pkg`, so a `package pkg_test` file cannot call it and must declare its own reactor inline). Copy the helper's checked-assertion form.
- `pkg/glog_capture_test.go` — `captureGlogStderr(fn func()) string`, the helper that captures glog output. It lives in `package pkg_test`, so only a `package pkg_test` file can use it.
- `pkg/suite_test.go` — `TestPkg` is the only suite entry point. Specs declared in `package pkg` and `package pkg_test` both register into that one Ginkgo tree, which is why `go test ./pkg/ -run TestPkg -args -ginkgo.focus=...` sees both.

Coding-plugin guides (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — Ginkgo v2 / Gomega conventions
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md` — `event=` key=value log style and V-levels
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-mocking-guide.md` — counterfeiter directive and fake usage
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-concurrency-patterns.md` — one goroutine per unit of work, cancellation, mutex-guarded state
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-context-cancellation-in-loops.md` — bounding a long-lived stream with a cancellable context
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-licensing-guide.md` — the BSD header every new file carries

Verified facts (do not re-derive):
- `logTailMaxLines` and `logTailMaxBytes` are untyped constants in `pkg/pod_log_reader.go`; `logTailMaxLines` compares directly against `int` values and needs `int64(logTailMaxLines)` only for `PodLogOptions.TailLines`.
- `client.CoreV1().Pods(namespace).GetLogs(name, opts).Stream(ctx)` returns `(io.ReadCloser, error)`.
- `corev1.PodLogOptions` has `Follow bool`, `TailLines *int64`, `LimitBytes *int64`.
- The fake clientset serves a reactor's `&runtime.Unknown{Raw: []byte(...)}` as the HTTP body and `(true, nil, err)` as a stream-open failure; with no reactor it serves the literal `fake logs`. The log action carries no pod name (`GenericActionImpl` has no name field), so assert the pod name through a wrapped error, never through the action.
- `golangci-lint` runs `forcetypeassert`, and only `dupl`, `errcheck`, `unparam` and `gosec` are excluded for `_test.go` files — so every type assertion in the new tests uses the checked two-value form (`if v, ok := x.(T); ok { ... }`), exactly as `logReactor` does.
- `captureGlogStderr` sets `-logtostderr=true` and `-v=2` for the duration of `fn`, so a V(1) line is captured.
- The repo's Go directive is `go 1.27.4`, so `context.WithoutCancel` is available.
</context>

<requirements>
1. **Create `pkg/log_capture.go`** (`package pkg`, BSD license header copied from a sibling file, no `//go:build` tag).

2. **Declare the interface and its fake directive** above the implementation. Use exactly:

   ```go
   //counterfeiter:generate -o ../mocks/log_capture.go --fake-name FakeLogCapture . LogCapture

   // LogCapture streams a running Job pod's log into a bounded per-Job buffer so a
   // failure publish can compose a tail after the container has already terminated.
   // It is keyed by Job name because that is the only identity the publish path
   // carries: PublishFailure receives the Job name and the pod, never a task id.
   type LogCapture interface {
   	// Start begins streaming the pod's log for jobName. It is idempotent per job
   	// name: a second call while a stream is live is a no-op. An empty jobName or
   	// podName is ignored.
   	Start(ctx context.Context, taskID lib.TaskIdentifier, namespace, podName, jobName string)
   	// Tail returns the most recent buffered output for jobName. ok is false when
   	// no capture exists for that job — never started, already released, or the
   	// stream could not be opened — and the caller must then fall back to its own
   	// read. ok is true with an empty string when the capture exists but the
   	// container has produced no output yet.
   	Tail(jobName string) (string, bool)
   	// Release stops the stream for jobName and drops its buffer. It is
   	// idempotent: a second release for the same job is a no-op.
   	Release(jobName string)
   }
   ```

3. **Implement the bounded buffer** as an unexported type in the same file:

   ```go
   // logTailBuffer holds the most recent lines of one Job pod's log, bounded by
   // both logTailMaxLines and logTailMaxBytes. It keeps the NEWEST output: a long
   // run drops its oldest lines. A server-side byte cap would do the opposite —
   // it stops the stream at the cap — which is why the bound lives here.
   type logTailBuffer struct {
   	mu    sync.Mutex
   	lines []string
   	bytes int
   }

   // Append records one log line and drops the oldest lines until the buffer is
   // within both bounds. The last remaining line is never dropped, so a single
   // line longer than logTailMaxBytes still yields a tail rather than an empty one.
   func (b *logTailBuffer) Append(line string) {
   	b.mu.Lock()
   	defer b.mu.Unlock()
   	b.lines = append(b.lines, line)
   	b.bytes += len(line) + 1
   	for len(b.lines) > 1 && (len(b.lines) > logTailMaxLines || b.bytes > logTailMaxBytes) {
   		b.bytes -= len(b.lines[0]) + 1
   		b.lines = b.lines[1:]
   	}
   }

   // Snapshot returns the buffered lines joined with newlines and no trailing
   // newline. The caller trims and fences the result.
   func (b *logTailBuffer) Snapshot() string {
   	b.mu.Lock()
   	defer b.mu.Unlock()
   	return strings.Join(b.lines, "\n")
   }
   ```

   `bytes` counts `len(line)+1` per line so the joined snapshot (which has one separator fewer) can never exceed `logTailMaxBytes`.

4. **Declare the stream seam and the registry state.** The seam exists so a spec can supply a reader whose cancellation is observable without an API server:

   ```go
   // podLogStreamer opens one pod's log stream. The production streamer is built
   // from the Kubernetes client; a spec supplies its own so a cancelled stream can
   // be observed deterministically.
   type podLogStreamer func(ctx context.Context, namespace, podName string) (io.ReadCloser, error)

   type logCaptureEntry struct {
   	buffer *logTailBuffer
   	cancel context.CancelFunc
   }

   type logCapture struct {
   	openStream podLogStreamer
   	mu         sync.Mutex
   	entries    map[string]*logCaptureEntry
   }
   ```

5. **Implement the two constructors:**

   ```go
   // NewLogCapture creates a LogCapture that streams through client. It needs the
   // pods/log grant the executor already holds; without it every stream open fails
   // and every capture marks itself absent.
   func NewLogCapture(client kubernetes.Interface) LogCapture {
   	return newLogCaptureWithStreamer(newClientLogStreamer(client))
   }

   func newLogCaptureWithStreamer(openStream podLogStreamer) LogCapture {
   	return &logCapture{
   		openStream: openStream,
   		entries:    map[string]*logCaptureEntry{},
   	}
   }

   // newClientLogStreamer returns the production streamer. The request carries
   // Follow and TailLines only. LimitBytes is deliberately NOT set: the kubelet
   // ends a follow stream at that cap, so the buffer would hold the FIRST bytes of
   // the log instead of the last (kubectl refuses --follow together with
   // --limit-bytes for the same reason). The byte bound is the ring buffer's
   // logTailMaxBytes.
   func newClientLogStreamer(client kubernetes.Interface) podLogStreamer {
   	return func(ctx context.Context, namespace, podName string) (io.ReadCloser, error) {
   		tailLines := int64(logTailMaxLines)
   		return client.CoreV1().Pods(namespace).
   			GetLogs(podName, &corev1.PodLogOptions{
   				Follow:    true,
   				TailLines: &tailLines,
   			}).
   			Stream(ctx)
   	}
   }
   ```

6. **Implement `Start`:**
   - return immediately when `jobName == "" || podName == ""`;
   - build the stream context with `context.WithCancel(context.WithoutCancel(ctx))` — the caller's context is an informer context that dies with the watcher, while the stream must outlive one pod event;
   - take the mutex; if an entry already exists for `jobName`, unlock, call the `cancel` created by **this** call (the unused one — never the live entry's `cancel`), and return (idempotent, one stream per job);
   - insert the entry **before** starting the goroutine, so a `Tail` that races the goroutine still sees the capture;
   - log exactly one line at V(1): `event=log_capture_started task=%s job=%s pod=%s/%s`;
   - `go c.stream(streamCtx, entry, taskID, namespace, podName, jobName)`.

7. **Implement the streaming loop** `func (c *logCapture) stream(ctx context.Context, entry *logCaptureEntry, taskID lib.TaskIdentifier, namespace, podName, jobName string)`:
   - open the stream through `c.openStream`; on error log exactly one line at V(1) `event=log_capture_unavailable task=%s job=%s pod=%s/%s error=%v` and then remove this entry (see requirement 8), so the publish path falls back to today's read; return;
   - `defer func() { _ = stream.Close() }()` immediately after a successful open — the deferred close is what a spec observes as "the stream stopped";
   - scan with `bufio.NewScanner(stream)` and `scanner.Buffer(make([]byte, 0, 64*1024), logTailMaxBytes)`, calling `entry.buffer.Append(scanner.Text())` for every line;
   - after the loop: when `scanner.Err() != nil` **and** `ctx.Err() == nil`, log one line at V(1) `event=log_capture_stream_error task=%s job=%s pod=%s/%s error=%v`. When the loop ended because the context was cancelled (a release, the normal path), log nothing.

8. **Implement `forget`**, which removes the entry only when it is still the same entry. A release may already have removed it, and a later start may already have replaced it; in both cases the newer entry must survive:

   ```go
   func (c *logCapture) forget(jobName string, entry *logCaptureEntry) {
   	c.mu.Lock()
   	defer c.mu.Unlock()
   	if c.entries[jobName] == entry {
   		delete(c.entries, jobName)
   	}
   }
   ```

   `stream` calls `c.forget(jobName, entry)` on the open-failure path.

9. **Implement `Tail` and `Release`** exactly:
   - `Tail`: take the registry mutex, read the entry, unlock, then `return entry.buffer.Snapshot(), true`; `("", false)` when absent. The registry mutex and the buffer mutex are separate and are never nested.
   - `Release`: take the registry mutex, delete the entry when present, unlock; return when absent; otherwise call `entry.cancel()` and log one line at V(1): `event=log_capture_released job=%s`. Do not wait for the goroutine: the cancelled stream closes, the loop exits, and the buffer is dropped with the entry.

10. **Create `pkg/log_capture_internal_test.go`** (`package pkg`, so it can use the unexported buffer, the seam constructor and the constants). One top-level node: `var _ = Describe("logCapture", func() { ... })`. Declare a small `countingReadCloser` type in this file for spec (d). Write exactly these six specs:

    a. `It("bounds the buffer to the last logTailMaxLines lines", ...)` — append 250 distinct lines (`fmt.Sprintf("line-%03d", i)`); assert `strings.Split(buffer.Snapshot(), "\n")` has `logTailMaxLines` entries, the first is `line-050` and the last is `line-249`.

    b. `It("bounds the buffer to the last logTailMaxBytes bytes", ...)` — append 200 distinct lines of 401 bytes each (`fmt.Sprintf("line-%03d-", i) + strings.Repeat("x", 392)`); assert `len(buffer.Snapshot())` is `BeNumerically("<=", logTailMaxBytes)`, the snapshot does not contain `line-000-`, and it ends with the `line-199-` line. This is the spec that fails a buffer which keeps the first bytes instead of the last.

    c. `It("serves the buffered text for the job", ...)` — build the capture with `newLogCaptureWithStreamer` returning a reader over `"blocked on https://example.invalid/x\n"`; `Start`; then `Eventually` on `Tail("job-1")` until the returned text contains `blocked on https://example.invalid/x`. Do NOT stop at `ok` being true: `Start` inserts the registry entry before the goroutine reads anything, so an `ok`-only barrier returns immediately against an empty buffer and the assertion races the goroutine. Write it as `Eventually(func() string { text, ok := capture.Tail("job-1"); if !ok { return "" }; return text }).Should(ContainSubstring("blocked on https://example.invalid/x"))`.

    d. `It("releases the entry and closes the stream", ...)` — the streamer returns a `*countingReadCloser` wrapping an `io.Pipe` reader, closes a `streamClosed` channel in its `Close()`, and starts a goroutine that closes the pipe writer with `ctx.Err()` when `ctx.Done()` fires (that is what makes cancellation unblock the scanner, exactly as an aborted HTTP transport does); `Start`; `Eventually` Tail ok; `Release`; assert `Eventually` the `streamClosed` channel is closed and `Tail("job-1")` now returns `ok == false`. Keep a reference to the context the streamer received and assert it is cancelled (`Eventually(func() bool { select { case <-receivedCtx.Done(): return true; default: return false } })`).

    e. `It("treats a second release as a no-op", ...)` — call `Release` twice for a job that was never started and twice for a started job; no panic, `Tail` false, and the streamer was called exactly once (a second `Release` must not restart or re-cancel anything).

    f. `It("opens one stream per job", ...)` — call `Start` twice for the same job name; `Eventually` the streamer's call count is `1`, then `Consistently` it stays `1` for a short duration (a bare `Eventually(Equal(1))` can pass before a second goroutine would run). Also assert the first stream is still live after the second `Start` — append another line to the pipe and `Eventually` the `Tail` text contains that line (the same content-based barrier as spec (c); an `ok`-only wait passes without proving the second `Start` left the first stream alone).

11. **Create `pkg/log_capture_test.go`** (`package pkg_test`). One top-level node: `var _ = Describe("logCapture", func() { ... })` — the same name on purpose, so one focus selects both files. Write exactly these two specs. Declare the reactor inline (a `package pkg_test` file cannot call the `package pkg` helper `logReactor`), returning `false, nil, nil` for any subresource other than `log`, and read the options with the checked two-value form:

    ```go
    if options, ok := action.(k8stesting.GenericAction).GetValue().(*corev1.PodLogOptions); ok {
    	captured = options
    }
    ```

    a. `It("requests a following stream with the line bound", ...)` — the reactor also records `action.GetNamespace()` and returns `&runtime.Unknown{Raw: []byte("line one\nline two\n")}`. `Start` a capture built with `pkg.NewLogCapture(fakeClient)`; `Eventually` `Tail(jobName)` returns `ok` true containing `line one`. Assert `captured.Follow` is true, `*captured.TailLines == int64(200)` (`logTailMaxLines` is unexported from `pkg_test`, so assert the literal `200` and say so in a comment), `captured.LimitBytes` is nil (the deliberate omission documented in requirement 5), and the captured namespace equals the one passed to `Start`.

    b. `It("marks itself absent when the stream cannot open", ...)` — the reactor returns `(true, nil, stderrors.New("pods \"job-1-abcde\" not found"))`. The diagnostic is emitted by the goroutine `Start` spawns, so run **both** `Start` and the `Eventually` wait inside the same `captureGlogStderr` callback — a callback that returns right after `Start` races the log line and captures nothing: `out := captureGlogStderr(func() { capture.Start(...); Eventually(func() bool { _, ok := capture.Tail(jobName); return ok }).Should(BeFalse()) })`. Then assert `out` contains `event=log_capture_unavailable`, the job name, and the namespace/pod pair.

12. **Generate the fake.** Run `ROOTDIR=/workspace make generate`. Confirm `mocks/log_capture.go` exists and `FakeLogCapture` exposes `StartCallCount()`, `StartArgsForCall(int) (context.Context, lib.TaskIdentifier, string, string, string)`, `TailReturns(string, bool)`, `ReleaseCallCount()` and `ReleaseArgsForCall(int) string`. Never hand-edit `mocks/`.

13. Do **not** modify `pkg/result_publisher.go`, `pkg/job_watcher.go`, `pkg/factory/factory.go`, `main.go`, or `pkg/pod_log_reader.go` in this prompt. Do not add a field to any constructor. Wiring is the next prompt and depends on this one.

14. Before finishing, re-run `<verification>` and walk requirements 1-13 against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Existing tests must still pass; `ROOTDIR=/workspace make precommit` must exit 0.
- `PublishFailure`'s signature stays as it is; this prompt touches no publish path.
- The capture stream uses `PodLogOptions{Follow: true}` with the line bound; the byte bound is the ring buffer's `logTailMaxBytes`. Do not set `LimitBytes` on the follow request — the kubelet ends the stream at that cap, which would keep the first bytes instead of the last.
- Per-Job capture memory is bounded by `logTailMaxBytes`; the number of concurrent captures is bounded by the number of running Jobs the executor tracks. No global cache, no unbounded slice, no per-line allocation retained after the line is dropped.
- Redaction does not happen here. The capture stores raw container output; `logTailBlock` in `pkg/result_publisher.go` stays the single composition point and redacts there. Do not import or call `redactLog` in this file.
- Do not add a config field, an environment variable, a feature flag, or a Prometheus metric. The bounds are the existing package constants.
- Do not add RBAC: `pods/log` is already granted to the executor. Do not add a Role, ClusterRole or manifest.
- Do not add retries, backoff, or a reconnect after the stream ends. One stream per Job; a release is final for that Job.
- `context.WithoutCancel` is deliberate: the informer context dies with the watcher, while the stream must outlive one pod event. The next prompt releases the capture at terminal state, on success, and on pod deletion; a missed release is the only leak path and is detected by the started/released counter gap.
- Errors: `errors.Wrapf(ctx, err, ...)` from `github.com/bborbe/errors` when an error must be returned; never `fmt.Errorf`. The capture returns no errors — a stream failure is logged and the capture marks itself absent.
- Ginkgo/Gomega v2 for every spec. Never assert through `fakeClient.Actions()` for the log options; read them in the reactor. Every type assertion uses the checked two-value form (`forcetypeassert` is enabled for tests).
- Do not assert `action.GetName()` — the fake builds a `GenericActionImpl`, which carries no name.
</constraints>

<verification>
- `ROOTDIR=/workspace make precommit` — exits 0.
- `go test ./pkg/ -run TestPkg -v -args -ginkgo.focus='logCapture' > /tmp/logcap.out 2>&1; grep -q 'Ran 8 of' /tmp/logcap.out && grep -q 'SUCCESS!' /tmp/logcap.out` — exits 0 only when exactly eight focused specs ran **and** all passed. Write the output to the file first rather than piping through `tee` + `grep -q`: `grep -q` exits on the first match and the resulting SIGPIPE can truncate the file before `SUCCESS!` is written, failing a passing run. Ginkgo prints `Ran N of M Specs` before the verdict, so the count alone would pass on a failing run. Never put `--` before `-ginkgo.focus`: `go test` does not forward flags after `--`, the flag is dropped, the whole suite runs, and the count check is gone.
- `test "$(grep -c 'Follow:' pkg/log_capture.go)" -eq 1` — the request sets `Follow` exactly once.
- `test "$(grep -c 'LimitBytes:' pkg/log_capture.go)" -eq 0` — no `LimitBytes:` field assignment exists in the implementation. `grep -n 'LimitBytes' pkg/log_capture.go` must show only the comment that explains the omission.
- `grep -n 'context.WithoutCancel(ctx)' pkg/log_capture.go` — prints the line (the stream outlives one pod event).
- `test "$(grep -c 'scanner.Buffer(' pkg/log_capture.go)" -eq 1` — the scanner is bounded.
- `grep -n 'defer func() { _ = stream.Close() }()' pkg/log_capture.go` — prints the line (the stream is closed; the release spec observes it).
- `grep -n 'func (fake \*FakeLogCapture) StartCallCount' mocks/log_capture.go` — prints the generated accessor.
- `grep -n 'func (fake \*FakeLogCapture) TailReturns' mocks/log_capture.go` — prints the generated accessor.
- `! grep -q 'redactLog' pkg/log_capture.go` — the capture does not redact; composition does.
- `! grep -q 'logTailMaxLines =' pkg/log_capture.go` — the bounds are reused from `pkg/pod_log_reader.go`, never redeclared.
</verification>

# Log capture

The executor streams a running Job pod's log into a bounded per-Job buffer so
that a failure publish can compose a `- **Log tail:**` block after the deadline
has already terminated the container. This document pins the semantics
implemented by `pkg/log_capture.go` and the publish path in
`pkg/result_publisher.go`. The contents are invariants, not configuration —
there is no knob, flag or opt-out for any of them.

## Why the read at publish time fails

A failed Job's failure record composes its tail at publish time, which is after
the Job has reached a terminal condition. By then the deadline has terminated
the **container**, and the log API refuses to serve a terminated container:
`container "<name>" in pod "<pod>" is terminated`. The pod object still exists
at that moment — the failure is a container-state refusal, not a missing pod.

The earlier read-at-publish-time path was designed to fail only in the rare
case where the pod had already been garbage-collected. Instead it failed in the
normal case, because the deadline terminates the container before the publish
reads the log. The capture restores that path's intent: the tail is read while
the container is still alive, and the read at publish time becomes the rare
fallback again.

## What is captured, and when

While the pod is `Running` the executor opens a follow stream
(`PodLogOptions{Follow: true, TailLines: 200}`) and appends every line to a ring
buffer holding the most recent `logTailMaxLines` lines and `logTailMaxBytes`
bytes. The buffer keeps the newest output.

A server-side byte cap (`LimitBytes`) is deliberately not used: the kubelet ends
a follow stream at that cap, which would keep the first bytes instead of the
last.

The stream starts ahead of the pod informer's cache-sync barrier, because a pod
that is already `Running` during the initial list is the one the deadline will
terminate first.

## The capture lifecycle and its release paths

There is one entry per Job name. Starting twice opens one stream; the entry is
inserted before the stream goroutine starts, so a concurrent read sees it.
Release stops the stream and drops the buffer, and is idempotent.

A capture is released on every failure-publish return path (including a failed
publish, after the buffer was read), on a succeeded Job, on a failed Job, and on
pod deletion. A completed Job therefore retains no goroutine and no buffer.

## The fallback, and when it is used

The publish composes the buffer when an entry exists. When none exists — the
executor restarted mid-run, the pod never reached `Running`, or the stream could
not be opened — the existing API read is used exactly as before.

A capture that exists but holds no output yields no block and does not fall
back. The store-miss path carries no pod and therefore no tail, as before.

## Redaction and fencing

The captured text is untrusted container output. It is redacted and fenced at
the single composition point (`logTailBlock`), with a fence longer than any
backtick run in the tail, so a log line cannot close the block and inject
markdown into the record. Redaction happens before the section string is built;
an unredacted value never exists as part of a composed section.

## The relationship to the effective run deadline

The deadline is `EffectiveRunDeadlineSeconds()` =
min(`ZombieJobTimeoutSeconds`, `RunBudgetSeconds` when set), stamped on the Job
as `ActiveDeadlineSeconds`.

`ZombieJobTimeoutSeconds` is also the zombie sweeper's threshold: one config
value with two consumers, not two independent knobs. The capture follows the
pod's lifecycle and reads no deadline, so a change to the deadline needs no
capture change.

## Cost and bounds

Per-Job memory is bounded by `logTailMaxBytes`. The number of concurrent
captures is bounded by the number of running Jobs the executor tracks, and
there is one goroutine per running Job.

## Observability

The capture emits four log events, all at V(1):

- `event=log_capture_started task=<id> job=<name> pod=<ns>/<pod>`
- `event=log_capture_released job=<name>`
- `event=log_capture_unavailable task=<id> job=<name> pod=<ns>/<pod> error=<err>` —
  the capture marks itself absent and the publish falls back to the API read.
- `event=log_capture_stream_error task=<id> job=<name> pod=<ns>/<pod> error=<err>` —
  only when the scanner fails while the context is still live.

The fix adds **no metric**. A missed release is detected by comparing the
started and released counts for a window.

## No new privilege

The capture reads through the `pods/log` grant the executor already holds; there
is no new RBAC.

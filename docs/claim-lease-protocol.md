# Claim lease protocol

When `LOCK_ENABLED=true` this claim-ref path is bypassed: the executor takes,
checks and releases the task-file lock through vault-api instead. See
`docs/lock.md` for the lock path.

A claim is a ref on the shared vault origin written through git-rest
(`refs/claims/...`). Exactly one executor may run a task at a time: the holder
of the task's claim. This document describes the protocol implemented by
`pkg/claim`. The constants below are invariants, not configuration — there is
no knob, flag or opt-out for any of them.

## The spawn guard reads a claim, it never writes one

A task's frontmatter carries a `current_job`, and it is shared through the
vault, so it can name a Job another cluster created. `IsJobActive` lists only
this cluster's Jobs, so "no active Job here" does not mean the Job is over.

When this executor's own store has no entry for the task — a restart, or a task
it never spawned — the guard reads the task's claim (`GET` on the claim route)
and treats a live claim as proof that some cluster is still running the task:
the spawn is suppressed and re-deferred. `claim_free` lets the respawn proceed,
a claim past its lease **by the takeover grace** counts as free — not one merely
past its lease, because inside that grace the protocol still treats the holder as
possibly running — an unreadable lease counts as held, and a failed read
suppresses and retries on the next pass. The read is
one request per dispatch pass on a task whose store entry is empty, and none
otherwise. Only claim mode `on` probes: `shadow` takes claims but never blocks a
dispatch, so a held claim must not suppress a spawn there, and treating shadow as
unavailable is what keeps the probe from quietly turning it into `on`.

⚠️ **Two residuals, both real.** Claim mode `off` keeps no claim at all, so the
guard falls back to local evidence and says so in
`event=foreign_job_unprobeable`. And a claim's absence only proves that no
*claim-taking* cluster holds the task: a peer running claim mode off, or an image
older than `v0.26.2`, writes no claim, so a task it is running stays invisible
here and the respawn can still duplicate it. That gap closes when every cluster
takes claims, not by anything this side can read.

This is why the success hold matters beyond the peer's `Claim` being refused:
the held claim is also what stops a cold peer from respawning the task inside
the success grace.

## Constants

| Constant | Value | Meaning |
|---|---|---|
| Lease length | 1200 s | How long a claim stays valid without a renew. |
| Tick interval | 10 s | How often the lease loop evaluates the fence and renews. |
| Renew interval | 120 s | How often a held claim is renewed. |
| Fence margin | 60 s | `fenceAt` is this long before `lease_until`. |
| Fence lead | 10 s | The fence fires when `now > fenceAt − 10 s`, so a 10 s tick lands at or before `fenceAt`. |
| Takeover grace | 120 s | A claim may be taken over no earlier than `lease_until + 120 s`, where `lease_until` is the value the holder wrote. |
| Jobless grace | 300 s | A held claim whose Job has been continuously not running for this long is released. |
| Jobless check interval | 60 s | How often the lease loop asks whether a held claim's Job is still running. |
| Jobless pass budget | 10 s | One jobless pass starts no new Job check after this long; due claims are visited oldest-check-first, so claims a pass did not reach are checked first on the following ticks. A check already started may still run up to the request timeout. |
| Request timeout cap | 30 s | Hard cap on every git-rest request; a tick also caps each request at the earliest `fenceAt` among held claims. |

`fenceAt = lease_until − 60 s`. The fence fires when `now > fenceAt − 10 s`, so a
holder stops its Job at least `LeaseDuration − FenceMargin − FenceLead =
1130 s` after its last successful renewal.

### Stated bound: how long a healthy run survives failed renewals

**Worst case: 1010 s (16 min 50 s) of failed renewals.** The 1130 s above is
measured from the last *successful* renewal, but a renew is attempted every
120 s, so an outage that begins just before a due renewal spends the first 120 s
of the 1130 s window before the first failure:

```
LeaseDuration − FenceMargin − FenceLead − RenewInterval
  = 1200 s − 60 s − 10 s − 120 s = 1010 s (16 min 50 s)
```

The fence fires on the first 10 s tick strictly after the threshold, so the
actual margin is between 1010 s and 1020 s; the stated bound is the lower one.

**Why this bound.** On 2026-12-23 the claim renewals of a healthy prototype run
failed on the vault's git-rest pod (a 409 at 14:33:07 and a 500 at 14:35:18),
and the old 300 s lease fenced the Job at 14:36:18 — about 230 s without a
successful renewal — deleting a run whose result lived only in the pod. Two
prototype runs start at 20:00 every weekday evening against the same git-rest,
so a multi-minute git-rest outage must not cost a run. 1010 s covers the
measured multi-minute stalls with headroom while keeping the fence, takeover
and crash-block costs bounded (below). Renewal write load falls from 60 to 30
writes per hour per held claim. The lease is accepted by vault-api, whose
`MaxLeaseSeconds` is 86400 s (24 h); the executor sends `ttl_seconds=1200`
explicitly and vault-api stores the resulting `lease_until` in git-rest, which
does not cap it itself.

**Price: how long a crashed executor blocks a task.** After a real executor
crash — no renew and no clean release — a peer may take the claim over no
earlier than `lease_until + TakeoverGrace` = 1200 s + 120 s = **1320 s (22 min)**
after the last renewal, instead of the previous 300 s + 30 s = 330 s (5.5 min).
A normal pod restart or rollout does **not** pay that wait: `Recover` lists the
claims this cluster held, re-adopts a running Job's claim, releases a finished
Job's claim, and fences a claim inside the fence window, so the work continues
or is released without waiting out the lease. A clean release or a success/failure
outcome frees the key immediately.

**Startup recovery retry.** When the claim store is stalling, startup recovery
retries in the background with a growing pause (2 s doubling to 30 s) until the
first success or shutdown. A failed attempt keeps the claims whose recovery
failed (a failed re-read, or a failed Job check on a lapsed claim) as its
pending set; an attempt that fails at its initial listing keeps none, so the
next attempt lists again. When a pending set exists, the next attempt walks
only those claims, with no fresh listing, and re-reads each with the single-ref
`Read` (falling back to the listing only for an unparseable lease). A pending
claim leaves the set when it is handled (adopted, released, fenced, or its Job
is gone), already held by this process, changed or gone since the listing (a
peer's takeover — left untouched), or when its lease has lapsed past
`TakeoverGrace`. At that point the claim is no longer this cluster's to adopt
and the retry ends; the claim's own Job is still stopped if it is running,
under the claim's key lock and after the same held and lease-token guards as
recovery itself. A claim this process holds now (re-acquired after
`TakeoverGrace` for a new run) is left untouched — its Job is the new run's. A
claim that changed or is gone since the listing (a peer took it over, or it was
released) is never written, but this cluster's Job of the snapshot's run is
still stopped if it is running: the lost-claim Job delete runs only for a claim
this process holds, and the sweeper only publishes a failure, so nothing else
would stop it beside the peer's run. A failed re-read (the store is
unreachable) fences the own Job on the snapshot's lease token, because the
fence is ordered before any takeover (§ Fence: fence at `lease_until − 70 s`;
§ Takeover: earliest takeover at `lease_until + 120 s`).

### Mixed-version rollout

The fleet rolls cluster by cluster, so during a rollout one executor runs these
constants while another still runs the old 300 s / 60 s / 30 s ones. Exactly-once
holds across both because **the takeover side reads the `lease_until` the holder
wrote** — `takeoverAllowed` is `now >= listed.lease_until + TakeoverGrace` with
the *taker's* grace, never a duration derived from the taker's own
`LeaseDuration`, and the spawn guard's "past its lease by the takeover grace"
check uses the listed `lease_until` the same way.

- New holder (lease 1200 s) + old taker (grace 30 s): the holder fences at
  `lease_until − 70 s`; the old taker's earliest takeover is `lease_until + 30 s`,
  leaving 100 s for the Job deletion to land.
- Old holder (lease 300 s) + new taker (grace 120 s): the old holder fences at
  `lease_until − 70 s`; the new taker waits until `lease_until + 120 s`, leaving
  190 s.
- New holder + new taker: 190 s between fence and earliest takeover.

The holder's own fence always reads the `lease_until` returned by its acquire
or renew, so a holder on either constant set fences relative to the lease it
actually holds.

## Claim keys

Every claim lives at one of three key shapes. Owner and repo are lowercased in
every key, and keys and task ids are never metric label values.

| Key shape | Used by |
|---|---|
| `claims/task/<task id>` | task-id-keyed types, and `pr-review` with no usable PR link |
| `claims/repo/<owner>/<repo>` | `update-go`, `release`, `build-fix` |
| `claims/pr/<owner>/<repo>/<n>` | `pr-review` with a usable PR link |

Owner and repo are joined with `/`, never `-`. A hyphen is legal inside both
components, so the earlier hyphen join was lossy: owner `a-b` with repo `c` and
owner `a` with repo `b-c` both derived `claims/repo/a-b-c`, and two distinct
repositories aliased one lock. `/` is rejected inside a component, so the slash
join cannot collide. (Changed in `f3ac37a`, first released v0.41.0. This table
carried the hyphen form for six releases after the code stopped producing it.)

A `pr-review` key is per pull request when the task body carries a standalone
pull-request URL: the first body line that, after trimming surrounding
whitespace, is exactly `https://github.com/<o>/<r>/pull/<n>`, where `<o>/<r>`
matches the task repository case-insensitively, `<n>` is 1–10 digits with a
value of at least 1, and nothing follows `<n>`.

When no line qualifies, the key falls back to `claims/task/<task id>` — never to
the per-repository key, which every review of that repository would then share.
The fallback logs one `event=claim_key_fallback task=<id> repo=<owner>/<repo>`
warning and increments the unlabelled `executor_claim_key_fallback_total`
counter once.

### Single ref per claim

Every claim is one ref. No task type writes a pair.

**During a rolling deploy the fleet is mixed**, in two distinct ways.

The *URL branch* is safe: both images derive `claims/pr/<owner>-<repo>-<n>`, so
old and new contend on the same ref exactly as before.

The *fallback branch* is not. An executor on the previous image keys a
URL-less pr-review by `claims/repo/<owner>-<repo>`; this one keys it by
`claims/task/<task id>`. The two shapes share no ref, so for the duration of the
rollout an old and a new executor can each claim the same URL-less task and each
spawn a Job for it — the duplicate run the pair existed to prevent. Only a
uniform fleet closes that window; keeping the fallback on the repository key
until the rollout finished would have avoided it, at the cost of leaving the
whole fallback population serialised.

The measured population at the 2026-10-25 change made it harmless in practice.
Two different figures are quoted for it and they answer different questions:
across **all** repositories the store holds 10,510 pr-review records, 333 of them
URL-less, of which **30 were open** — 25 `planning` untrusted-author records that
cannot spawn and 5 `human_review`, which is not driven. Within
`bborbe/homebrew-tap` alone, **25 of its 32** records are URL-less. No runnable
URL-less review was open, which is why the window was accepted. A URL-less
review that becomes runnable *during* a rollout can still run twice.

The *recovery* side has a smaller transient: an old image re-derives and writes
the per-repository partner when its `Recover` meets a per-PR-only ref,
re-creating the pair until that pod is replaced. That one is self-clearing — the
old pod releases its pair, or the lease expires and is fenced on the next
recovery — so it cannot permanently block a repo-keyed task.

A `pr-review` task with a usable pull-request URL is keyed **only** by
`claims/pr/<owner>-<repo>-<n>`; one without takes `claims/task/<task id>`. It
never takes the shared per-repository key, on either branch. That is deliberate:
while the per-repository key was the primary of a pair, the first review of a
repository held it, and every sibling review of the same repository was refused
at takeover with a bare `lease conflict` for as long as the holder renewed — so
no second review of that repository could start. Measured 2026-10-25 on nuke
prod: one acquired `claims/repo/bborbe-nuke` refused all eleven other
`bborbe/nuke` reviews. The fallback branch matters as much as the URL branch:
25 of the 32 `bborbe/homebrew-tap` records carry no pull-request URL at all —
they are untrusted-author records parked pending an allowlist decision — so
keying the fallback by repository would keep that whole queue contending for one
key.

The consequence is that a `pr-review` and a repo-keyed task (`update-go`,
`release`, `build-fix`) may now run against the same repository concurrently.
Those types keep the per-repository key among themselves, which is the
serialization they need; reviews do not participate in it.

The recovery path adopts a listed ref exactly as it is found. It never derives a
partner key, so a restart cannot re-create a pair that the claim path no longer
writes. A pair still present in the store from an earlier release is recovered
as a pair by `storeRecoveredPair`, which is the only path that handles one;
`ClaimPair` and `TakeoverPair` keep their secondary parameter but every caller
now passes it empty.

### The fleet's declared scheme

The two mixed-fleet windows above are what a *guard* exists to prevent, and the
executor now carries one. `ClaimKeySchemeVersion` names the derivation this
binary produces (`v2` today); the shared ref `claims/scheme` holds the
derivation the fleet has declared. Before a spawn claims, the executor reads the
declaration and does one of three things:

| Declared | Action |
|---|---|
| equal to this binary's version | claim proceeds |
| absent | this binary writes its own version, then claims — the bootstrap |
| different | the spawn is **refused**; no claim ref is written |

The declaration lives in git-rest, beside the claims, rather than in a per-cluster
config. That placement is the whole design: a config would roll cluster by cluster
and reproduce the very window it closes, while one shared ref flips atomically.
Whichever cluster reaches an empty store first declares for everyone, and a lost
compare-and-swap is not an error — the winner's value is read back and judged like
any other, so two clusters bootstrapping at once converge instead of each believing
it declared.

**The failure direction is deliberate and asymmetric.** A read failure — git-rest
unreachable, 5xx, a vanished declaration — **admits** the claim. An executor must
not stop a fleet that claims fine without this guard, and failing closed there
would trade one outage class for another. Only a positive mismatch refuses. In
`shadow` mode the refusal skips the claim write and lets the spawn through, which
is that mode's contract; in `on` it stops the spawn.

**The guard binds only clusters that carry it.** An older image without a guard
ignores `claims/scheme` entirely, so the release that introduces the guard cannot
stop a guard-less peer. It protects every scheme change *after* the fleet is
uniformly on a guard-aware build — that is its honest scope, and the reason it
ships before the next derivation change rather than with it.

**The cost during its own rollout.** The first upgraded cluster declares the new
version and every not-yet-upgraded cluster refuses until it is upgraded. That is a
short fleet-wide stall, chosen over the alternative because a stall is visible and
recoverable while a silent duplicate run is neither.

Observability is positive, not an absence: `executor_claim_scheme_total{result}`
counts `confirmed`, `bootstrapped`, `mismatch` and `unreadable`, and the guard
logs `event=claim_scheme_confirmed`, `event=claim_scheme_bootstrapped`,
`event=claim_scheme_mismatch` (error level) or `event=claim_scheme_unreadable`
(warning) — once each, then the counter carries the rate. A fleet with no
mismatch and a guard that never runs look identical from a mismatch count alone,
which is why the `confirmed` and `bootstrapped` series exist.

Every key passes `validateClaimComponent`, so a hostile body cannot inject a
path segment into a ref.

These log lines make claims observable at runtime:

- `event=claim_acquired key=<key> task=<id>` — one per successful `Claim` or
  `Takeover`.
- `event=claim_released key=<key> task=<id> result=<label> sha=<sha>` — one per
  removal, with `result` one of `released`, `already_released`, `fenced` or
  `claim_lost`. The `claim_lost` line is logged at warning level.
- `event=claim_fence_pending key=<key> task=<id>` — warning, logged when the
  fence cannot delete the claim's Job. `fenced` is counted then and the claim
  stays held; the `event=claim_released … result=fenced` line follows once a
  later tick deletes the Job and the ref, without counting again.
- `event=claim_jobless_released key=<key> task=<id> jobless_since=<RFC3339>` —
  warning, logged when a held claim's Job has been continuously not running for
  the jobless grace. It counts the `jobless_released` result once; the
  `event=claim_released` line for the same removal follows from the release
  itself.

## The spawn marker

A claim carries an optional `spawned_at`: the instant its holder created the
Job. It is written **after** the Job exists — never at acquisition — because its
whole purpose is to distinguish "this holder ran the task" from "this holder
only held the key". A marker written at acquisition asserts a Job that does not
exist, which is the defect the field is meant to catch.

- **Write.** `MarkSpawned` renews the held claim with the marker set, immediately
  after `SpawnJob` succeeds. A failed write is logged as
  `event=claim_marker_failed` and never fails the spawn: the Job is already
  running, and losing the marker only leaves a peer with the evidence it had
  before.
- **Survives renew.** The holder keeps the marker on its held claim and sends it
  on every renew; vault-api also preserves a stored marker when a renew omits
  it. Either alone would keep it, and both together close the rolling-deploy
  window where one side is older.
- **Survives restart.** `Recover` re-adopts the marker from the listed claim, so
  the first tick after a restart does not erase it.
- **Cleared only by a new claim.** An acquire (including a takeover) starts with
  no marker, which is correct: the new holder has not spawned yet.
- **Absence is not an error.** Every claim written before the field existed, and
  every holder that has not spawned, carries none. A reader treats absent as "no
  Job was started", never as a read failure.
- **Not part of the recovery identity.** Lost-response recovery recognises its
  own write by the holder matching this cluster, the claim's task id equal to
  the claimant this call sent, a lease ending about now + `LeaseDuration`, and —
  when the key held a claim before the call — a lease token different from the
  prior one; the marker cannot destabilise that. A `MarkSpawned` write whose
  response was lost is covered by the same read-back: when the listed claim is
  still this holder's with a new token, the listed token and lease are adopted
  and the marker is recorded.

## Claim state machine

A claim moves through these states:

```
claimed → held → renewed / recovered / lost / fenced / released
```

- `claimed`: a create with empty `expected_sha` succeeded and the claim is held.
- `held`: the manager owns the claim at a known sha and `lease_until`.
- `renewed`: a renew compare-and-swap succeeded and a new sha was adopted.
- `recovered`: a write that failed on the wire — or a renew that returned `409`
  or timed out — was read back and found to be the manager's own: the listed
  holder matches this cluster, the listed task id is the claimant this call
  sent, the listed lease ends about now + `LeaseDuration` (within
  `recoveryLeaseSkew`), and — when the key held a claim before the call — the
  listed token differs from the prior one and its lease is later. The skew is
  `RequestTimeout` + `ReadBackTimeout` + 20 s: the server stamps `lease_until`
  at write time and the read-back runs after the write call returned, so the
  write may have taken up to `RequestTimeout` and the read-back up to
  `ReadBackTimeout` before the lease is compared, plus server clock skew. A
  read-back with another run's task id, the same token or an older lease is the
  claim that was already there, not this call's write, and counts as `error`.
- `renew_failed` on a `409`: a `409` on the holder's own renew is not proof of a
  takeover — a git-rest conflict while the claim still names this holder answers
  `409` too. Both the primary and the secondary renew re-read the claim before
  fencing. When the read shows this holder with the unchanged token the Job is
  kept and the interval counts as one failed renew (`renew_failed`); when it
  shows this holder with a new token the listed token and lease are adopted
  (`recovered`). Only a read-back that shows another holder or an absent ref
  loses the claim.
- `lost`: a renew read-back showed another holder, or the ref was absent. The
  task's Job is deleted and the claim is dropped without contacting git-rest.
- `fenced`: the holder could not keep the lease alive and stopped its own Job at
  or before `fenceAt`.
- `released`: the Job ended and the claim was deleted with the held sha.
- Jobless release: a held claim whose Job has been continuously not running for
  `JoblessGrace` is deleted with the held sha, and the task becomes eligible for
  respawn. The success hold, a pending release, a pending Job deletion and an
  unanswered adopted running check are excluded and keep their own handling.
- Pending Job deletion: deleting the Job failed on the lost or fence path. The
  claim stays held, no renew and no ref `DELETE` are sent, and the Job deletion
  is retried at every tick.
- Pending release: a release `DELETE` failed with a non-`409` error. The claim
  stays held and later ticks retry the delete instead of renewing, until the
  fence point.

A claim's refs are held and released as a unit: a claim is not held while only
one of its refs is held, and a release that removes one ref but not the other
stays pending-release.

`executor_claim_total{result}` counts every outcome above; all 14 result series
are pre-initialised to 0. Keys and task ids are never label values.

## Admission capacity

A cluster admits a task only when the assignee has a free slot. The number of
slots is the **smaller of** the Config's declared `maxConcurrentJobs` and the pod
quota that scopes the agent's `priorityClassName`.

The quota is the `hard.pods` of the `ResourceQuota` whose `scopeSelector`
matches `PriorityClass In [<priorityClassName>]`, preferring `status.hard` and
falling back to `spec.hard`. It is read at most once per namespace and priority
class per 30 seconds.

A zero `maxConcurrentJobs` means "no declared cap" and does not disable the
quota bound. A failed quota read, a Config with no priority class, or no quota
scoping that class leaves the declared cap as the only bound; a failed read also
logs one `event=pod_quota_read_failed` warning.

A matching quota whose `hard.pods` is `0` is a **hard zero**, not an absent
quota: the class may run nothing, so every spawn for it is deferred. The two
states are distinct and must stay so — treating a zero limit as "no quota" would
fall back to the declared cap and claim work the quota can never start, which is
the defect this bound exists to remove.

Because admission is decided before the claim is taken, a task over the bound is
**never claimed**: it is deferred and a peer cluster can take it immediately.
That is why the fence and takeover rules only ever have to bound a holder that
is actually running.

The decision is visible in one line: `event=concurrency_admit` and
`event=concurrency_cap` both carry `running=`, `cap=`, `max=` and `quota=`,
where `cap` is the effective bound, `max` the declared value and `quota` the
value read from the quota. `quota_bound=` names why the quota did or did not
bound the decision — `ok` when the read succeeded (`quota` is then authoritative,
including a genuine `hard.pods: 0`), `failed` when the read was refused or
errored (`cap` fell back to `max`), or `none` when no limiter, no priority class,
or no quota scoping the class applied. It exists because `quota=0` alone cannot
distinguish those three, and the failed read is exactly the state an operator
must be able to see without inferring it from `cap`.

## Fence

A held claim is fenced when `now > fenceAt − 10 s`, i.e. on the first 10 s tick
after `lease_until − 70 s` — 1130 s after the last successful renewal. The
holder:

1. deletes the task's Job (skipped when the claim is pending release because its
   Job already ended);
2. sends one best-effort compare-and-swap `DELETE` with the held sha, ignoring
   `409` and any error;
3. drops the claim.

When the Job deletion succeeds the fence also records the run as failed (see
Run failure records), so an older success is not republished as this run's
result.

A fenced claim is never renewed. If the Job deletion fails, the claim enters the
pending-deletion state and the deletion is retried every tick until it succeeds;
then the best-effort ref `DELETE` runs and the claim is dropped.

A fenced dual claim deletes the pair — both the per-repository and the
per-pull-request refs — best-effort, after deleting the Job once. A failed Job
deletion keeps both refs in pending deletion; the retry deletes them together
once the Job is gone.

## Takeover

A claim is takeable only at or after `lease_until + 120 s`, where `lease_until`
is the value the holder wrote. Before that, or when `lease_until` cannot be
parsed as RFC3339, the manager refuses with `ErrLeaseNotExpired` and sends no
write. The grace is the taker's own constant applied to the holder-written
`lease_until`, never to a duration derived from the taker's own `LeaseDuration`,
which is what keeps a mixed-version fleet safe (see Mixed-version rollout). A
takeover is one compare-and-swap `PUT` carrying the expired claim's sha as
`expected_sha`. Exactly one of two racing takers wins; the loser gets
`ErrLeaseConflict` and sends no further request. A takeover of an absent key
falls back to a create with an empty `expected_sha`.

A takeover must win the pair: a live secondary refuses the takeover before any
write, and a secondary conflict after the primary was taken releases the primary
again so the pair is never half-held.

## Run failure records

A fence or lost claim that deletes a running Job records the run as failed for
that run, so an older success record cannot be republished as its result. Two
writes are made, both retried by the lease manager on every later tick until
they land, because the store that failed is usually the one whose outage caused
the fence:

- **Shared outcome record.** `claims/run-failure/<taskid>/<unix seconds>`
  (sentinel cluster `run-failure-record`, retention = the success-record
  retention). `RecordFailure` deletes the task's strictly older success records,
  and `Lookup`/`Snapshot` treat any success no newer than the latest live
  failure as gone even if a delete raced. A later success supersedes the
  failure. Before writing, the recorder looks up the success record for the
  phase the Job was spawned for (from `trigger_scope`); a success recorded at or
  after the run started skips the failure write so a real result is never
  replaced, and a failed lookup returns without writing anything (retried on a
  later tick), because a failed read is not evidence that the run produced no
  result.
- **Task-page failure.** `PublishRunFailure` writes a `## Failure` section with
  the job name and reason (`claim_fenced` or `claim_lost`), clears `current_job`
  and sets `last_result_status: failed`. It deliberately writes no
  `trigger_count` increment, no `max_triggers`, and no re-drive failure record:
  a fence or lost claim is an infrastructure stop, not a crash — it must allow a
  later re-run and must not count toward the crash class or the trigger cap.

The pod's in-memory success record is cleared on the path that records a
failure, after the success check, so a real success is never dropped from
memory. On the lookup-error path a provably older in-memory success (a different
phase, or completed before the Job started) is cleared so the pod does not
republish it while the shared store is unreadable, while this run's own success
is kept. The failures are not counted in `executor_claim_total`; the fence or
lost path's own result label is the count.

## Parking

A park records why a task stopped being driven, in the same
`UpdateFrontmatterCommand` as the keys it changes, so the record never shows the
new state without its reason. There are four park paths, and each writes its
own reason token:

| Path | Reason token | Written keys | Evidence |
|---|---|---|---|
| Lost claim | `parked_lost_claim` | `phase: human_review` | The claim key and the previous holder. |
| Succeeded Job without a phase move | `parked_succeeded` | `status: completed`, `phase: done` | The reason line only. |
| Re-drive budget spent on a non-`done` result | `parked_redrive_cap` | `status: hold`, `phase: planning` | `last_result_status`, the phase the run never left, and `trigger_count`. |
| Complete gate refuses the succeeded park | `parked_complete_gate` | `phase: human_review` | `last_result_status`, the phase the run never left, `trigger_count`, and `gate=complete_gate_failed`. |

The first two paths differ in outcome, not just in wording: a lost claim needs a
human to look at it, while a succeeded Job is finished work. The third is an
escalation — the run did not finish — so it must leave the `in_progress`
population without closing the record. `status: hold` is what does that: it is
outside `terminalStatuses`, so nothing closes the record, and an operator resumes
it by setting the status back to `in_progress`. The phase moves to `planning` in
the same write because vault-cli's lint flags `hold` beside an active phase
(`execution`, `in_progress`, `ai_review`, `human_review`); resuming at planning
re-scopes `trigger_count`, so a re-armed run starts with a fresh re-drive budget
rather than the spent one.

### A task waiting for a person (`needs_input`)

A `needs_input` result is a task-level escalation: the agent ran cleanly but the
task is wrong or underspecified, so the deliverer clears the assignee (recording
it in `previous_assignee`) and the task waits in the operator inbox. The
executor must not start it again on its own — neither the reconcile floor's
parked-assignee restore nor the spawn funnel — because the restored assignee
made the task re-spawn after the 900 s grace every ~15 minutes (measured
2026-12-30 on 18dc2cb8, 1d6550ad and ee1c7f07). The reconcile floor refuses it
at the `needs_input` eligibility gate
(`executor_reconcile_refused_total{gate="needs_input"}`), and the spawn funnel
suppresses it on every spawn path
(`agent_executor_task_events_total{result="skipped_needs_input"}`,
`event=skip_needs_input`).

A person re-delegates by writing the assignee back (runbook: Agent - Re-Drive
Parked Tasks). The controller's vault scanner reads that empty -> named assignee
transition as an operator re-delegation and resets `trigger_count` to 0; that
reset is the change signal the executor reads (`waitingForNeedsInput`), so a
re-delegated task starts again while an untouched `needs_input` task with a
named assignee stays refused.

### A park the complete gate refuses

A succeeded-Job park can be refused by vault-api's complete gate: the park
writes `status: completed`, and the gate refuses that write while the task has
an open `# Success Criteria` box or no `# Results` / `# Pull Requests` evidence
section (`complete_gate_failed`). The refusal happens on the controller's side
of the asynchronous command, so the executor never sees it; it only observes
that the task still reads the succeeded phase past the write-back window.

The executor evaluates the same rule on the task body before publishing
(`completeGateRefuses`, mirroring vault-api's `completeGateOpen`) and handles an
open gate in two steps:

1. **Release once.** The first refusal for a success records
   `event=park_refused_complete_gate` and releases the spawn once
   (`event=park_released_complete_gate`,
   `agent_executor_task_events_total{result="park_released_complete_gate"}`) so
   the agent can re-drive and finish the record itself. The release is recorded
   in the shared park store keyed by the success completion
   (`claims/park-released/<taskid>/<phase>/<completed unix>`) so it survives an
   executor restart and a peer cluster. The same success stays released while
   its spawn is deferred (for example by the agent's run window).
2. **Park terminally.** A later success — a re-drive that again succeeded
   without moving the phase while the gate still refuses — publishes the
   complete-gate park: `phase: human_review` and a `## Parked` section with
   reason `parked_complete_gate` and the `gate=complete_gate_failed` evidence
   (`event=parked_complete_gate`). `human_review` is a terminal phase, so the
   reconcile never re-spawns the task, and the complete gate only refuses
   `status: completed`, so it accepts this write.

Releasing on every refusal would re-spawn an already-succeeded task on every
reconcile pass — an unbounded agent re-run loop for uncapped tasks — and
republishing the succeeded park would loop forever. A failed release-marker read
falls back to the per-pod floor; with no floor entry the state is unknown and the
pass is held without publishing anything (neither a release nor a terminal park)
until the next pass reads the store again. The same-success comparison is in
whole seconds because the shared marker stores the completion as unix seconds.
A park whose body the gate accepts is still re-published on the never-landed
path, and the `parked_redrive_cap` park is not checked because it already writes
`status: hold`. An empty task body is treated as unknown rather than open — the
task view drops the body of a terminal or foreign-vault task — so the existing
publish-and-retry behaviour is kept.

The lost-claim park fires when this executor takes over an expired claim, the
task's Config forbids a rerun (`rerunOnLostClaim: false`), and the displaced
claim proves a run — either its own `spawned_at` marker (below) or, for a claim
written before the marker existed, the task's prior-run evidence (`current_job`
or `job_started_at`). The marker is preferred because it travels on the claim,
the one artefact both clusters share: the peer's vault copy lags the run, which
made the guard fail open on two measured ids (`cd1cd68a`, `026edb30`). The claim key is the
primary key derived for the task — `claims/pr/<owner>/<repo>/<n>`,
`claims/task/<task id>`, or `claims/repo/<owner>/<repo>` — and the previous
holder is the `TaskID` read from the expired claim. A takeover that creates a
claim over an absent key has no previous holder, and the section writes
`unavailable` rather than an empty field.

The section is a fixed template, at most eight lines including the trailing
newline, with no log tail and no echo of the task body:

```markdown
## Parked

- **Reason:** parked_lost_claim
- **Claim:** claims/task/<task id>
- **Previous holder:** <task id or unavailable>
```

The succeeded path writes only the heading, a blank line and the reason line.
Both paths share one publish helper, so the phase change and the reason are
never split across two commands; a retried publish replaces the section rather
than duplicating it, because a body section write is keyed by its heading.

## Park markers

A park marker records that a park was published for one successful Job
completion. It lives in the same git-rest ref store as claims and streak refs
but is not a claim, and no lease-manager path treats it as one. Its purpose is
to suppress a **second** publish of the same park after a pod restart or from a
peer cluster: the success record a park dedups against is shared, so the record
that says "this park already went out" must be shared too. The per-pod map
(`TaskStore.parked`) remains as a floor, never as the authority.

- **Ref shape:** `claims/park/<taskid>/<phase>/<completed unix seconds>`, where
  `<phase>` is normalised with `RedriveStreakPhaseComponent` — an empty phase
  becomes the literal `none`. The completion time rides in the key because the
  git-rest ref API carries no free-text payload; it is also the dedup key, so a
  later genuine completion of the same task gets its own marker and its own
  park.
- **Cluster sentinel:** `cluster` is always `park-record`, which must never
  equal a real executor cluster name. Restart recovery lists `claims/` and
  keeps only entries whose `cluster` is its own, so it never adopts, fences or
  releases a park ref — the same mechanism that keeps `claims/redrive/` inert.
- **Publish time encoding:** `lease_until` is `publishedAt + retention`, and the
  publish time is recovered as `lease_until − retention`. Writer and reader use
  the one retention value the store was built with, so the recovery is exact;
  it is the success record's retention, because a marker is only useful while
  the success it names can still be read. An expired marker is ignored by
  `PublishedAt`, so expiry is a release path even if a delete is ever missed.
- **Bound — one ref per task.** `Record` deletes the task's **strictly older**
  completions on write, so the store never accumulates one ref per run. The
  delete is strictly older, not older-or-equal, because two clusters recording
  the same completion must not delete each other's ref and a stale writer must
  not wipe the live one. This bound is sound only through its coupling with the
  success store: the success store also deletes a superseded completion's
  record on write, so a stale completion can no longer re-emit a park and its
  deleted marker is never needed. A marker that recorded only that the task was
  parked, with no completion value, would fail to let a later completion park,
  which is why the completion is part of the key rather than a boolean.
- **Cross-cluster semantics.** The key is the completion, not the cluster, so
  two clusters publishing a park for the same completion write the identical
  key: the first wins and the second is a `409` that `Record` treats as
  "already recorded", a no-op. Neither cluster can suppress the other's
  legitimate first park, and a marker written by one is read by the other.
- **Failure direction.** A failed read falls back to the per-pod map and logs
  `event=park_marker_read_failed task=<id>`; a pod that already published
  still suppresses the repeat, and a pod that has not still publishes the
  first. A failed write leaves the park standing and the marker missing, so a
  later pass may re-publish once, and logs
  `event=park_marker_write_failed task=<id>`; the marker failure never
  re-enables the task-file write-back — the publish is what the caller already
  decided, and the write-back is the irreversible step. Neither failure is
  propagated.
- **Claim mode off.** With no shared claim store there is no ref client, so no
  marker is built and the dedup is in-memory only — that configuration's stated
  limitation, unchanged.

## Restart recovery

On start the manager lists `claims/` and keeps only entries whose `cluster`
equals its own name. The listed refs are grouped by task id, so a repository key
and a per-pull-request key belonging to the same task are recovered together.
The listing is a snapshot read once, and the walk over it can take tens of
minutes, so before either branch acts on a claim (fence or adopt/release) the
claim is read again through the listing and left alone when it is gone or
carries a different lease token; a failed re-read is returned so the start-up
recovery retries. The re-read is the listing view, not a single-claim read: a
single-claim read refuses a claim whose `lease_until` cannot be parsed, while
the listing returns it as `LeaseUnreadable` — a claim nobody can read a lease
from must still be fenceable, not unfenceable. The takeover pre-check reads
through the same view, so an unparseable `lease_until` reaches the refusal and
is answered with `ErrLeaseNotExpired` instead of a read error.
For each group:

- A claim inside the fence window (`now > lease_until − 70 s`, i.e.
  `FenceMargin + FenceLead` before the lease end) is fenced: the task's Job is
  deleted if it is running, then one best-effort `DELETE` with the listed sha is
  sent and the claim is not adopted.
- A running Job's pair is re-adopted as one claim with both refs at their listed
  shas and the earlier of their two `lease_until` values, with no create; ticks
  renew it from there.
- A per-pull-request-only claim is adopted as the single ref it is. No partner
  key is derived or written, so a restart cannot re-create a pair the claim path
  no longer writes. A pair still present in the store from an earlier release is
  recovered as a pair, above.
- A per-repository-only claim is adopted as a single claim, because a repository
  key carries neither the task type nor the pull-request number, so its per-PR
  partner is not derivable.
- A finished Job's claim is released with the listed sha.
- A failed running check keeps the claim held and renewed, and the check is
  re-asked at every tick until it answers.
- A claim of another cluster is never touched.
- Keys under `claims/redrive/` are skipped before the cluster comparison, so a
  streak ref is never adopted, renewed, fenced or released regardless of its
  `cluster` value.

## Streak refs

A streak ref records how many consecutive times a task has been spawned at one
phase. It lives in the same git-rest ref store as claims but is not a claim, and
no lease-manager path treats it as one.

- Key shape: `claims/redrive/<taskid>/<phase>/<n>`, where `n` is an integer
  greater than or equal to 1. A task with no phase uses the phase component
  `none`.
- `cluster` is always the sentinel `redrive-streak`. It must never equal a real
  executor cluster name.
- `lease_until` is create time + `RedriveStreakLeaseDuration` (6 h) and is a real
  sliding window. Nothing renews a ref, so expiry is the only release path the
  executor controls: a ref whose `lease_until` has passed is ignored by `Count`
  and by `Snapshot` and pruned by `Record`, so a task capped by a past outage is
  released once the window has passed. Three live refs still refuse a fourth
  spawn inside one window, and a ref with an absent or unparseable `lease_until`
  counts as live, so the cap never weakens.
- No lease-manager path acts on a streak ref. Restart recovery is the only path
  that lists the whole `claims/` prefix, and it skips `claims/redrive/` keys
  explicitly; renew, fence, takeover, release and audit act only on the
  `claims/task/` and `claims/repo/` keys the executor derives itself, so they
  never reach a streak ref. A streak ref therefore never triggers a fence and
  never stops a task's Job.
- The count is the number of consecutive spawns at one phase. Recording a spawn
  at a new phase resets the streak by deleting the old phase's refs.
- To remove a task's stored streak, an operator deletes its streak refs
  through git-rest: list them with
  `GET /api/v1/refs?prefix=claims/redrive/<taskid>` and delete each entry with
  `DELETE /api/v1/refs/claims/redrive/<taskid>/<phase>/<n>?expected_sha=<sha>`.
- Nothing reaps streak refs on its own. A task whose refs are never cleared —
  its file deleted, or a clear whose deletes failed (logged as
  `event=redrive_streak_write_failed`) — leaves them behind. They are inert only
  while no executor drives that task id: refs are keyed by task id alone, so a
  task reassigned to another vault, or re-opened after a failed clear, inherits
  the same stored count. Remove them with the list-and-delete
  above; `GET /api/v1/refs?prefix=claims/redrive` lists every remaining streak
  ref.
- The executor clears a task's streak refs when it handles the task's terminal
  state, and deletes the old phase's refs when it records a spawn at a new
  phase.
- The executor's cap is the larger of the stored count and its own in-memory
  count at the task's current phase. Deleting the refs therefore un-caps a task
  everywhere except on an executor that has itself counted 3 spawns at that
  phase, which stays capped until it restarts or the task moves phase.
- A task capped by the shared streak but not by this executor's memory is
  reported as `capped` in the reconcile pass summary, like one this executor
  counted itself: the spawn funnel carries its refusal back to the pass.
  `executor_redrive_capped_total{task_type, phase}` counts every cap regardless,
  broken down by the task's declared task type and the phase it was capped at.
  The task type says which kind of work is being stranded; the phase says
  whether the record is stuck at one phase or advanced and re-capped. Example:
  `sum by (task_type, phase) (increase(executor_redrive_capped_total[1h]))`.
  The `event=redrive_capped` line carries `class=` (`broken`, `transient` or
  `unknown`) and `reasons=` (the recorded reasons, comma-joined, or `-`) after
  its existing fields.

### Reason refs

A reason ref records why one spawn attempt failed, next to the streak, so the
cap can tell a repeated broken signature from a transient failure instead of
treating every three-times-failed record the same way.

- Key shape: `claims/redrive-reason/<taskid>/<phase>/<reason>/<n>` — **six**
  segments under `refs/`. `<n>` is one more than the highest existing number at
  that (task, phase) **across every reason**, so the numbers are chronological
  and the newest attempt sorts last even when the reason changed. A per-reason
  counter would restart a new reason at 1 and let a stale reason dominate the
  classifier's window. An empty reason is stored as `unknown`.
- `<reason>` is a bare `ZombieReason` value or the literal `unknown`. The
  formatted `backoffFailureReason` form (`pod_oom_killed (OOMKilled/137)`) is
  normalised to its vocabulary value before it is written; it is never stored,
  because its spaces and parentheses are not valid key segments.
- The refs live in a separate prefix rather than as a sixth segment on the
  streak ref because the streak prefix and its five-segment parser are frozen:
  refs written by the deployed build must keep parsing.
- An older binary is blind to them because they carry the `redrive-streak`
  cluster sentinel, which its lease-manager recovery skips — not because of the
  prefix alone.
- The reason refs always describe the current streak. They are cleared on the
  task's terminal path and again when a streak's first spawn is recorded, so
  deleting only the streak refs still un-caps a task once it restarts or moves
  phase (the carve-out above), and no reason left by an earlier streak can reach
  the classifier's window.

### The cap's decision

At `maxConsecutiveRedrives` the executor reads the reasons for that (task, phase)
and classifies the record. The rules are total and are evaluated in the order
unknown, broken, transient — the first match wins.

The window the classifier reads is the most recent `min(count, len(reasons))`
reasons, where `count` is the streak. The streak counts every successful spawn
while a reason is recorded only from `PublishFailure`, so a spawn that publishes
no failure — a reconcile re-drive whose job vanished — advances the streak
without adding a reason. Sizing the window by the streak alone would refuse such
a record forever: the spawn is refused, so it can never earn the missing reason,
and nothing is ever closed.

- **broken** — the window holds at least `maxConsecutiveRedrives` reasons and they
  are all one value from `pod_crash_no_stdout`, `pod_oom_killed`,
  `type_mismatch`. The record is closed and the spawn refused.
- **transient** — everything else: the reasons differ between attempts, one is a
  value outside the broken set, or fewer reasons were recorded than the cap. The
  spawn is allowed up to `maxConsecutiveRedrives + 3` (a bounded extension);
  reaching that bound closes the record and refuses the spawn.
- **unknown** — no reasons were recorded, or every reason in the window is the
  literal `unknown`. The spawn is refused and nothing is closed: closing a record
  because its history could not be read is not the safe direction.

Fewer reasons than the cap is deliberately not a close: partial evidence must
never classify a record as broken. It is transient instead, which retries under
the bounded extension and ends the record either way — so a record that reached
the cap *with* recorded evidence is never abandoned there.

The **unknown** branch above is the one case that still is. A record with no
reasons at all, or a window that is entirely the literal `unknown`, is refused
without being closed, and a refused spawn can never earn the missing reason — so
it stays at the cap indefinitely. That is deliberate rather than an oversight:
it is the population capped before this classification existed, and closing on
unread history is not the safe direction. Draining it is separate work.

`type_mismatch` stays in the broken set because the taxonomy puts it there, but
it cannot in practice reach the store: a type-mismatched task is filtered before
the spawn and its failure is published by `PublishTypeMismatchFailure`, not
`PublishFailure`, so its streak never grows.

Closing a record writes `status: aborted`, `aborted_reason`,
`gate_successor: "none"` and `current_job: ""` — the close-out pair vault-cli
requires before it will accept `aborted`. The two reasons are
`capped:broken-signature` and `capped:transient-retries-exhausted`. The write is
deduped per task and skipped when the task is already `aborted`.

`executor_redrive_aborted_total{reason}` counts records closed this way. Unlike
`executor_redrive_capped_total` it **is** pre-initialised at 0 for both reasons:
its label domain is closed at compile time, which is the bounded side of the
counter-pre-initialization rule. Do not copy the omission from its neighbour.

## Lost-response recovery

A create, renew or takeover that fails without a definite answer is read back.
That covers a create or takeover that failed on the wire, a renew that timed out
or failed on a transport error, a renew that returned `409`, and the
`MarkSpawned` marker write.

The writer recognises its own write by the holder matching this cluster. A
create or takeover read-back that shows this cluster as the holder adopts the
listed lease token and lease (`recovered`). A primary renew read-back
additionally requires the listed token to differ from the held token: a
matching holder with a different token adopts the listed token and lease
(`recovered`), while a matching holder with an unchanged token means the renew
did not land and keeps the claim held (`renew_failed`). A read-back that shows
another holder, or an absent ref, loses the claim. A failed read-back keeps the
claim held. The same read-back covers `MarkSpawned`: when the marker write fails
but the read-back shows this cluster as the holder with a new token, the listed
token and lease are adopted and the marker is recorded.

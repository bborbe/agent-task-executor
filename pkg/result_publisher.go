// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	lib "github.com/bborbe/agent"
	taskcmd "github.com/bborbe/agent/command/task"
	"github.com/bborbe/agent/delivery"
	"github.com/bborbe/cqrs/base"
	cdb "github.com/bborbe/cqrs/cdb"
	cqrsiam "github.com/bborbe/cqrs/iam"
	"github.com/bborbe/errors"
	libkafka "github.com/bborbe/kafka"
	"github.com/bborbe/log"
	libtime "github.com/bborbe/time"
	"github.com/bborbe/vault/pkg/domain"
	"github.com/golang/glog"
	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"

	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

const (
	dedupeCapacity = 1024
	dedupeTTL      = 3600 * time.Second

	// defaultMaxTriggers is the cap armed on a pod_crash_no_stdout failure. It
	// mirrors the fallback lib.TaskFrontmatter.MaxTriggers() returns when the key
	// is absent, so the cap written here equals the cap the dispatch budget
	// already assumes. Writing the literal is required, not redundant: the
	// controller's assignee-clear is opt-in on the key being PRESENT, while the
	// dispatch budget defaults the cap ON for any task carrying a ref — the two
	// disagree exactly when the key is missing, which is the stuck state this
	// write removes.
	defaultMaxTriggers = 3
)

// The two reasons a record may be closed out with. The vocabulary is closed:
// nothing else is ever written to aborted_reason by the re-drive path, which is
// why executor_redrive_aborted_total can be pre-initialised for both values.
const (
	// AbortReasonBrokenSignature means the most recent attempts all failed with
	// the same broken signature — the work is not going to succeed by retrying.
	AbortReasonBrokenSignature = metrics.RedriveAbortReasonBrokenSignature
	// AbortReasonTransientExhausted means the failures were transient, but the
	// bounded extension is spent.
	AbortReasonTransientExhausted = metrics.RedriveAbortReasonTransientExhausted
)

// The reason tokens a park records in its "## Parked" section. No two park paths
// may share one: an operator reading the section has to be able to tell a
// lost-claim hand-off from a succeeded Job that never moved the phase, and both
// of those from a run that spent its re-drive budget without finishing.
const (
	// ParkReasonLostClaim is the reason a task is parked after another executor
	// took over its claim and its Config forbids a rerun.
	ParkReasonLostClaim = "parked_lost_claim"
	// ParkReasonSucceeded is the reason a task is parked after its Job succeeded
	// without advancing the task's phase.
	ParkReasonSucceeded = "parked_succeeded"
	// ParkReasonRedriveCap is the reason a task is parked after its re-drive
	// budget was spent on a result that never reported done. It is a distinct
	// token from ParkReasonSucceeded on purpose: the two parks have opposite
	// outcomes — one is finished work, the other is an escalation — and a shared
	// token made a failed run's section byte-identical to a finished one's.
	ParkReasonRedriveCap = "parked_redrive_cap"
	// ParkReasonCompleteGate is the reason a task is parked after vault-api's
	// complete gate refused its succeeded-Job park's `status: completed` write
	// (an open Success Criteria box or no # Results / # Pull Requests evidence
	// section). It is a distinct token from ParkReasonSucceeded: the succeeded
	// park cannot land while the gate is open, so the task escalates to
	// `status: hold` instead of republishing the park or re-spawning the run.
	ParkReasonCompleteGate = "parked_complete_gate"
	// parkReasonSupersededAtSpawn is not a park outcome and must never be
	// produced by a park path. It is the reason line a spawn writes into an
	// existing "## Parked" section so a re-armed record stops advertising the
	// previous run's park. The next real park replaces the section with its own
	// token, so this value is only ever visible between a spawn and that park.
	parkReasonSupersededAtSpawn = "superseded at spawn — a previous run's park no longer describes this record"
)

//counterfeiter:generate -o ../mocks/result_publisher.go --fake-name FakeResultPublisher . ResultPublisher

// ResultPublisher publishes agent-task-v1-request commands to Kafka so the
// controller writes them to the vault task file.
type ResultPublisher interface {
	// PublishSpawnNotification publishes spawn_notification, current_job,
	// job_started_at, and claude_session_id without touching any other
	// frontmatter keys.
	PublishSpawnNotification(
		ctx context.Context,
		task lib.Task,
		jobName string,
		sessionID string,
	) error
	// PublishFailure publishes a zombie failure: clears current_job and atomically
	// bumps trigger_count by 1 via a paired IncrementFrontmatterCommand. Leaves
	// phase, status, and assignee untouched — the escalation is the controller's
	// increment executor, which clears assignee once trigger_count reaches an
	// explicitly-set max_triggers, and an empty assignee is what surfaces the
	// record in the operator inbox.
	//
	// That cap is opt-in on the key being present: an absent max_triggers means
	// no cap, so a record without the key accrues trigger_count forever and its
	// assignee is never cleared. For the pod_crash_no_stdout class this method
	// therefore arms the cap by writing max_triggers=defaultMaxTriggers when the
	// key is absent — the class is otherwise unreachable, because a crash before
	// the first stdout write leaves nothing for the deliverer to act on. The
	// other seven classes keep their own escalation semantics and are untouched.
	//
	// applyTriggerCap (task/controller/pkg/result/result_writer.go) does NOT cover
	// this path, and reading it as though it did is what left the hole open: it
	// runs on the result-merge path only, while these writes take the atomic
	// frontmatter-command path (buildUpdateModifyFn), which never reaches it.
	//
	// pod is the failed Job's pod as observed by the caller, or nil when the
	// caller has no pod (the zombie sweeper, or an unresolvable pod). It feeds
	// two consumers: the never-scheduled deadline class at the arm gate, and the
	// log tail. A nil pod never arms and yields no tail, and the pod itself is
	// never written to the record.
	//
	// Idempotent per current_job via a TTL'd LRU; concurrent classifications for
	// the same job emit one event.
	PublishFailure(
		ctx context.Context,
		task lib.Task,
		jobName string,
		reason string,
		pod *corev1.Pod,
	) error
	// PublishStoreMissFailure is PublishFailure for a Job whose task has already
	// left the executor's in-memory store, so the record carries no failure of
	// its own and no other path can report one. It writes the same frontmatter
	// and the same `trigger_count` increment, plus a note stating that the record
	// was already terminal, that the Job crashed before producing output, that
	// the entry exists because the crash would otherwise be silent, and that the
	// status is unchanged — the last one because a failure section under a
	// terminal status otherwise reads as a status change that never happened.
	PublishStoreMissFailure(ctx context.Context, task lib.Task, jobName string, reason string) error
	// PublishRunFailure records that a run was stopped without a result by the
	// claim lease manager (claim_fenced or claim_lost). It writes a
	// "## Failure" body section naming the run and reason, clears current_job
	// and sets last_result_status failed — and deliberately does NOT increment
	// trigger_count, arm max_triggers or record a re-drive failure: an
	// infrastructure stop must allow a later re-run and must never count toward
	// the crash class or the trigger cap.
	PublishRunFailure(ctx context.Context, task lib.Task, jobName string, reason string) error
	// PublishClearCurrentJob clears current_job in the vault task frontmatter
	// (writes "" only — no body section, no trigger_count bump, no status/phase
	// touch). Used on the job-success path, where the agent already published its
	// real result and the task is about to be evicted from the TaskStore: without
	// this clear, a succeeded job leaves current_job/job_started_at set forever
	// (the zombie sweeper is blind to it because the task left Snapshot()). The
	// write is idempotent (empty → empty is a no-op visually) and deduped per
	// jobName by the same TTL'd LRU as PublishFailure, so the informer's repeated
	// terminal re-deliveries do not spam Kafka.
	PublishClearCurrentJob(ctx context.Context, task lib.Task, jobName string) error
	// PublishIncrementTriggerCount sends an IncrementFrontmatterCommand that atomically
	// increments trigger_count by 1. Must complete before SpawnJob is called.
	PublishIncrementTriggerCount(ctx context.Context, task lib.Task) error
	// PublishSetTriggerScope sends an UpdateFrontmatterCommand that records a
	// trigger_scope and sets trigger_count to count, in one atomic write. Called
	// instead of PublishIncrementTriggerCount in the two cases where the scope
	// itself has to be written:
	//
	//   - the scope CHANGED (count 1): a re-dispatch against a new phase or a new
	//     ref starts from a fresh budget, counting the spawn about to happen.
	//   - the scope was ABSENT (count = existing trigger_count + 1): the task
	//     predates the field and adopts the current scope WITHOUT a budget reset.
	//     Absent must not be treated as changed — every task in flight today has no
	//     trigger_scope, so resetting on absence would hand each of them a free
	//     budget on the first event after deploy, including one already at cap.
	//
	// This is an UpdateFrontmatterCommand rather than a result publish on purpose.
	// trigger_count is controller-owned: the result writer's ownership guard
	// (MergeFrontmatter in task/controller) discards any incoming counter value, so
	// a reset routed through a result payload would be silently dropped. The atomic
	// frontmatter commands take a different path (buildUpdateModifyFn), which applies
	// Updates directly to the on-disk frontmatter — an explicit, intentional write
	// rather than a stale spawn-time snapshot.
	PublishSetTriggerScope(ctx context.Context, task lib.Task, scope string, count int) error
	// PublishTriggerBudgetRefusal writes a scoped trigger-budget refusal onto the
	// task record: the four trigger_refusal_* keys (count, max, scope, at) and a
	// "## Trigger Budget" body section, and no other key. It never writes
	// "## Failure", so the older cause a record may already carry stays visible;
	// taskcmd.BodySection replaces a section with the same heading, which is why
	// this path must not reuse that heading.
	//
	// The write is deduped per task AND refusal triple (scope, count, max) through
	// the same TTL'd LRU as PublishAbort. Keying on the triple rather than the
	// task alone is load-bearing: a changed scope is a changed refusal and must
	// never be suppressed. The dedupe is needed because the handler reads an
	// informer snapshot that does not yet show a write the controller has not
	// applied, so without it the identical refusal would be re-published every
	// tick.
	PublishTriggerBudgetRefusal(
		ctx context.Context,
		task lib.Task,
		scope string,
		count int,
		maxTriggers int,
	) error
	// PublishTypeMismatchFailure publishes a synthetic failure when the task's task_type
	// is not in the agent's effective type set. Clears assignee and current_job so the
	// task surfaces in the operator inbox via assignee=="" filter. Does not bump
	// trigger_count.
	PublishTypeMismatchFailure(ctx context.Context, task lib.Task, reason string) error
	// PublishRestoreAssignee writes the resolved configuration's assignee back
	// onto a task whose routing value was cleared, so the controller applies the
	// write and the resulting hash change re-publishes TaskUpdated — the event
	// the normal spawn path already consumes. Writes the "assignee" key and
	// nothing else.
	PublishRestoreAssignee(ctx context.Context, task lib.Task, assignee string) error
	// PublishParkLostClaim writes phase "human_review" onto a task whose claim
	// another executor took over and whose Config says not to re-run it. It
	// writes the "phase" key in the frontmatter and, in one command, a "##
	// Parked" body section naming the reason and the claim evidence. status,
	// assignee and the counters stay as they are. human_review is already in the
	// executor's terminal-phase set, so a parked task is never re-spawned and
	// needs no second guard.
	//
	// reason is the path's token; claimKey and previousHolder are the lost-claim
	// path's evidence and are empty on the succeeded path, whose section carries
	// the reason line only.
	PublishParkLostClaim(
		ctx context.Context,
		task lib.Task,
		reason string,
		claimKey string,
		previousHolder string,
	) error
	// PublishParkSucceeded closes a task whose Job succeeded but whose phase
	// never moved — the agent exited 0 without advancing it, so nothing will
	// move it again. It writes status completed and phase done, plus a
	// "## Parked" body section carrying the reason line only: the succeeded
	// path has no claim key or previous holder. done is already in the
	// executor's terminal-phase set, so the reconcile pass stops re-driving it.
	// Without this write the task is eligible on every pass and re-spawned
	// forever; with human_review instead, a finished record never terminalises
	// and has to be closed by hand.
	PublishParkSucceeded(ctx context.Context, task lib.Task) error
	// PublishParkRedriveCap escalates a task whose Job succeeded but whose
	// result never reported done, after its re-drive budget was spent. It writes
	// status hold and phase planning plus a "## Parked" body section, and
	// deliberately writes no terminal outcome: the work did not finish, so
	// closing it would report failed work as completed. status hold is the
	// escalation channel — it leaves the in_progress population while staying
	// open for a human — and the phase moves to planning because vault-cli's
	// lint flags hold alongside an active phase. The reason line names the
	// non-done last_result_status, so the section is distinguishable from the
	// succeeded park's bare token.
	PublishParkRedriveCap(ctx context.Context, task lib.Task) error
	// PublishParkCompleteGate escalates a task whose succeeded-Job park
	// vault-api's complete gate refuses, after the one release that let the
	// agent re-drive it. The park's `status: completed` write can never land
	// while the gate is open (an open # Success Criteria box or no # Results /
	// # Pull Requests evidence section), so the executor must neither republish
	// it forever nor release the spawn again (an unbounded agent re-run loop for
	// uncapped tasks). It writes phase human_review plus a "## Parked" body
	// section naming the refusal. human_review is a terminal phase, so the
	// reconcile never re-spawns the task, and the complete gate only refuses
	// `status: completed`, so it accepts this write.
	PublishParkCompleteGate(ctx context.Context, task lib.Task) error
	// PublishAbort closes a record the consecutive-re-drive cap has decided to
	// stop driving. It writes status aborted plus the close-out pair vault-cli
	// requires (aborted_reason and gate_successor) and clears current_job. It
	// writes those four keys and no others. Idempotent per task: an already
	// aborted task is left alone, and a publish is deduped through the same
	// TTL'd LRU as PublishFailure. streak is the cap's count at the time of the
	// decision, carried for the log line only — the reason store's ref count is
	// deliberately not the streak count.
	PublishAbort(ctx context.Context, task lib.Task, reason string, streak int) error
	// PublishQueueEntry records when a task first started waiting behind the
	// concurrency cap. It publishes queued_at and touches no other key.
	PublishQueueEntry(ctx context.Context, task lib.Task, queuedAt string) error
	// PublishRaw publishes a raw payload for testing error paths.
	PublishRaw(ctx context.Context, operation base.CommandOperation, payload interface{}) error
}

// NewResultPublisher creates a ResultPublisher. claimRefClientFactory may be
// nil — claim mode off, or a mode that never built a client — in which case no
// failure reason is recorded and every publish behaves exactly as before.
//
// podLogReader may be nil, in which case no log tail is captured and every
// failure section is composed exactly as it was before the tail feature.
//
// A nil capture (the default) leaves the tail behaviour exactly as it was before
// the capture: every publish falls back to podLogReader or writes no tail.
func NewResultPublisher(
	syncProducer libkafka.SyncProducer,
	topicPrefix base.TopicPrefix,
	currentDateTime libtime.CurrentDateTimeGetter,
	claimRefClientFactory ClaimRefClientFactory,
	podLogReader PodLogReader,
	opts ...ResultPublisherOption,
) ResultPublisher {
	p := &resultPublisher{
		commandObjectSender: cdb.NewCommandObjectSender(
			syncProducer,
			topicPrefix,
			log.DefaultSamplerFactory,
		),
		currentDateTime:       currentDateTime,
		claimRefClientFactory: claimRefClientFactory,
		podLogReader:          podLogReader,
		dedupe:                newDedupe(dedupeCapacity, currentDateTime),
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// ResultPublisherOption configures a ResultPublisher.
type ResultPublisherOption func(*resultPublisher)

// WithResultPublisherLogCapture makes the publisher compose a failure's log
// tail from the per-Job capture when one exists, falling back to the
// PodLogReader otherwise. A nil capture leaves every publish exactly as it was
// before the capture.
func WithResultPublisherLogCapture(capture LogCapture) ResultPublisherOption {
	return func(p *resultPublisher) { p.logCapture = capture }
}

// WithResultPublisherCluster makes a spawn that stamps claude_session_id also
// record where that session runs, as claude_session_host: k8s/<cluster>. The
// session's transcript never leaves the Job's pod, so the field tells an operator
// why the id cannot be resumed on a laptop. An empty cluster records no host,
// which reads as unknown.
func WithResultPublisherCluster(cluster string) ResultPublisherOption {
	return func(p *resultPublisher) {
		if cluster != "" {
			p.sessionHost = "k8s/" + cluster
		}
	}
}

// ttlDedupe implements a minimal TTL'd LRU with RWMutex for publish-layer dedupe.
// The eviction order is tracked via a separate []string so map lookups never
// hold stale slice indices after the oldest entry is shifted out.
type ttlDedupe struct {
	mu       sync.RWMutex
	capacity int
	ttl      time.Duration
	order    []string             // insertion order; index 0 is oldest
	seen     map[string]time.Time // jobName -> insertion ts; existence = "in dedupe window"
	now      libtime.CurrentDateTimeGetter
}

func newDedupe(capacity int, now libtime.CurrentDateTimeGetter) *ttlDedupe {
	return &ttlDedupe{
		capacity: capacity,
		ttl:      dedupeTTL,
		order:    make([]string, 0, capacity),
		seen:     make(map[string]time.Time, capacity),
		now:      now,
	}
}

// checkDedupe returns true if a non-expired entry exists for jobName.
// No mutation occurs.
func (d *ttlDedupe) checkDedupe(jobName string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	ts, ok := d.seen[jobName]
	if !ok {
		return false
	}
	return d.now.Now().Time().Sub(ts) < d.ttl
}

// recordDedupe inserts or refreshes the entry for jobName with the current timestamp.
// Evicts the oldest entry if at capacity.
func (d *ttlDedupe) recordDedupe(jobName string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.now.Now().Time()
	if _, ok := d.seen[jobName]; ok {
		d.seen[jobName] = now // refresh ts
		return
	}
	if len(d.order) >= d.capacity {
		oldest := d.order[0]
		d.order = d.order[1:]
		delete(d.seen, oldest)
	}
	d.order = append(d.order, jobName)
	d.seen[jobName] = now
}

// forgetDedupe drops the entry for jobName so a later publish for the same job is
// not suppressed. It is the release half of a claim taken by recordDedupe at the
// start of a publish: the claim suppresses a second writer racing the first, and
// dropping it on an error return keeps the retry path alive. Without it a publish
// whose trigger_count increment failed would leave the job claimed for the whole
// TTL and the next cycle's retry would be silently swallowed.
func (d *ttlDedupe) forgetDedupe(jobName string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.seen[jobName]; !ok {
		return
	}
	delete(d.seen, jobName)
	for i, name := range d.order {
		if name == jobName {
			d.order = append(d.order[:i], d.order[i+1:]...)
			return
		}
	}
}

// resultPublisher implements ResultPublisher by sending CQRS command objects to Kafka.
type resultPublisher struct {
	commandObjectSender cdb.CommandObjectSender
	currentDateTime     libtime.CurrentDateTimeGetter
	dedupe              *ttlDedupe
	// claimRefClientFactory builds the client the reason store records through.
	// Nil under claim mode off.
	claimRefClientFactory ClaimRefClientFactory
	// podLogReader reads the failed pod's log tail at publish time. Nil means
	// log capture is off, and every publish then behaves exactly as before.
	podLogReader PodLogReader
	// logCapture holds the running Job pod's log, captured while the container
	// ran. It is consulted before podLogReader because by publish time the
	// container is terminated and the API refuses the read. Nil means no capture
	// is wired and every publish behaves exactly as before.
	logCapture LogCapture
	// sessionHost is written next to a claude_session_id this executor stamps.
	// Empty when the executor's cluster is not configured.
	sessionHost string
	// reasonStoreOnce guards the lazy construction below. PublishFailure is
	// called from more than one goroutine (the Job and Pod informers), and the
	// precommit gate runs with -race=false, so an unguarded nil-check would ship
	// as a silent data race.
	reasonStoreOnce sync.Once
	reasonStore     claim.RedriveReasonStore
	// streakStoreOnce guards the lazily-built streak store. The publisher owns
	// the streak because the streak counts PUBLISHED FAILURES: the write happens
	// here, beside the reason write, so the count and the evidence it is
	// classified from can never diverge.
	streakStoreOnce sync.Once
	streakStore     claim.RedriveStreakStore
}

// redriveReasonStore returns the lazily-built reason store, or nil when no
// claim ref client factory was injected. A nil store means "no evidence": the
// failure publish still succeeds and nothing is recorded.
func (p *resultPublisher) redriveReasonStore() claim.RedriveReasonStore {
	if p.claimRefClientFactory == nil {
		return nil
	}
	p.reasonStoreOnce.Do(func() {
		refClient := p.claimRefClientFactory()
		if refClient == nil {
			return
		}
		p.reasonStore = claim.NewRedriveReasonStore(refClient, p.currentDateTime)
	})
	return p.reasonStore
}

// redriveStreakStore returns the lazily-built streak store, or nil when no claim
// ref client factory was injected. A nil store means the streak is not tracked
// here at all, and the handler falls back to its in-memory floor.
func (p *resultPublisher) redriveStreakStore() claim.RedriveStreakStore {
	if p.claimRefClientFactory == nil {
		return nil
	}
	p.streakStoreOnce.Do(func() {
		refClient := p.claimRefClientFactory()
		if refClient == nil {
			return
		}
		p.streakStore = claim.NewRedriveStreakStore(refClient, p.currentDateTime)
	})
	return p.streakStore
}

// recordRedriveFailure advances the task's re-drive streak by one, at its
// current phase. It is the ONLY writer of the streak, and it runs only from
// PublishFailure.
//
// That placement is the whole fix. The streak used to advance on every
// successful spawn, while a reason was recorded only here — so a spawn that
// published no failure (an exit-0 human park, a successful run, a reconcile
// re-drive whose Job vanished) advanced the streak with no evidence behind it.
// At the cap the classifier then had no reasons to read, returned unknown, and
// refused the record forever with no abort and no release: the permanent
// class=unknown strand. Counting failures instead of spawns makes the count and
// the evidence the same KIND of thing, and lets a task that keeps succeeding or
// parks for a human leave the budget entirely rather than consume it.
//
// It does not make them the same WRITE. The streak and the reason are two
// separate git-rest puts, so a reason write that fails after a successful streak
// write leaves count > len(reasons). That is bounded, not silent: partial
// evidence classifies as transient and terminates at
// maxConsecutiveRedrives+transientRedriveBudget, and a count with no reasons
// behind it degrades to class=unknown until RedriveStreakLeaseDuration (6 h)
// releases it. The same non-atomicity already applied to the reason path.
//
// The dedupe that keeps one failed Job from counting twice is ttlDedupe, an
// in-process map, so two executor replicas that both observe the same Job's
// terminal failure can each Record it. That tightens the cap (a premature abort)
// rather than bypassing it, and the duplicate publish already applied to the
// reason write before this change; it is noted rather than fixed here.
//
// When the streak is still at 0 this failure starts a new streak, so the
// task's reason refs are cleared first: a reason set left by an earlier streak
// would otherwise satisfy the classifier's window on partial evidence and could
// close the record as broken. The clear must precede the Record, and the caller
// records the new reason after this call, so the new streak's evidence starts
// empty and gains exactly the reason being published.
//
// A store failure is logged and swallowed, exactly as recordRedriveReason
// swallows one: recording evidence must never fail a failure publish.
func (p *resultPublisher) recordRedriveFailure(ctx context.Context, task lib.Task) {
	store := p.redriveStreakStore()
	if store == nil {
		return
	}
	phase := taskPhase(task)
	count, countErr := store.Count(ctx, string(task.TaskIdentifier), phase)
	switch {
	case countErr != nil:
		glog.Warningf(
			"event=redrive_streak_read_failed task=%s phase=%q error=%v",
			task.TaskIdentifier,
			phase,
			countErr,
		)
	case count == 0:
		p.clearReasonsForNewStreak(ctx, task, phase)
	}
	if err := store.Record(ctx, string(task.TaskIdentifier), phase); err != nil {
		glog.Warningf(
			"event=redrive_streak_write_failed task=%s phase=%q error=%v",
			task.TaskIdentifier,
			phase,
			err,
		)
	}
}

// clearReasonsForNewStreak clears the task's reason refs when the streak is
// still at 0, i.e. the failure about to be recorded starts a new streak. A
// reason set left by an earlier streak would otherwise satisfy the classifier's
// window on partial evidence and could close the record as broken. Both the
// store lookup and the clear are logged and swallowed.
func (p *resultPublisher) clearReasonsForNewStreak(
	ctx context.Context,
	task lib.Task,
	phase string,
) {
	reasonStore := p.redriveReasonStore()
	if reasonStore == nil {
		return
	}
	if err := reasonStore.Clear(ctx, string(task.TaskIdentifier)); err != nil {
		glog.Warningf(
			"event=redrive_reason_write_failed task=%s phase=%q error=%v",
			task.TaskIdentifier,
			phase,
			err,
		)
	}
}

// recordRedriveReason persists the failure reason of the task's current phase.
// A recognised ZombieReason is stored verbatim; anything else, including the
// formatted "pod_oom_killed (OOMKilled/137)" form, is normalised to "unknown" or
// its parsed value — the formatted string's spaces and parentheses are not
// valid claim key segments. A store failure is logged and swallowed: recording
// evidence must never fail a failure publish.
func (p *resultPublisher) recordRedriveReason(
	ctx context.Context,
	task lib.Task,
	reason string,
) {
	store := p.redriveReasonStore()
	if store == nil {
		return
	}
	normalized := claim.RedriveReasonUnknown
	if parsed, ok := ParseZombieReason(reason); ok {
		normalized = parsed.String()
	}
	phase := taskPhase(task)
	if err := store.Record(ctx, string(task.TaskIdentifier), phase, normalized); err != nil {
		glog.Warningf(
			"event=redrive_reason_write_failed task=%s phase=%q error=%v",
			task.TaskIdentifier,
			phase,
			err,
		)
	}
}

// taskPhase returns the task's phase as a string, or "" when it carries none.
// The reason ref normalizes "" to the frozen "none" component.
func taskPhase(task lib.Task) string {
	if phase := task.Frontmatter.Phase(); phase != nil {
		return string(*phase)
	}
	return ""
}

// targetVaultFromTask reads the task's frontmatter "target_vault" key and
// returns it as a string, returning "" when the key is absent or holds a
// non-string value. TaskFrontmatter.String returns (string, bool) — the
// discarded second value is the found/type-assert flag, not an error; "" on
// false is exactly the documented fallback. The executor serves all vaults
// ("shared") and must never inject its own vault name, so the routing stamp
// always comes from the task.
func targetVaultFromTask(task lib.Task) string {
	vault, _ := task.Frontmatter.String("target_vault")
	return vault
}

// hasValidSessionUUID reports whether the task already carries a parseable
// session UUID. The vault API treats a valid UUID as immutable, so a spawn
// notification must not name a new one when this is true.
func hasValidSessionUUID(task lib.Task) bool {
	raw, ok := task.Frontmatter.String("claude_session_id")
	if !ok || raw == "" {
		return false
	}
	_, err := uuid.Parse(raw)
	return err == nil
}

func (p *resultPublisher) PublishSpawnNotification(
	ctx context.Context,
	task lib.Task,
	jobName string,
	sessionID string,
) error {
	updates := lib.TaskFrontmatter{
		"spawn_notification": true,
		"current_job":        jobName,
		"job_started_at":     p.currentDateTime.Now().UTC().Format("2006-01-02T15:04:05Z07:00"),
		// Cleared at spawn so the value the park gate reads describes THIS
		// run, not the last one that managed to deliver. Two cases need it.
		// An agent that reports failure with an empty Output publishes no
		// frontmatter at all — the passthrough generator stamps onto
		// result.Output — so without this the controller's on-disk-first
		// merge keeps the previous run's `done` and the park fires on a
		// stale value. And a Job that exits 0 without delivering at all
		// leaves the field empty rather than inheriting a success it never
		// had. Empty is the safe direction: the park requires `done`, so an
		// empty field re-drives instead of parking.
		"last_result_status": "",
	}
	// The vault API refuses to overwrite a live session UUID with a different
	// value (409 session_uuid_immutable), and one refused key fails the WHOLE
	// update-frontmatter patch. Sending the fresh per-spawn session id on a task
	// that already carries one therefore dropped current_job, job_started_at and
	// last_result_status with it — measured 2026-12-22 on the four repeated
	// prototype tasks, whose job_started_at stayed at 2026-12-14 while their
	// Jobs were re-spawned through the night. Only the first spawn stamps the
	// session id; later spawns keep the one the task already carries.
	if !hasValidSessionUUID(task) {
		updates["claude_session_id"] = sessionID
		if p.sessionHost != "" {
			updates["claude_session_host"] = p.sessionHost
		}
	}
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates:        updates,
	}
	// A re-armed task can still carry the park a PREVIOUS run wrote. The
	// frontmatter above is cleared for the same reason, but the body section is
	// what a reader greps: a record re-armed out of a park kept
	// "## Parked / Reason: parked_succeeded" while the new run was failing, so
	// the file read as finished work beside its own fresh "## Failure" —
	// measured 2026-11-18 on Prototype US500 EmaPullback M15. Superseding here
	// makes the body describe THIS run: the next real park replaces the section
	// with its own reason, and a run that never parks leaves an explicit
	// supersede marker rather than a stale success.
	//
	// Guarded on the section being present: ReplaceOrAppendSection APPENDS when
	// the heading is absent, so writing unconditionally would stamp a
	// "## Parked" onto every task the fleet spawns. task.Content carries the
	// body from the controller's event; an empty one simply skips the write.
	if delivery.HasSection(string(task.Content), "## Parked") {
		cmd.Body = &taskcmd.BodySection{
			Heading: "## Parked",
			Section: "## Parked\n\n- **Reason:** " + parkReasonSupersededAtSpawn + "\n",
		}
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

// crashFailureUpdates builds the frontmatter Updates for a zombie failure. Every
// class clears current_job. The pod_crash_no_stdout class additionally arms the
// trigger cap, because it is the one class whose counter nothing acts on: the
// deliverer never sees the record (the pod died before writing stdout), so no
// outcome is ever published for it, and without a cap the controller's
// assignee-clear — the only operator-inbox signal this path has — never fires.
//
// The same cap is armed for the pod_not_scheduled class: the Job's pod could not
// be placed on any node, so it can never run and would otherwise re-queue
// forever. That classification is produced by the zombie sweeper, which is the
// only component that can still observe the pod — see the note below.
//
// A deadline_exceeded failure does NOT arm, and the pod argument is not
// consulted. The Job controller deletes the pod one second BEFORE it stamps the
// Job's DeadlineExceeded condition (measured on nuke dev 2026-11-04), so a
// failure-time pod lookup returns nothing for exactly the class that matters;
// gating on it would leave every spec green while the runtime never armed. That
// is what the first attempt at this fix did, and a live replay ran trigger_count
// from 1 to 11 with no max_triggers ever written. The pod argument survives for
// the log-tail capture, which has its own reason to want it.
//
// The gate is ParseZombieReason, not string equality. PublishFailure takes reason
// as a raw string and is shared by all eight ZombieReason values, several of
// which already carry their own escalation semantics; matching on the parsed
// vocabulary keeps a suffixed form such as "pod_oom_killed (OOMKilled/137)"
// correctly classified as its own class rather than falling through to a literal
// comparison that cannot match it.
//
// An already-present max_triggers is left alone, for both arming classes. The
// controller's write path is a blind Updates apply, so writing here would
// clobber an operator's deliberate budget — the store holds records at 5 and 6,
// and halving one of those is a regression, not a repair. The presence check
// sits after the class gate so it protects both classes.
//
// Every return is logged with the values the decision tested, not just its
// verdict. This function is the only place the crash class arms a record, and a
// record that arrives at the controller without the key is indistinguishable
// from one whose class never matched — both leave the escalation inert with no
// error anywhere. Printing the raw reason, its parsed form, the task and job
// identity, and the presence flag with the cached value is what separates "the
// in-memory task already carried a budget the vault file does not" (a divergence
// between two views of one task) from "the class gate rejected it". The level is
// V(2) because both dev and prod run the executor with -v=2; a higher level
// would make the line invisible exactly where it is needed.
//
// Every line is named event=crash_arm_decision and carries a decision= field,
// because this function only DECIDES: the UpdateFrontmatterCommand it feeds is
// published by the caller, and a failed publish returns an error there without
// the record ever receiving the key. A line reading "armed" would then assert an
// outcome no code here has reached, and an operator grepping for it would be
// told the cap was armed on a write that failed — the same false green this
// instrumentation exists to remove. Publish failure is reported by the caller.
func crashFailureUpdates(
	task lib.Task,
	jobName, reason string,
) lib.TaskFrontmatter {
	updates := lib.TaskFrontmatter{"current_job": ""}
	parsed, parsedOK := ParseZombieReason(reason)
	// The never-scheduled class is armed on the sweeper's classification, not on
	// a pod read here: the Job controller deletes the pod one second BEFORE it
	// stamps the Job's DeadlineExceeded condition, so a failure-time lookup
	// returns nothing for exactly the class that matters (measured on nuke dev
	// 2026-11-04). pod still feeds the log tail; it no longer gates the arm.
	armClass := parsedOK && (parsed == ZombieReasonPodCrashNoStdout ||
		parsed == ZombieReasonPodNotScheduled)
	if !armClass {
		glog.V(2).Infof(
			"event=crash_arm_decision task=%s job=%s reason=%q parsed=%q parsed_ok=%t "+
				"decision=not_crash_class",
			task.TaskIdentifier, jobName, reason, parsed.String(), parsedOK,
		)
		return updates
	}
	cachedMax, maxPresent := task.Frontmatter["max_triggers"]
	if maxPresent {
		glog.V(2).Infof(
			"event=crash_arm_decision task=%s job=%s reason=%q parsed=%q parsed_ok=%t "+
				"decision=max_triggers_already_present cached_max_triggers=%v",
			task.TaskIdentifier, jobName, reason, parsed.String(), parsedOK, cachedMax,
		)
		return updates
	}
	glog.V(2).Infof(
		"event=crash_arm_decision task=%s job=%s reason=%q parsed=%q parsed_ok=%t "+
			"decision=arm cached_max_triggers=<absent> max_triggers=%d",
		task.TaskIdentifier, jobName, reason, parsed.String(), parsedOK, defaultMaxTriggers,
	)
	updates["max_triggers"] = defaultMaxTriggers
	return updates
}

func (p *resultPublisher) PublishFailure(
	ctx context.Context,
	task lib.Task,
	jobName string,
	reason string,
	pod *corev1.Pod,
) error {
	return p.publishFailure(ctx, task, jobName, reason, "", pod)
}

// PublishStoreMissFailure publishes the same failure as PublishFailure, with a
// note explaining why the record carries a failure at all.
//
// The reader of such a record could otherwise see a `## Failure` under a
// `status: completed` or `status: aborted` line with nothing to reconcile the
// two, and read the failure as having changed the status. It did not: this path
// writes `current_job: ""`, a `trigger_count` increment and the section, exactly
// as the store-hit path does. How much the note may claim depends on the reason
// — see storeMissFailureNoteFor.
func (p *resultPublisher) PublishStoreMissFailure(
	ctx context.Context,
	task lib.Task,
	jobName string,
	reason string,
) error {
	// The store-miss path carries no pod, so it writes no log tail either. Its
	// taskFromFailedJob sentinel (max_triggers: nil) already suppresses arming,
	// and passing a pod here would be the only way to break that guarantee: the
	// never-scheduled deadline gate would then see a present max_triggers key and
	// stay unarmed only by accident.
	return p.publishFailure(ctx, task, jobName, reason, storeMissFailureNoteFor(reason), nil)
}

// storeMissFailureNoteFor returns the note written into the `## Failure` body when
// the failure was recovered from a Job whose task had already left the executor's
// store.
//
// A store miss on its own guarantees very little: it says the task was absent from
// the in-memory store, which is also true of a deadline_exceeded or pod_oom_killed
// Job, and of a store evicted by a type mismatch or a restart while the vault
// record is still in_progress. Only the pod_crash_no_stdout class died before
// writing stdout, and only for it is the record known to have reached a terminal
// status, so only it gets the full explanation. Everything else gets a note that
// claims just the two things this path actually does.
//
// The gate is ParseZombieReason, not string equality, for the same reason
// crashFailureUpdates uses it: a suffixed form such as "pod_oom_killed
// (OOMKilled/137)" must classify as its own class rather than fall through a
// literal comparison that cannot match it.
func storeMissFailureNoteFor(reason string) string {
	if parsed, ok := ParseZombieReason(reason); ok && parsed == ZombieReasonPodCrashNoStdout {
		return storeMissFailureNote
	}
	return storeMissFailureNoteOther
}

// storeMissFailureNote is written for the pod_crash_no_stdout class. It states the
// four things a later reader needs: the record was already terminal, the Job
// crashed before producing output, the entry exists because that crash would
// otherwise be silent, and the status is unchanged.
const storeMissFailureNote = "- **Note:** this record had already reached its terminal status before the Job " +
	"above ran. The Job crashed before producing any output, so the run left no trace of " +
	"its own on this record. This entry exists because that crash would otherwise be " +
	"silent — the task had already left the executor's in-memory store, so no other path " +
	"could report it. The status above is unchanged: only `current_job` was cleared and " +
	"`trigger_count` incremented.\n"

// storeMissFailureNoteOther is written for every other store miss. It claims only
// what the path guarantees — the task was not in the store, and the write left the
// status alone — because a deadline_exceeded or pod_oom_killed Job may well have
// produced output, and a store evicted by a restart may leave the record still
// in_progress.
const storeMissFailureNoteOther = "- **Note:** this record was not in the executor's in-memory store when the Job " +
	"above failed. The status above is unchanged: only `current_job` was cleared and " +
	"`trigger_count` incremented.\n"

// logTailBlock returns the fenced `- **Log tail:**` block for the failed pod's
// log, or "" when there is no tail to write.
//
// The capture is consulted first because the container is terminated by publish
// time: the API read fails then, but the capture still holds the tail it read
// while the container ran. The API read is the fallback for a capture that never
// started (an executor restart, a pod that never reached Running). A capture
// that exists but holds no output yields no block and does not fall back.
//
// The raw log is redacted HERE, before the section string is composed: an
// unredacted value must never have a moment where it could be logged, returned
// or written. A nil reader and nil capture (log capture off) yields no block.
// A nil pod disables only the API fallback, never the capture: the deadline
// class deletes the pod about a second BEFORE it stamps the Job's
// DeadlineExceeded condition, so a nil pod is the normal state for exactly the
// class whose tail matters most, and the capture is keyed by job name and needs
// no pod. Gating the capture on the pod — as this function first did — made the
// whole mechanism inert for `deadline_exceeded`: measured on nuke dev
// 2026-11-30, job `egress-probe-a594b168-20261130203351` failed at its deadline
// with `log_capture_started`/`log_capture_released` in the executor log, a
// populated buffer, no pod left to read, and no `log_tail_unavailable` line —
// the early nil-pod return had discarded the capture before it was consulted.
// A read failure is logged at
// V(1) and swallowed — the failure record is the point, and losing it to a
// logging failure would be the worse outcome. Redaction and fencing happen here
// only, so there is still exactly one composition point.
func (p *resultPublisher) logTailBlock(
	ctx context.Context,
	task lib.Task,
	jobName string,
	pod *corev1.Pod,
) string {
	if p.podLogReader == nil && p.logCapture == nil {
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
		if p.podLogReader == nil || pod == nil {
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

// logFence returns a backtick fence long enough to contain tail.
//
// A fixed three-backtick fence is not safe here: the tail is container output
// written into a task body that an agent later reads, so a log line carrying
// its own ``` would close the block early and let the rest of the log be read
// as markdown — an injection into a record nobody reviews before it is pushed.
// Markdown closes a fence only with a run at least as long as the opener, so
// one backtick more than the longest run in the tail always contains it. An
// ordinary tail still gets the usual three, which is what the composed-body
// spec asserts.
func logFence(tail string) string {
	longest := 0
	run := 0
	for _, r := range tail {
		if r == '`' {
			run++
			if run > longest {
				longest = run
			}
			continue
		}
		run = 0
	}
	if longest < 2 {
		longest = 2
	}
	return strings.Repeat("`", longest+1)
}

func (p *resultPublisher) publishFailure(
	ctx context.Context,
	task lib.Task,
	jobName string,
	reason string,
	note string,
	pod *corev1.Pod,
) error {
	// Released on every return path below — deduped, erroring, or successful. The
	// read happens later in this same call (logTailBlock), while the entry still
	// exists; the deferred release is what makes the entry disappear once the
	// publish returns.
	if p.dedupe.checkDedupe(jobName) {
		glog.V(2).Infof("event=zombie_dedupe job=%s task=%s", jobName, task.TaskIdentifier)
		return nil
	}
	// Released on every return path below — erroring or successful — but only by the
	// writer that actually claimed the job. A DEDUPED writer must not release: it
	// returned above, before this defer, because the claiming writer may still be
	// composing its tail from the very buffer a release would drop.
	if p.logCapture != nil {
		defer p.logCapture.Release(jobName)
	}
	// Claim the job BEFORE publishing, not after. A failed Job reaches more than one
	// writer — the Job-condition path and the pod-state path both call PublishFailure
	// for the same job, and the store-miss path does too — and they race: measured on
	// nuke dev 2026-11-30, job egress-probe-442591c0-20261130212448 published a
	// tail-carrying body at 21:35:19.20 and a note-only store-miss body 0.8 s later
	// that replaced it, because the key was recorded only after the first send
	// returned. The claim is dropped on every error return below, so the retry
	// semantics the increment depends on are unchanged.
	p.dedupe.recordDedupe(jobName)

	now := p.currentDateTime.Now().UTC().Format(time.RFC3339)
	section := fmt.Sprintf(
		"## Failure\n\n- **Timestamp:** %s\n- **Job:** %s\n- **Reason:** %s\n%s%s",
		now,
		jobName,
		reason,
		note,
		p.logTailBlock(ctx, task, jobName, pod),
	)
	updateCmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates:        crashFailureUpdates(task, jobName, reason),
		Body: &taskcmd.BodySection{
			Heading: "## Failure",
			Section: section,
		},
	}
	if err := p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, updateCmd); err != nil {
		p.dedupe.forgetDedupe(jobName)
		return errors.Wrapf(
			ctx,
			err,
			"publish zombie failure update for task %s",
			task.TaskIdentifier,
		)
	}

	incrementCmd := taskcmd.IncrementFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Field:          "trigger_count",
		Delta:          1,
		JobName:        jobName,
	}
	if err := p.publishRaw(ctx, taskcmd.IncrementFrontmatterCommandOperation, incrementCmd); err != nil {
		p.dedupe.forgetDedupe(jobName)
		return errors.Wrapf(
			ctx,
			err,
			"publish zombie failure trigger_count increment for task %s",
			task.TaskIdentifier,
		)
	}

	// Refresh the claim taken at entry so its TTL runs from the completed publish
	// rather than from the moment it started. The claim already suppresses a second
	// writer; the refresh only lengthens the window it covers.
	//
	// The claim is what makes the retry path safe: both error returns above drop it,
	// so a publish whose increment failed is retried on the next cycle — the
	// duplicate current_job="" write is idempotent (writing empty to already-empty
	// is a no-op visually), and the retry allows trigger_count to eventually bump so
	// the controller's increment executor clears assignee at the cap.
	//
	// Order between the update and the increment is NOT guaranteed: they are two
	// independent commands and nothing keys them to one partition. When the
	// increment lands first it sees no max_triggers and clears nothing, and the
	// cap takes effect from the next failure cycle instead. That costs one cycle,
	// never the escalation: the update is idempotent, so every later cycle finds
	// the key present and the assignee-clear fires there.
	p.dedupe.recordDedupe(jobName)

	// Recorded here, after the dedupe key, so a repeated informer delivery of
	// the same job cannot double-record. The record is swallowed on failure:
	// evidence gathering must never turn a delivered failure into an error.
	//
	// The streak advances BEFORE the reason, and only on this path: the streak
	// counts published failures, so a spawn that publishes none — an exit-0
	// human park, a successful run, a suppressed spawn — never consumes the
	// re-drive budget. See recordRedriveFailure.
	p.recordRedriveFailure(ctx, task)
	p.recordRedriveReason(ctx, task, reason)

	return nil
}

// PublishRunFailure records a run stopped without a result by the claim lease
// manager. See the interface contract for what it deliberately does not write.
func (p *resultPublisher) PublishRunFailure(
	ctx context.Context,
	task lib.Task,
	jobName string,
	reason string,
) error {
	now := p.currentDateTime.Now().UTC().Format(time.RFC3339)
	section := fmt.Sprintf(
		"## Failure\n\n- **Timestamp:** %s\n- **Job:** %s\n- **Reason:** %s\n",
		now,
		jobName,
		reason,
	)
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"current_job":        "",
			"last_result_status": string(lib.AgentStatusFailed),
		},
		Body: &taskcmd.BodySection{
			Heading: "## Failure",
			Section: section,
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

func (p *resultPublisher) PublishClearCurrentJob(
	ctx context.Context,
	task lib.Task,
	jobName string,
) error {
	if p.dedupe.checkDedupe(jobName) {
		glog.V(2).Infof("event=clear_dedupe job=%s task=%s", jobName, task.TaskIdentifier)
		return nil
	}
	updateCmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"current_job": "",
		},
	}
	if err := p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, updateCmd); err != nil {
		return errors.Wrapf(ctx, err, "publish current_job clear for task %s", task.TaskIdentifier)
	}
	p.dedupe.recordDedupe(jobName)
	return nil
}

func (p *resultPublisher) PublishIncrementTriggerCount(ctx context.Context, task lib.Task) error {
	cmd := taskcmd.IncrementFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Field:          "trigger_count",
		Delta:          1,
	}
	return p.publishRaw(ctx, taskcmd.IncrementFrontmatterCommandOperation, cmd)
}

func (p *resultPublisher) PublishSetTriggerScope(
	ctx context.Context,
	task lib.Task,
	scope string,
	count int,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"trigger_scope": scope,
			// Never 0: this cycle is about to spawn, and that spawn must be counted
			// in the same write. Writing 0 and relying on a follow-up increment
			// would need two publishes for one spawn, which can interleave.
			"trigger_count": count,
		},
	}
	if err := p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd); err != nil {
		return errors.Wrapf(
			ctx,
			err,
			"publish set trigger scope for task %s",
			task.TaskIdentifier,
		)
	}
	return nil
}

// triggerRefusalDedupeKey namespaces the refusal triple so a changed scope, count
// or cap is a different key and therefore a different publish.
func triggerRefusalDedupeKey(
	id lib.TaskIdentifier,
	scope string,
	count int,
	maxTriggers int,
) string {
	return fmt.Sprintf("trigger_refusal:%s:%s:%d:%d", id, scope, count, maxTriggers)
}

// PublishTriggerBudgetRefusal writes a "## Trigger Budget" section and nothing
// else. The section heading deliberately differs from "## Failure":
// Markdown.ReplaceSection replaces a section carrying the same heading, so
// writing "## Failure" here would delete the older cause.
//
// ⚠️ It writes NO frontmatter keys. vault-api's typedTaskFields allowlist
// (pkg/handler/task_content.go) refuses the WHOLE request when any named key is
// outside the set, and it does not carry the trigger_refusal_* names — so a
// command carrying them is discarded entirely, body section included, and the
// record stays silent while publishRaw reports success. Measured on dev
// 2026-10-28 against v0.48.0: 105 dedupe hits, one publish, and a controller
// 400 `unknown_field: trigger_refusal_at`. The count, cap, scope and timestamp
// therefore live in the body section only; the keys are owed to that allowlist
// and a follow-up restores them once it carries them.
//
// The dedupe key covers the refusal triple, not just the task, so a changed
// refusal is never suppressed. It is recorded only after publishRaw succeeds: a
// failed send must be retried on the next tick, not remembered as done.
func (p *resultPublisher) PublishTriggerBudgetRefusal(
	ctx context.Context,
	task lib.Task,
	scope string,
	count int,
	maxTriggers int,
) error {
	dedupeKey := triggerRefusalDedupeKey(task.TaskIdentifier, scope, count, maxTriggers)
	if p.dedupe.checkDedupe(dedupeKey) {
		glog.V(2).Infof(
			"event=trigger_refusal_dedupe task=%s scope=%q count=%d max=%d",
			task.TaskIdentifier,
			scope,
			count,
			maxTriggers,
		)
		return nil
	}

	now := p.currentDateTime.Now().UTC().Format(time.RFC3339)
	section := fmt.Sprintf(
		"## Trigger Budget\n\n- **Timestamp:** %s\n- **Refusal:** trigger_count %d >= max_triggers %d\n- **Scope:** %s\n",
		now,
		count,
		maxTriggers,
		scope,
	)
	// Updates stays empty on purpose — see the doc comment: any key outside
	// vault-api's allowlist discards the whole command, body section included.
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Body: &taskcmd.BodySection{
			Heading: "## Trigger Budget",
			Section: section,
		},
	}
	if err := p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd); err != nil {
		return errors.Wrapf(
			ctx,
			err,
			"publish trigger budget refusal for task %s",
			task.TaskIdentifier,
		)
	}
	p.dedupe.recordDedupe(dedupeKey)
	return nil
}

func (p *resultPublisher) PublishTypeMismatchFailure(
	ctx context.Context,
	task lib.Task,
	reason string,
) error {
	now := p.currentDateTime.Now().UTC().Format(time.RFC3339)
	priorAssignee := string(task.Frontmatter.Assignee())
	section := fmt.Sprintf(
		"## Failure\n\n- **Timestamp:** %s\n- **Assignee:** %s\n- **Reason:** %s\n",
		now,
		priorAssignee,
		reason,
	)

	updates := lib.TaskFrontmatter{
		"assignee":    "",
		"current_job": "",
	}
	if priorAssignee != "" {
		updates["previous_assignee"] = priorAssignee
	}

	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates:        updates,
		Body: &taskcmd.BodySection{
			Heading: "## Failure",
			Section: section,
		},
	}
	if err := p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd); err != nil {
		return errors.Wrapf(
			ctx,
			err,
			"publish type mismatch failure for task %s",
			task.TaskIdentifier,
		)
	}
	return nil
}

// PublishRestoreAssignee writes a task's routing value back onto its frontmatter
// after an agent cleared it and parked the task. The value is the resolved
// configuration's assignee — never the task's recorded prior assignee, which is
// a history of what the task carried before it was parked rather than a routing
// decision.
//
// This is an UpdateFrontmatterCommand rather than a result publish for the same
// reason PublishSetTriggerScope is: the write must land on the on-disk
// frontmatter directly (buildUpdateModifyFn), not be merged through the result
// writer's ownership guard. PublishTypeMismatchFailure is the precedent that the
// controller's update path accepts an "assignee" key — it writes that key on the
// failure path.
//
// Updates carries exactly one key, the routing value, and nothing else: this
// restores routing and touches no counter, no scope, no current_job, no status
// and no phase. The write is idempotent — every pass over a task the controller
// has not yet updated re-publishes the same resolved value, and rewriting the
// same assignee is a no-op on the file.
func (p *resultPublisher) PublishRestoreAssignee(
	ctx context.Context,
	task lib.Task,
	assignee string,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"assignee": assignee,
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

// PublishParkLostClaim writes phase "human_review" and a "## Parked" body
// section in one UpdateFrontmatterCommand, so a record never shows the phase
// without the reason it was parked. The section names the reason token and, on
// the lost-claim path, the claim key and the previous holder (or "unavailable"
// when the takeover created a fresh claim over an absent key).
func (p *resultPublisher) PublishParkLostClaim(
	ctx context.Context,
	task lib.Task,
	reason string,
	claimKey string,
	previousHolder string,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"phase": string(domain.TaskPhaseHumanReview),
		},
		Body: &taskcmd.BodySection{
			Heading: "## Parked",
			Section: parkSection(reason, claimKey, previousHolder),
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

// parkSection renders the fixed "## Parked" section. The heading is the first
// line and the section ends with a newline, as taskcmd.BodySection requires.
// An empty claim key means a reason-only park — the succeeded and re-drive-cap
// paths both take that shape: they carry the reason line and nothing else.
// A lost-claim park with no previous holder writes "unavailable" rather than an
// empty field, so the evidence is never a blank line an operator has to
// interpret.
func parkSection(reason, claimKey, previousHolder string) string {
	if claimKey == "" {
		return fmt.Sprintf("## Parked\n\n- **Reason:** %s\n", reason)
	}
	if previousHolder == "" {
		previousHolder = "unavailable"
	}
	return fmt.Sprintf(
		"## Parked\n\n- **Reason:** %s\n- **Claim:** %s\n- **Previous holder:** %s\n",
		reason,
		claimKey,
		previousHolder,
	)
}

// PublishParkSucceeded closes a task whose Job succeeded but whose phase never
// moved, and writes a "## Parked" body section carrying the reason line only.
//
// It deliberately does NOT delegate to PublishParkLostClaim. The two parks share
// a body but not an outcome: a lost claim needs a human to look at it, while a
// succeeded park is finished work. Delegating wrote human_review for both, so a
// finished record never reached a terminal state — measured 2026-11-13, 35 of 55
// open private-agent records were parked_succeeded sitting at human_review and
// every one had to be closed by hand.
//
// status completed is what makes the record terminal for every reader; phase
// done is what the executor's terminal-phase set reads to stop re-driving it.
// Both are written in the same command as the body, so a record never shows one
// without the other.
func (p *resultPublisher) PublishParkSucceeded(
	ctx context.Context,
	task lib.Task,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"status": string(domain.TaskStatusCompleted),
			"phase":  string(domain.TaskPhaseDone),
		},
		Body: &taskcmd.BodySection{
			Heading: "## Parked",
			Section: parkSection(ParkReasonSucceeded, "", ""),
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

// PublishParkRedriveCap escalates a task whose Job succeeded but whose result
// never reported done, after its re-drive budget was spent.
//
// It must never write a terminal outcome — the work did not finish, so closing
// it as completed would report failed work as finished. It must equally not
// leave the record in_progress: the earlier write reused PublishParkLostClaim,
// which writes phase human_review and nothing else, and human_review is in the
// executor's terminal-phase set. The record then read in_progress with no Job
// and was never re-driven — invisible to the pipeline, indistinguishable from a
// finished run, and a standing violation of "no task sits in_progress without a
// job". Measured 2026-11-12: 53 github-update-go records at that triple.
//
// The landing is status hold, which is the escalation channel: the record stays
// open for a human (hold is outside terminalStatuses, so nothing closes it) but
// leaves the in_progress population, and an operator resumes it by setting the
// status back to in_progress. The phase moves to planning in the same write
// because vault-cli's lint flags hold alongside an active phase (execution,
// in_progress, ai_review, human_review) — planning is the only phase that says
// both "not finished" and "a human has to decide how to proceed". Resuming
// therefore restarts at planning, which also re-scopes trigger_count, so a
// re-armed run gets a fresh re-drive budget instead of inheriting the spent one.
//
// The reason line carries the evidence that separates this park from the
// succeeded one: the reason token, the non-done last_result_status, the phase
// the run never left, and the spawn count that spent the budget.
func (p *resultPublisher) PublishParkRedriveCap(
	ctx context.Context,
	task lib.Task,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"status": string(domain.TaskStatusHold),
			"phase":  string(domain.TaskPhasePlanning),
		},
		Body: &taskcmd.BodySection{
			Heading: "## Parked",
			Section: parkSection(redriveCapReason(task), "", ""),
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

// redriveCapReason renders the "## Parked" reason line for a cap-exhausted park.
// The fields are the park's evidence, not decoration: an operator has to be able
// to tell this escalation from the succeeded park by the section alone, which
// writes the bare token and nothing else.
func redriveCapReason(task lib.Task) string {
	resultStatus, ok := task.Frontmatter.String("last_result_status")
	if !ok || resultStatus == "" {
		resultStatus = "absent"
	}
	phase, ok := task.Frontmatter.String("phase")
	if !ok || phase == "" {
		phase = "absent"
	}
	return fmt.Sprintf(
		"%s last_result_status=%s phase=%s trigger_count=%d",
		ParkReasonRedriveCap,
		resultStatus,
		phase,
		task.Frontmatter.TriggerCount(),
	)
}

// PublishParkCompleteGate escalates a task whose succeeded-Job park vault-api's
// complete gate refuses, after the one release that let the agent re-drive it.
// It writes phase human_review plus a "## Parked" body section naming the
// refusal.
//
// It must not release the spawn again: returning "spawn allowed" would re-run a
// task whose Job already succeeded, replacing the republish loop with an
// unbounded agent re-run loop for uncapped tasks. It must not keep republishing
// the succeeded park either: its `status: completed` write can never land while
// the gate is open. human_review is a terminal phase — the reconcile never
// re-spawns a task at a terminal phase — and the complete gate only refuses
// `status: completed`, so it accepts this write. The record stays open for a
// human to finish the criteria or the evidence section and decide.
func (p *resultPublisher) PublishParkCompleteGate(
	ctx context.Context,
	task lib.Task,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"phase": string(domain.TaskPhaseHumanReview),
		},
		Body: &taskcmd.BodySection{
			Heading: "## Parked",
			Section: parkSection(completeGateReason(task), "", ""),
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

// completeGateReason renders the "## Parked" reason line for a complete-gate
// refusal: the reason token plus the evidence that separates this escalation
// from the succeeded park and the re-drive-cap park.
func completeGateReason(task lib.Task) string {
	resultStatus, ok := task.Frontmatter.String("last_result_status")
	if !ok || resultStatus == "" {
		resultStatus = "absent"
	}
	phase, ok := task.Frontmatter.String("phase")
	if !ok || phase == "" {
		phase = "absent"
	}
	return fmt.Sprintf(
		"%s last_result_status=%s phase=%s trigger_count=%d gate=complete_gate_failed",
		ParkReasonCompleteGate,
		resultStatus,
		phase,
		task.Frontmatter.TriggerCount(),
	)
}

// PublishAbort closes a record the consecutive-re-drive cap has stopped
// driving. It writes status, aborted_reason, gate_successor and current_job and
// touches no other key.
//
// gate_successor is not optional: vault-cli freezes the close-out pair as
// aborted_reason + gate_successor, and its SetStatus rejects aborted when
// either is missing, so a task written without it would sit in a state no
// vault-cli write could then reproduce.
//
// This is an UpdateFrontmatterCommand rather than a result publish for the same
// reason PublishSetTriggerScope is: the write must land on the on-disk
// frontmatter directly (buildUpdateModifyFn), not be merged through the result
// writer's ownership guard.
//
// Idempotent twice. A task already carrying status aborted is left untouched,
// and a successful publish is deduped per task through the same TTL'd LRU as
// PublishFailure — the cap check runs on every event and every pass, and a
// write the controller has not yet applied must not be re-published each time.
// The dedupe key is recorded only after publishRaw succeeds, so a failed send
// is retried on the next event instead of being suppressed for the TTL.
func (p *resultPublisher) PublishAbort(
	ctx context.Context,
	task lib.Task,
	reason string,
	streak int,
) error {
	if task.Frontmatter.Status() == domain.TaskStatusAborted {
		return nil
	}
	dedupeKey := "abort:" + string(task.TaskIdentifier)
	if p.dedupe.checkDedupe(dedupeKey) {
		glog.V(2).Infof(
			"event=redrive_abort_dedupe task=%s reason=%s",
			task.TaskIdentifier,
			reason,
		)
		return nil
	}
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"status":         string(domain.TaskStatusAborted),
			"aborted_reason": reason,
			"gate_successor": "none",
			"current_job":    "",
		},
	}
	if err := p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd); err != nil {
		return errors.Wrapf(
			ctx,
			err,
			"publish abort for task %s",
			task.TaskIdentifier,
		)
	}
	metrics.RedriveAbortedTotal.WithLabelValues(reason).Inc()
	// V(0): a record leaving the re-drive loop is not a steady state, so it must
	// be visible without raising a verbosity flag.
	glog.Infof(
		"event=redrive_aborted task=%s task_type=%s reason=%s streak=%d phase=%q",
		task.TaskIdentifier,
		task.Frontmatter.TaskType().String(),
		reason,
		streak,
		taskPhase(task),
	)
	p.dedupe.recordDedupe(dedupeKey)
	return nil
}

// PublishQueueEntry writes only the queued_at key: the moment the task first
// began waiting behind the concurrency cap. Every other frontmatter key is left
// untouched, so a consumer reading the task file can compute a queue age for the
// agent-execution stage without this write disturbing the spawn state.
func (p *resultPublisher) PublishQueueEntry(
	ctx context.Context,
	task lib.Task,
	queuedAt string,
) error {
	cmd := taskcmd.UpdateFrontmatterCommand{
		TaskIdentifier: task.TaskIdentifier,
		TargetVault:    targetVaultFromTask(task),
		Updates: lib.TaskFrontmatter{
			"queued_at": queuedAt,
		},
	}
	return p.publishRaw(ctx, taskcmd.UpdateFrontmatterCommandOperation, cmd)
}

func (p *resultPublisher) publishRaw(
	ctx context.Context,
	operation base.CommandOperation,
	payload interface{},
) error {
	// Payload validation is the publisher's test-suite contract plus the
	// consumer's job (the controller validates each command before persisting);
	// publishRaw intentionally does not re-validate.
	event, err := base.ParseEvent(ctx, payload)
	if err != nil {
		return errors.Wrapf(ctx, err, "parse event for operation %s", operation)
	}

	requestIDCh := make(chan base.RequestID, 1)
	requestIDCh <- base.NewRequestID()
	commandCreator := base.NewCommandCreator(requestIDCh)
	commandObject := cdb.CommandObject{
		Command: commandCreator.NewCommand(
			operation,
			cqrsiam.Initiator("executor"),
			"",
			event,
		),
		SchemaID: lib.TaskV1SchemaID,
	}
	if err := p.commandObjectSender.SendCommandObject(ctx, commandObject); err != nil {
		return errors.Wrapf(ctx, err, "send command for operation %s", operation)
	}
	return nil
}

// PublishRaw exposes publishRaw for testing error path coverage.
func (p *resultPublisher) PublishRaw(
	ctx context.Context,
	operation base.CommandOperation,
	payload interface{},
) error {
	return p.publishRaw(ctx, operation, payload)
}

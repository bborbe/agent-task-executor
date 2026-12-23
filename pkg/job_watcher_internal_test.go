// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
)

var _ = Describe("jobWatcher backoff-limit pod detail", func() {
	var (
		ctx           context.Context
		fakePublisher *fakeResultPublisher
		taskStore     *TaskStore
		watcher       JobWatcher
		testTask      lib.Task
		testTaskID    lib.TaskIdentifier
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakePublisher = &fakeResultPublisher{}
		taskStore = NewTaskStore()
		testTaskID = lib.TaskIdentifier("test-task-uuid-1234")
		testTask = lib.Task{
			TaskIdentifier: testTaskID,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"assignee": "claude",
			},
			Content: lib.TaskContent("do the work"),
		}
		watcher = NewJobWatcher(
			fake.NewSimpleClientset(),
			"test-ns",
			NewEventHandlerConfig(),
			taskStore,
			fakePublisher,
			nil,
			libtime.NewCurrentDateTime(),
		)
	})

	makeJob := func(name string, taskID string, conditions ...batchv1.JobCondition) *batchv1.Job {
		labels := map[string]string{}
		if taskID != "" {
			labels["agent.benjamin-borbe.de/task-id"] = taskID
		}
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "test-ns",
				Labels:    labels,
			},
			Status: batchv1.JobStatus{
				Conditions: conditions,
			},
		}
	}

	backoffCondition := func() batchv1.JobCondition {
		return batchv1.JobCondition{
			Type:    batchv1.JobFailed,
			Status:  corev1.ConditionTrue,
			Reason:  "BackoffLimitExceeded",
			Message: "Job has reached the specified backoff limit",
		}
	}

	deadlineCondition := func() batchv1.JobCondition {
		return batchv1.JobCondition{
			Type:    batchv1.JobFailed,
			Status:  corev1.ConditionTrue,
			Reason:  "DeadlineExceeded",
			Message: "Job was active longer than specified deadline",
		}
	}

	// makeUnscheduledPod builds a pod the Job owns that was never placed on a
	// node — the shape the deadline arm gate classifies as never-scheduled.
	makeUnscheduledPod := func(name, jobName, taskID string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "test-ns",
				Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": taskID},
				OwnerReferences: []metav1.OwnerReference{
					{Kind: "Job", Name: jobName},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodScheduled, Status: corev1.ConditionFalse},
				},
			},
		}
	}

	makeOwnedTerminatedPod := func(name, jobName, taskID, terminatedReason string, exitCode int32, createdAt string) *corev1.Pod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "test-ns",
				Labels: map[string]string{
					"agent.benjamin-borbe.de/task-id": taskID,
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						Kind: "Job",
						Name: jobName,
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								Reason:   terminatedReason,
								ExitCode: exitCode,
							},
						},
					},
				},
			},
		}
		if createdAt != "" {
			t, err := time.Parse(time.RFC3339, createdAt)
			if err != nil {
				panic(err)
			}
			pod.CreationTimestamp = metav1.NewTime(t)
		}
		return pod
	}

	Describe("HandleJob with resolvable pod lister", func() {
		It("publishes pod_oom_killed with OOMKilled/137 detail for an OOMKilled pod", func() {
			taskStore.Store(testTaskID, testTask)
			job := makeJob("job-oom", string(testTaskID), backoffCondition())
			setPodLister(
				watcher,
				makeOwnedTerminatedPod(
					"pod-oom",
					"job-oom",
					string(testTaskID),
					"OOMKilled",
					137,
					"2026-08-16T00:00:00Z",
				),
			)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
			Expect(calledReason).To(Equal("pod_oom_killed (OOMKilled/137)"))
			Expect(calledReason).NotTo(ContainSubstring("deadline_exceeded"))
		})

		It("passes the owned pod to PublishFailure for a backoff-limit failure", func() {
			taskStore.Store(testTaskID, testTask)
			job := makeJob("job-backoff-pod", string(testTaskID), backoffCondition())
			setPodLister(
				watcher,
				makeOwnedTerminatedPod(
					"pod-backoff",
					"job-backoff-pod",
					string(testTaskID),
					"Error",
					1,
					"2026-08-16T00:00:00Z",
				),
			)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			pod := fakePublisher.PublishFailurePodArgsForCall(0)
			Expect(pod).NotTo(BeNil())
			Expect(pod.Name).To(Equal("pod-backoff"))
		})

		It(
			"publishes pod_crash_no_stdout with Error/1 detail for a non-OOM terminated pod",
			func() {
				taskStore.Store(testTaskID, testTask)
				job := makeJob("job-error", string(testTaskID), backoffCondition())
				setPodLister(
					watcher,
					makeOwnedTerminatedPod(
						"pod-error",
						"job-error",
						string(testTaskID),
						"Error",
						1,
						"2026-08-16T00:00:00Z",
					),
				)

				watcher.HandleJob(ctx, job)

				Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
				_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
				Expect(calledReason).To(Equal("pod_crash_no_stdout (Error/1)"))
				Expect(calledReason).NotTo(ContainSubstring("deadline_exceeded"))
				Expect(calledReason).NotTo(ContainSubstring("pod_oom_killed"))
			},
		)

		It(
			"uses the terminal (most recently created) pod's state when a job owns multiple pods",
			func() {
				taskStore.Store(testTaskID, testTask)
				job := makeJob("job-multi", string(testTaskID), backoffCondition())
				setPodLister(
					watcher,
					makeOwnedTerminatedPod(
						"pod-1",
						"job-multi",
						string(testTaskID),
						"Error",
						1,
						"2026-08-16T00:00:00Z",
					),
					makeOwnedTerminatedPod(
						"pod-2",
						"job-multi",
						string(testTaskID),
						"OOMKilled",
						137,
						"2026-08-16T00:05:00Z",
					),
				)

				watcher.HandleJob(ctx, job)

				Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
				_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
				Expect(calledReason).To(Equal("pod_oom_killed (OOMKilled/137)"))
			},
		)

		It("publishes the condition plus the unresolved marker when no pod is resolvable", func() {
			taskStore.Store(testTaskID, testTask)
			job := makeJob("job-empty", string(testTaskID), backoffCondition())
			setPodLister(watcher)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
			Expect(calledReason).To(Equal("BackoffLimitExceeded (pod-unresolved)"))
		})

		It(
			"publishes the condition plus the unresolved marker when the pod lister lookup fails",
			func() {
				taskStore.Store(testTaskID, testTask)
				job := makeJob("job-listererr", string(testTaskID), backoffCondition())
				setPodListerOverride(watcher, "test-ns", errorPodLister{})

				watcher.HandleJob(ctx, job)

				Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
				_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
				Expect(calledReason).To(Equal("BackoffLimitExceeded (pod-unresolved)"))
			},
		)

		It("passes the never-scheduled pod to PublishFailure on a deadline kill", func() {
			// Pins the Job-informer plumbing: without this the arm gate could be
			// fed nil from every production call site and the whole suite would
			// stay green while the never-scheduled fix silently no-ops.
			taskStore.Store(testTaskID, testTask)
			job := makeJob("job-deadline-unscheduled", string(testTaskID), deadlineCondition())
			pod := makeUnscheduledPod("pod-deadline-unscheduled", job.Name, string(testTaskID))
			setPodLister(watcher, pod)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
			Expect(calledReason).To(Equal("deadline_exceeded"))
			Expect(fakePublisher.PublishFailurePodArgsForCall(0)).To(Equal(pod))
		})

		It("passes a nil pod to PublishFailure when the Job owns no pod", func() {
			taskStore.Store(testTaskID, testTask)
			job := makeJob("job-deadline-nopod", string(testTaskID), deadlineCondition())
			setPodLister(watcher)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			Expect(fakePublisher.PublishFailurePodArgsForCall(0)).To(BeNil())
		})

		It(
			"publishes the condition plus the unresolved marker when the owned pod has no non-zero terminated container",
			func() {
				taskStore.Store(testTaskID, testTask)
				job := makeJob("job-running", string(testTaskID), backoffCondition())
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod-running",
						Namespace: "test-ns",
						Labels: map[string]string{
							"agent.benjamin-borbe.de/task-id": string(testTaskID),
						},
						OwnerReferences: []metav1.OwnerReference{
							{
								Kind: "Job",
								Name: "job-running",
							},
						},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
					},
				}
				setPodLister(watcher, pod)

				watcher.HandleJob(ctx, job)

				Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
				_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(0)
				Expect(calledReason).To(Equal("BackoffLimitExceeded (pod-unresolved)"))
			},
		)
	})
})

var _ = Describe("storeMissPublishWindow", func() {
	It("stays inside the publisher dedupe TTL and spans a resync", func() {
		// Inside dedupeTTL, every re-delivery of an already-published failed Job
		// is deduped; past the window the store-miss path no longer publishes, so
		// an expired dedupe entry cannot produce a second ## Failure.
		Expect(storeMissPublishWindow).To(BeNumerically("<", dedupeTTL))
		// Longer than a resync, so a failed publish is retried by a re-delivery.
		Expect(storeMissPublishWindow).To(BeNumerically(">", jobWatcherResyncPeriod))
	})
})

// setPodLister inserts a synced fake informer for "test-ns" seeded with the
// given pods (Run is never called in tests, so PodLister would otherwise
// return nil).
func setPodLister(w JobWatcher, pods ...*corev1.Pod) {
	setPodListerForNamespace(w, "test-ns", pods...)
}

func setPodListerForNamespace(w JobWatcher, namespace string, pods ...*corev1.Pod) {
	jw, ok := w.(*jobWatcher)
	if !ok {
		panic("setPodListerForNamespace: watcher is not a *jobWatcher")
	}
	jw.mu.Lock()
	defer jw.mu.Unlock()
	jw.watched[libk8s.Namespace(namespace)] = true
	jw.synced[libk8s.Namespace(namespace)] = true
	jw.informers[libk8s.Namespace(namespace)] = &fakeNamespaceInformer{
		synced:    true,
		podLister: namespacePodLister(namespace, pods...),
	}
}

// setPodListerOverride inserts a synced fake informer for namespace whose
// lister is the supplied one, so a test can exercise a failing lister.
func setPodListerOverride(w JobWatcher, namespace string, lister corev1listers.PodLister) {
	jw, ok := w.(*jobWatcher)
	if !ok {
		panic("setPodListerOverride: watcher is not a *jobWatcher")
	}
	jw.mu.Lock()
	defer jw.mu.Unlock()
	jw.watched[libk8s.Namespace(namespace)] = true
	jw.synced[libk8s.Namespace(namespace)] = true
	jw.informers[libk8s.Namespace(namespace)] = &fakeNamespaceInformer{
		synced:    true,
		podLister: lister,
	}
}

// errorPodLister is a corev1listers.PodLister stub whose namespace List fails,
// exercising the lister-lookup error branch of terminalPodDetail.
type errorPodLister struct{}

func (errorPodLister) List(_ labels.Selector) ([]*corev1.Pod, error) {
	return nil, nil
}

func (errorPodLister) Pods(_ string) corev1listers.PodNamespaceLister {
	return errorPodNamespaceLister{}
}

type errorPodNamespaceLister struct{}

func (errorPodNamespaceLister) List(_ labels.Selector) ([]*corev1.Pod, error) {
	return nil, context.Canceled
}

func (errorPodNamespaceLister) Get(_ string) (*corev1.Pod, error) {
	return nil, nil
}

// fakeResultPublisher is a test-local recording stand-in for the counterfeiter
// FakeResultPublisher, which cannot be imported here: the mocks package imports
// pkg, and an internal test file (package pkg) importing it would create an
// import cycle. It exposes the same PublishFailure call-recording API the
// counterfeiter fake does, so the spec assertions are unchanged.
type fakeResultPublisher struct {
	publishFailureCalls       []resultPublisherCall
	publishStoreMissFailCalls []resultPublisherCall
	clearCurrentJobCalls      []clearCurrentJobCall
}

type clearCurrentJobCall struct {
	ctx     context.Context
	task    lib.Task
	jobName string
}

type resultPublisherCall struct {
	ctx     context.Context
	task    lib.Task
	jobName string
	reason  string
	pod     *corev1.Pod
}

func (f *fakeResultPublisher) PublishSpawnNotification(
	ctx context.Context,
	task lib.Task,
	jobName string,
	sessionID string,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishFailure(
	ctx context.Context,
	task lib.Task,
	jobName string,
	reason string,
	pod *corev1.Pod,
) error {
	f.publishFailureCalls = append(f.publishFailureCalls, resultPublisherCall{
		ctx:     ctx,
		task:    task,
		jobName: jobName,
		reason:  reason,
		pod:     pod,
	})
	return nil
}

// PublishStoreMissFailure records into its own slice so a spec can tell the two
// failure paths apart: the store-hit path must not be used for a store miss,
// and vice versa.
func (f *fakeResultPublisher) PublishStoreMissFailure(
	ctx context.Context,
	task lib.Task,
	jobName string,
	reason string,
) error {
	f.publishStoreMissFailCalls = append(f.publishStoreMissFailCalls, resultPublisherCall{
		ctx:     ctx,
		task:    task,
		jobName: jobName,
		reason:  reason,
	})
	return nil
}

func (f *fakeResultPublisher) PublishRunFailure(
	context.Context,
	lib.Task,
	string,
	string,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishStoreMissFailureCallCount() int {
	return len(f.publishStoreMissFailCalls)
}

func (f *fakeResultPublisher) PublishStoreMissFailureArgsForCall(
	i int,
) (context.Context, lib.Task, string, string) {
	call := f.publishStoreMissFailCalls[i]
	return call.ctx, call.task, call.jobName, call.reason
}

func (f *fakeResultPublisher) PublishClearCurrentJob(
	ctx context.Context,
	task lib.Task,
	jobName string,
) error {
	f.clearCurrentJobCalls = append(f.clearCurrentJobCalls, clearCurrentJobCall{
		ctx:     ctx,
		task:    task,
		jobName: jobName,
	})
	return nil
}

func (f *fakeResultPublisher) PublishIncrementTriggerCount(
	ctx context.Context,
	task lib.Task,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishSetTriggerScope(
	ctx context.Context,
	task lib.Task,
	scope string,
	count int,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishTriggerBudgetRefusal(
	ctx context.Context,
	task lib.Task,
	scope string,
	count int,
	maxTriggers int,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishTypeMismatchFailure(
	ctx context.Context,
	task lib.Task,
	reason string,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishRestoreAssignee(
	ctx context.Context,
	task lib.Task,
	assignee string,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishParkLostClaim(
	ctx context.Context,
	task lib.Task,
	reason string,
	claimKey string,
	previousHolder string,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishParkSucceeded(
	ctx context.Context,
	task lib.Task,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishParkRedriveCap(
	ctx context.Context,
	task lib.Task,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishParkCompleteGate(
	ctx context.Context,
	task lib.Task,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishQueueEntry(
	ctx context.Context,
	task lib.Task,
	queuedAt string,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishAbort(
	ctx context.Context,
	task lib.Task,
	reason string,
	streak int,
) error {
	return nil
}

func (f *fakeResultPublisher) PublishRaw(
	ctx context.Context,
	operation base.CommandOperation,
	payload interface{},
) error {
	return nil
}

func (f *fakeResultPublisher) PublishFailureCallCount() int {
	return len(f.publishFailureCalls)
}

func (f *fakeResultPublisher) PublishFailureArgsForCall(
	i int,
) (context.Context, lib.Task, string, string) {
	c := f.publishFailureCalls[i]
	return c.ctx, c.task, c.jobName, c.reason
}

func (f *fakeResultPublisher) PublishFailurePodArgsForCall(i int) *corev1.Pod {
	return f.publishFailureCalls[i].pod
}

func (f *fakeResultPublisher) PublishClearCurrentJobCallCount() int {
	return len(f.clearCurrentJobCalls)
}

func (f *fakeResultPublisher) PublishClearCurrentJobArgsForCall(
	i int,
) (context.Context, lib.Task, string) {
	c := f.clearCurrentJobCalls[i]
	return c.ctx, c.task, c.jobName
}

// SC2's fixture: one failed-Job case per value in the closed batch/v1 JobFailed
// reason set, each pinning the published failure_reason. Every case is RED on
// the pre-change build (62c5380), which published pod_crash_no_stdout for all of
// them — that is what makes this fixture discriminating rather than a
// restatement of current behaviour.
var _ = Describe("failureReason closed-set fixture", func() {
	var (
		ctx           context.Context
		fakePublisher *fakeResultPublisher
		taskStore     *TaskStore
		watcher       JobWatcher
		testTask      lib.Task
		testTaskID    lib.TaskIdentifier
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakePublisher = &fakeResultPublisher{}
		taskStore = NewTaskStore()
		testTaskID = lib.TaskIdentifier("test-task-uuid-1234")
		testTask = lib.Task{
			TaskIdentifier: testTaskID,
			Frontmatter: lib.TaskFrontmatter{
				"status":   "in_progress",
				"assignee": "claude",
			},
			Content: lib.TaskContent("do the work"),
		}
		watcher = NewJobWatcher(
			fake.NewSimpleClientset(),
			"test-ns",
			NewEventHandlerConfig(),
			taskStore,
			fakePublisher,
			nil,
			libtime.NewCurrentDateTime(),
		)
	})

	failedJob := func(name, reason string) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "test-ns",
				Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": string(testTaskID)},
			},
			Status: batchv1.JobStatus{
				Conditions: []batchv1.JobCondition{{
					Type:    batchv1.JobFailed,
					Status:  corev1.ConditionTrue,
					Reason:  reason,
					Message: "failed",
				}},
			},
		}
	}

	terminatedPod := func(name, jobName, terminatedReason string, exitCode int32) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "test-ns",
				Labels:    map[string]string{"agent.benjamin-borbe.de/task-id": string(testTaskID)},
				OwnerReferences: []metav1.OwnerReference{
					{Kind: "Job", Name: jobName},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodFailed,
				ContainerStatuses: []corev1.ContainerStatus{{
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							Reason:   terminatedReason,
							ExitCode: exitCode,
						},
					},
				}},
			},
		}
	}

	publishedReason := func(job *batchv1.Job, pods ...*corev1.Pod) string {
		taskStore.Store(testTaskID, testTask)
		if pods == nil {
			setPodLister(watcher)
		} else {
			setPodLister(watcher, pods...)
		}
		before := fakePublisher.PublishFailureCallCount()
		watcher.HandleJob(ctx, job)
		Expect(fakePublisher.PublishFailureCallCount()).To(Equal(before + 1))
		_, _, _, calledReason := fakePublisher.PublishFailureArgsForCall(before)
		return calledReason
	}

	It("names the JobFailed condition on every member of the closed set", func() {
		type fixtureCase struct {
			name      string
			condition string
			pod       *corev1.Pod
			expected  string
		}
		cases := []fixtureCase{
			{
				name:      "BackoffLimitExceeded with a resolvable pod",
				condition: "BackoffLimitExceeded",
				pod:       terminatedPod("pod-a", "job-a", "Error", 137),
				expected:  "pod_crash_no_stdout (Error/137)",
			},
			{
				name:      "BackoffLimitExceeded with an unresolvable pod",
				condition: "BackoffLimitExceeded",
				pod:       nil,
				expected:  "BackoffLimitExceeded (pod-unresolved)",
			},
			{
				name:      "BackoffLimitExceeded with an OOMKilled pod",
				condition: "BackoffLimitExceeded",
				pod:       terminatedPod("pod-b", "job-b", "OOMKilled", 137),
				expected:  "pod_oom_killed (OOMKilled/137)",
			},
			{
				name:      "DeadlineExceeded",
				condition: "DeadlineExceeded",
				pod:       nil,
				expected:  "deadline_exceeded",
			},
			{
				name:      "PodFailurePolicy with a resolvable pod",
				condition: "PodFailurePolicy",
				pod:       terminatedPod("pod-c", "job-c", "Error", 137),
				expected:  "PodFailurePolicy (Error/137)",
			},
			{
				name:      "PodFailurePolicy with an unresolvable pod",
				condition: "PodFailurePolicy",
				pod:       nil,
				expected:  "PodFailurePolicy",
			},
			{
				name:      "reasonless JobFailed with a resolvable pod",
				condition: "",
				pod:       terminatedPod("pod-d", "job-d", "Error", 137),
				expected:  "JobFailed (Error/137)",
			},
			{
				name:      "reasonless JobFailed with an unresolvable pod",
				condition: "",
				pod:       nil,
				expected:  "JobFailed",
			},
		}
		for i, c := range cases {
			name := "job-" + c.name
			job := failedJob(name, c.condition)
			var pods []*corev1.Pod
			if c.pod != nil {
				pod := c.pod.DeepCopy()
				pod.Name = name + "-pod"
				pod.OwnerReferences = []metav1.OwnerReference{{Kind: "Job", Name: name}}
				pods = append(pods, pod)
			}
			Expect(publishedReason(job, pods...)).To(
				Equal(c.expected),
				"case %d (%s): published reason must name the condition", i, c.name,
			)
		}
	})

	It("classifies every published value back into the crash or deadline class", func() {
		for _, reason := range []string{
			"pod_crash_no_stdout (Error/137)",
			"BackoffLimitExceeded (pod-unresolved)",
			"PodFailurePolicy (Error/137)",
			"PodFailurePolicy",
			"JobFailed (Error/137)",
			"JobFailed",
		} {
			parsed, ok := ParseZombieReason(reason)
			Expect(ok).To(BeTrue(), "ParseZombieReason must recognise %q", reason)
			Expect(parsed).To(Equal(ZombieReasonPodCrashNoStdout),
				"%q must classify as the crash class, not not_crash_class", reason)
		}
		parsed, ok := ParseZombieReason("deadline_exceeded")
		Expect(ok).To(BeTrue())
		Expect(parsed).To(Equal(ZombieReasonDeadlineExceeded))
	})
})

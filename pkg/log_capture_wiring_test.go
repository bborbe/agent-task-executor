// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	stderrors "errors"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	libkafka "github.com/bborbe/kafka"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/bborbe/agent-task-executor/mocks"
	"github.com/bborbe/agent-task-executor/pkg"
)

var _ = Describe("log capture wiring", func() {
	var (
		ctx             context.Context
		task            lib.Task
		pod             *corev1.Pod
		currentDateTime libtime.CurrentDateTime
		capture         *mocks.FakeLogCapture
		calls           []string
	)

	BeforeEach(func() {
		ctx = context.Background()
		task = lib.Task{
			TaskIdentifier: lib.TaskIdentifier("test-task-log-capture-wiring"),
			Frontmatter:    lib.TaskFrontmatter{"max_triggers": 3},
		}
		pod = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "agent", Name: "job-1-abcde"},
		}
		currentDateTime = libtime.NewCurrentDateTime()
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-04-18T12:00:00Z"))
		capture = &mocks.FakeLogCapture{}
		calls = nil
	})

	// publisherWith builds a publisher over the capturing producer and the given
	// reader, with the capture wired. The fixture in
	// result_publisher_log_tail_test.go hardcodes the five-argument constructor,
	// so it cannot inject the option; the publisher is built directly here.
	publisherWith := func(producer libkafka.SyncProducer, reader *mocks.FakePodLogReader) pkg.ResultPublisher {
		return pkg.NewResultPublisher(
			producer,
			base.TopicPrefix("develop"),
			currentDateTime,
			nil,
			reader,
			pkg.WithResultPublisherLogCapture(capture),
		)
	}

	Describe("publish path", func() {
		It("composes the buffered tail when the capture has one", func() {
			producer := &capturingSyncProducer{}
			reader := &mocks.FakePodLogReader{}
			reader.TailReturns("from-the-api", nil)
			capture.TailReturns("blocked on https://example.invalid/x", true)

			pub := publisherWith(producer, reader)
			Expect(
				pub.PublishFailure(
					ctx, task, "job-1", "pod_crash_no_stdout", pod,
				),
			).To(Succeed())

			_, updateCmd := decodeUpdateFrontmatterCommand(producer.messages[0])
			Expect(
				updateCmd.Body.Section,
			).To(ContainSubstring("blocked on https://example.invalid/x"))
			Expect(updateCmd.Body.Section).ToNot(ContainSubstring("from-the-api"))
		})

		It("falls back to the API read when no capture exists", func() {
			producer := &capturingSyncProducer{}
			reader := &mocks.FakePodLogReader{}
			reader.TailReturns("from-the-api", nil)
			capture.TailReturns("", false)

			pub := publisherWith(producer, reader)
			Expect(
				pub.PublishFailure(
					ctx, task, "job-1", "pod_crash_no_stdout", pod,
				),
			).To(Succeed())

			_, updateCmd := decodeUpdateFrontmatterCommand(producer.messages[0])
			Expect(updateCmd.Body.Section).To(ContainSubstring("from-the-api"))
		})

		It("redacts the buffered tail before composition", func() {
			producer := &capturingSyncProducer{}
			reader := &mocks.FakePodLogReader{}
			capture.TailReturns("ANTHROPIC_AUTH_TOKEN=zz99887766554\nstill here\n", true)

			pub := publisherWith(producer, reader)
			Expect(
				pub.PublishFailure(
					ctx, task, "job-1", "pod_crash_no_stdout", pod,
				),
			).To(Succeed())

			_, updateCmd := decodeUpdateFrontmatterCommand(producer.messages[0])
			section := updateCmd.Body.Section
			Expect(section).ToNot(ContainSubstring("zz99887766554"))
			Expect(section).To(ContainSubstring("<redacted>"))
			Expect(section).To(ContainSubstring("still here"))
		})

		It("reads the buffer before releasing the capture", func() {
			producer := &capturingSyncProducer{}
			reader := &mocks.FakePodLogReader{}
			capture.TailCalls(func(jobName string) (string, bool) {
				calls = append(calls, "tail")
				return "buffered", true
			})
			capture.ReleaseCalls(func(jobName string) {
				calls = append(calls, "release")
			})

			pub := publisherWith(producer, reader)
			Expect(
				pub.PublishFailure(
					ctx, task, "job-1", "pod_crash_no_stdout", pod,
				),
			).To(Succeed())

			Expect(calls).To(Equal([]string{"tail", "release"}))
			_, updateCmd := decodeUpdateFrontmatterCommand(producer.messages[0])
			Expect(updateCmd.Body.Section).To(ContainSubstring("buffered"))
		})

		It("releases the capture when the publish fails", func() {
			producer := &failingSyncProducer{err: stderrors.New("kafka unavailable")}
			reader := &mocks.FakePodLogReader{}
			capture.TailReturns("buffered", true)
			capture.ReleaseCalls(func(jobName string) {
				calls = append(calls, "release")
			})

			pub := publisherWith(producer, reader)
			err := pub.PublishFailure(
				ctx, task, "job-1", "pod_crash_no_stdout", pod,
			)
			Expect(err).To(HaveOccurred())
			Expect(calls).To(HaveLen(1))
			Expect(calls[0]).To(Equal("release"))
		})

		It("carries the buffered tail for the crashed class", func() {
			producer := &capturingSyncProducer{}
			reader := &mocks.FakePodLogReader{}
			capture.TailReturns("panic: boom", true)

			pub := publisherWith(producer, reader)
			Expect(
				pub.PublishFailure(
					ctx, task, "job-1", "pod_crash_no_stdout (Error/1)", pod,
				),
			).To(Succeed())

			_, updateCmd := decodeUpdateFrontmatterCommand(producer.messages[0])
			section := updateCmd.Body.Section
			Expect(section).To(ContainSubstring("panic: boom"))
			Expect(section).To(ContainSubstring("**Reason:** pod_crash_no_stdout (Error/1)"))
		})

		It("writes no block when the capture exists but is empty", func() {
			producer := &capturingSyncProducer{}
			reader := &mocks.FakePodLogReader{}
			reader.TailReturns("from-the-api", nil)
			capture.TailReturns("", true)

			pub := publisherWith(producer, reader)
			Expect(
				pub.PublishFailure(
					ctx, task, "job-1", "pod_crash_no_stdout", pod,
				),
			).To(Succeed())

			_, updateCmd := decodeUpdateFrontmatterCommand(producer.messages[0])
			section := updateCmd.Body.Section
			Expect(section).ToNot(ContainSubstring("- **Log tail:**"))
			Expect(section).ToNot(ContainSubstring("from-the-api"))
		})
	})

	Describe("watcher path", func() {
		var (
			fakePublisher  *mocks.FakeResultPublisher
			taskStore      *pkg.TaskStore
			fakeKubeClient *fake.Clientset
			watcher        pkg.JobWatcher
			testTask       lib.Task
			testTaskID     lib.TaskIdentifier
		)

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
				Status: batchv1.JobStatus{Conditions: conditions},
			}
		}
		failedCondition := func(msg string) batchv1.JobCondition {
			return batchv1.JobCondition{
				Type:    batchv1.JobFailed,
				Status:  corev1.ConditionTrue,
				Message: msg,
			}
		}
		succeededCondition := func() batchv1.JobCondition {
			return batchv1.JobCondition{
				Type:   batchv1.JobComplete,
				Status: corev1.ConditionTrue,
			}
		}
		runningPod := func(namespace string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job-1-abcde",
					Namespace: namespace,
					Labels: map[string]string{
						"agent.benjamin-borbe.de/task-id": "test-task-uuid-1234",
					},
					OwnerReferences: []metav1.OwnerReference{
						{Kind: "Job", Name: "job-1"},
					},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
		}

		BeforeEach(func() {
			fakePublisher = &mocks.FakeResultPublisher{}
			taskStore = pkg.NewTaskStore()
			fakeKubeClient = fake.NewClientset()
			testTaskID = lib.TaskIdentifier("test-task-uuid-1234")
			testTask = lib.Task{
				TaskIdentifier: testTaskID,
				Frontmatter: lib.TaskFrontmatter{
					"status":   "in_progress",
					"assignee": "claude",
				},
				Content: lib.TaskContent("do the work"),
			}
			watcher = pkg.NewJobWatcher(
				fakeKubeClient,
				"test-ns",
				pkg.NewEventHandlerConfig(),
				taskStore,
				fakePublisher,
				nil,
				currentDateTime,
				pkg.WithJobWatcherLogCapture(capture),
			)
		})

		It("starts a capture when the pod is running", func() {
			watcher.HandlePod(ctx, runningPod("test-ns"))

			Expect(capture.StartCallCount()).To(Equal(1))
			_, taskID, namespace, podName, jobName := capture.StartArgsForCall(0)
			Expect(taskID).To(Equal(lib.TaskIdentifier("test-task-uuid-1234")))
			Expect(namespace).To(Equal("test-ns"))
			Expect(podName).To(Equal("job-1-abcde"))
			Expect(jobName).To(Equal("job-1"))
		})

		It("starts no capture for a pending pod", func() {
			pendingPod := runningPod("test-ns")
			pendingPod.Status.Phase = corev1.PodPending

			watcher.HandlePod(ctx, pendingPod)

			Expect(capture.StartCallCount()).To(Equal(0))
		})

		It("starts the capture ahead of the cache-sync gate", func() {
			// other-ns is not in the watcher's tracked set, so the handler returns
			// at the namespaceReady gate. The capture must still have started: this
			// is the before/after discriminator for the reorder.
			watcher.HandlePod(ctx, runningPod("other-ns"))

			Expect(capture.StartCallCount()).To(Equal(1))
		})

		It("releases the capture when the job succeeds without publishing a failure", func() {
			job := makeJob("job-2", string(testTaskID), succeededCondition())
			taskStore.Store(testTaskID, testTask)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(0))
			Expect(fakePublisher.PublishClearCurrentJobCallCount()).To(Equal(1))
			Expect(capture.ReleaseCallCount()).To(Equal(1))
			Expect(capture.ReleaseArgsForCall(0)).To(Equal("job-2"))
		})

		It("releases the capture when the job fails", func() {
			job := makeJob("job-1", string(testTaskID), failedCondition("OOMKilled"))
			taskStore.Store(testTaskID, testTask)

			watcher.HandleJob(ctx, job)

			Expect(fakePublisher.PublishFailureCallCount()).To(Equal(1))
			Expect(capture.ReleaseCallCount()).To(BeNumerically(">=", 1))
			Expect(capture.ReleaseArgsForCall(0)).To(Equal("job-1"))
		})
	})
})

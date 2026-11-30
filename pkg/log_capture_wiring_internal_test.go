// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	"sync"

	lib "github.com/bborbe/agent"
	libk8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

// recordingLogCapture records every Release call. It is hand-written rather
// than using the generated fake because that package imports pkg, and an
// internal package pkg test importing it fails with "import cycle not allowed
// in test".
type recordingLogCapture struct {
	mu       sync.Mutex
	released []string
}

func (r *recordingLogCapture) Start(
	ctx context.Context,
	taskID lib.TaskIdentifier,
	namespace, podName, jobName string,
) {
}

func (r *recordingLogCapture) Tail(jobName string) (string, bool) {
	return "", false
}

func (r *recordingLogCapture) Release(jobName string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = append(r.released, jobName)
}

// handlerRecordingInformer stores the pod event handler registered on it so a
// spec can invoke DeleteFunc directly.
type handlerRecordingInformer struct {
	mu         sync.Mutex
	podHandler cache.ResourceEventHandler
}

func (f *handlerRecordingInformer) Start(ctx context.Context) {}

func (f *handlerRecordingInformer) HasSynced() bool { return true }

func (f *handlerRecordingInformer) AddJobEventHandler(
	handler cache.ResourceEventHandler,
) error {
	return nil
}

func (f *handlerRecordingInformer) AddPodEventHandler(
	handler cache.ResourceEventHandler,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.podHandler = handler
	return nil
}

func (f *handlerRecordingInformer) PodLister() corev1listers.PodLister { return nil }

func (f *handlerRecordingInformer) deleteFunc() func(interface{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	funcs, ok := f.podHandler.(cache.ResourceEventHandlerFuncs)
	Expect(ok).To(BeTrue())
	return funcs.DeleteFunc
}

var _ = Describe("log capture wiring (pod delete handler)", func() {
	It("releases the capture when the pod is deleted", func() {
		ctx := context.Background()
		capture := &recordingLogCapture{}
		currentDateTime := libtime.NewCurrentDateTime()

		jw, ok := NewJobWatcher(
			fake.NewClientset(),
			"test-ns",
			NewEventHandlerConfig(),
			NewTaskStore(),
			nil,
			nil,
			currentDateTime,
			WithJobWatcherLogCapture(capture),
		).(*jobWatcher)
		Expect(ok).To(BeTrue())

		informer := &handlerRecordingInformer{}
		jw.newNamespaceInformer = func(
			kubernetes.Interface,
			libk8s.Namespace,
		) (jobWatcherNamespaceInformer, error) {
			return informer, nil
		}
		Expect(jw.startNamespaceInformer(ctx, "test-ns")).To(Succeed())

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-1-abcde",
				Namespace: "test-ns",
				OwnerReferences: []metav1.OwnerReference{
					{Kind: "Job", Name: "job-1"},
				},
			},
		}

		informer.deleteFunc()(pod)
		Expect(capture.released).To(HaveLen(1))
		Expect(capture.released[0]).To(Equal("job-1"))

		// A tombstone is the informer-gap delivery this handler exists for.
		// Release is idempotent, so assert the call, not the buffer state.
		informer.deleteFunc()(cache.DeletedFinalStateUnknown{Obj: pod})
		Expect(capture.released).To(HaveLen(2))
		Expect(capture.released[1]).To(Equal("job-1"))
	})
})

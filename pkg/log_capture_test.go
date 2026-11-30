// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	stderrors "errors"

	lib "github.com/bborbe/agent"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/bborbe/agent-task-executor/pkg"
)

var _ = Describe("logCapture", func() {
	It("requests a following stream with the line bound", func() {
		const namespace = "agent"
		const jobName = "job-1"
		var (
			captured      *corev1.PodLogOptions
			namespaceSeen string
		)
		client := fake.NewClientset()
		client.PrependReactor(
			"get",
			"pods",
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "log" {
					return false, nil, nil
				}
				if options, ok := action.(k8stesting.GenericAction).
					GetValue().(*corev1.PodLogOptions); ok {
					captured = options
				}
				namespaceSeen = action.GetNamespace()
				return true, &runtime.Unknown{Raw: []byte("line one\nline two\n")}, nil
			},
		)
		capture := pkg.NewLogCapture(client)

		capture.Start(
			context.Background(),
			lib.TaskIdentifier("task-1"),
			namespace,
			"job-1-abcde",
			jobName,
		)

		Eventually(func() string {
			text, ok := capture.Tail(jobName)
			if !ok {
				return ""
			}
			return text
		}).Should(ContainSubstring("line one"))

		Expect(captured).NotTo(BeNil())
		Expect(captured.Follow).To(BeTrue())
		Expect(captured.TailLines).NotTo(BeNil())
		// logTailMaxLines is unexported from package pkg_test, so the literal 200
		// is asserted here; pkg/log_capture_internal_test.go pins the constant.
		Expect(*captured.TailLines).To(Equal(int64(200)))
		// LimitBytes is deliberately omitted: the kubelet ends a follow stream at
		// that cap, which would keep the first bytes instead of the last.
		Expect(captured.LimitBytes).To(BeNil())
		Expect(namespaceSeen).To(Equal(namespace))
	})

	It("marks itself absent when the stream cannot open", func() {
		const namespace = "agent"
		const jobName = "job-1"
		client := fake.NewClientset()
		client.PrependReactor(
			"get",
			"pods",
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "log" {
					return false, nil, nil
				}
				return true, nil, stderrors.New(`pods "job-1-abcde" not found`)
			},
		)
		capture := pkg.NewLogCapture(client)

		// Both the Start and the wait must run inside the callback: the diagnostic
		// is emitted by the goroutine Start spawns, so a callback that returns right
		// after Start races the log line and captures nothing.
		out := captureGlogStderr(func() {
			capture.Start(
				context.Background(),
				lib.TaskIdentifier("task-1"),
				namespace,
				"job-1-abcde",
				jobName,
			)
			Eventually(func() bool {
				_, ok := capture.Tail(jobName)
				return ok
			}).Should(BeFalse())
		})

		Expect(out).To(ContainSubstring("event=log_capture_unavailable"))
		Expect(out).To(ContainSubstring(jobName))
		Expect(out).To(ContainSubstring(namespace + "/job-1-abcde"))
	})
})

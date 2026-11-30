// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"context"
	stderrors "errors"
	"strings"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/cqrs/base"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/bborbe/agent-task-executor/mocks"
	"github.com/bborbe/agent-task-executor/pkg"
)

// logTailFixture builds the publisher under test, its capturing producer, the
// fake reader and the pod fixture the log tail is read from. It lives here
// rather than in result_publisher_test.go because that file is at the revive
// file-length limit.
type logTailFixture struct {
	producer *capturingSyncProducer
	reader   *mocks.FakePodLogReader
	pub      pkg.ResultPublisher
	task     lib.Task
	pod      *corev1.Pod
}

func newLogTailFixture() *logTailFixture {
	currentDateTime := libtime.NewCurrentDateTime()
	currentDateTime.SetNow(libtimetest.ParseDateTime("2026-04-18T12:00:00Z"))

	f := &logTailFixture{
		producer: &capturingSyncProducer{},
		reader:   &mocks.FakePodLogReader{},
		task: lib.Task{
			TaskIdentifier: lib.TaskIdentifier("test-task-log-tail"),
			Frontmatter:    lib.TaskFrontmatter{"max_triggers": 3},
		},
		pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "agent", Name: "job-1-abcde"},
		},
	}
	f.pub = pkg.NewResultPublisher(
		f.producer,
		base.TopicPrefix("develop"),
		currentDateTime,
		nil,
		f.reader,
	)
	return f
}

var _ = Describe("PublishFailure redaction in the composed body", func() {
	var f *logTailFixture

	BeforeEach(func() {
		f = newLogTailFixture()
	})

	It("redacts every credential shape from the composed failure body", func() {
		f.reader.TailReturns(
			"2026-11-03T10:00:00Z INFO starting worker ref=abc123\n"+
				"pushed with ghp_0123456789abcdefghijABCDEFGHIJ012345\n"+
				"Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln\n"+
				"clone https://deploy:hunter2hunter2@git.example.com/repo.git\n"+
				"ANTHROPIC_AUTH_TOKEN=zz99887766554\n"+
				"-----BEGIN RSA PRIVATE KEY-----\n"+
				"MIIEowIBAAKCAQEA1a2b3c4d5e6f7g8h9i0j\n"+
				"-----END RSA PRIVATE KEY-----\n",
			nil,
		)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-1", "pod_crash_no_stdout", f.pod,
			),
		).To(Succeed())

		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		section := updateCmd.Body.Section
		for _, literal := range []string{
			"ghp_0123456789abcdefghijABCDEFGHIJ012345",
			"BEGIN RSA PRIVATE KEY",
			"MIIEowIBAAKCAQEA1a2b3c4d5e6f7g8h9i0j",
			"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln",
			"hunter2hunter2",
			"zz99887766554",
		} {
			Expect(section).NotTo(ContainSubstring(literal))
		}
		Expect(section).To(ContainSubstring("<redacted>"))
	})

	It("keeps a short lookup key readable in the composed body", func() {
		f.reader.TailReturns("2026-11-03T10:00:00Z INFO lookup ref=abc123\n", nil)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-1", "pod_crash_no_stdout", f.pod,
			),
		).To(Succeed())

		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(updateCmd.Body.Section).To(ContainSubstring("ref=abc123"))
	})

	It("composes the tail as one fenced block", func() {
		f.reader.TailReturns("line one\nline two\n", nil)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-1", "pod_crash_no_stdout", f.pod,
			),
		).To(Succeed())

		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(updateCmd.Body.Section).To(ContainSubstring(
			"- **Log tail:**\n\n```\nline one\nline two\n```\n",
		))
		Expect(strings.Count(updateCmd.Body.Section, "```")).To(Equal(2))
	})

	It("widens the fence when the log itself carries one", func() {
		f.reader.TailReturns("before\n```\nafter\n", nil)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-1", "pod_crash_no_stdout", f.pod,
			),
		).To(Succeed())

		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		section := updateCmd.Body.Section
		// A fixed three-backtick fence would close on the log's own ``` and let
		// the rest of the tail be read as markdown. Four backticks contain it.
		Expect(section).To(ContainSubstring("- **Log tail:**\n\n````\nbefore\n```\nafter\n````\n"))
	})
})

var _ = Describe("PublishFailure log tail read failures", func() {
	var f *logTailFixture

	BeforeEach(func() {
		f = newLogTailFixture()
	})

	It("log read fails: still publishes the failure without a log block", func() {
		f.reader.TailReturns("", stderrors.New(`pods "job-1-abcde" not found`))

		var err error
		out := captureGlogStderr(func() {
			err = f.pub.PublishFailure(
				context.Background(), f.task, "job-1", "pod_crash_no_stdout", f.pod,
			)
		})

		Expect(err).To(BeNil())
		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(updateCmd.Body.Section).To(ContainSubstring("## Failure"))
		Expect(updateCmd.Body.Section).NotTo(ContainSubstring("Log tail"))
		Expect(strings.Count(out, "event=log_tail_unavailable ")).To(Equal(1))
		Expect(out).To(ContainSubstring("job=job-1"))
	})

	It("reads no log on the success path", func() {
		Expect(
			f.pub.PublishClearCurrentJob(context.Background(), f.task, "job-success"),
		).To(Succeed())

		Expect(f.reader.TailCallCount()).To(Equal(0))
		Expect(f.producer.messages).To(HaveLen(1))
		_, cmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(cmd.Body).To(BeNil())
	})

	It("writes no log block when the failure carries no pod", func() {
		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-nopod", "deadline_exceeded", nil,
			),
		).To(Succeed())

		Expect(f.reader.TailCallCount()).To(Equal(0))
		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(updateCmd.Body.Section).NotTo(ContainSubstring("Log tail"))
	})
})

// The deadline class deletes the pod about a second BEFORE it stamps the Job's
// DeadlineExceeded condition, so a nil pod is the normal state at publish time
// for exactly the class whose tail matters most. Gating the capture on the pod
// made the whole mechanism inert there: measured on nuke dev 2026-11-30, the
// Job failed at its deadline with the capture started and released, a populated
// buffer, and no pod left to read.
var _ = Describe("PublishFailure log tail when the pod is already gone", func() {
	var f *logTailFixture
	var capture *mocks.FakeLogCapture

	BeforeEach(func() {
		f = newLogTailFixture()
		capture = &mocks.FakeLogCapture{}
		currentDateTime := libtime.NewCurrentDateTime()
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-04-18T12:00:00Z"))
		f.pub = pkg.NewResultPublisher(
			f.producer,
			base.TopicPrefix("develop"),
			currentDateTime,
			nil,
			f.reader,
			pkg.WithResultPublisherLogCapture(capture),
		)
	})

	It("writes the captured tail when the pod is already gone", func() {
		capture.TailReturns("curl: (28) Failed to connect: Timeout was reached", true)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-nopod", "deadline_exceeded", nil,
			),
		).To(Succeed())

		Expect(capture.TailCallCount()).To(Equal(1))
		Expect(capture.TailArgsForCall(0)).To(Equal("job-nopod"))
		// The API read needs a pod, so it must not run at all.
		Expect(f.reader.TailCallCount()).To(Equal(0))
		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(updateCmd.Body.Section).To(ContainSubstring("Log tail"))
		Expect(updateCmd.Body.Section).To(ContainSubstring("curl: (28) Failed to connect"))
	})

	// A deduped writer returns before the deferred release, so it must not drop the
	// buffer the claiming writer may still be composing from. Measured on nuke dev
	// 2026-11-30: the second writer for a failed Job released the capture the first
	// was still reading, which is how a tail-carrying body ended up replaced by a
	// note-only one.
	It("releases the capture once when a second publish for the same job is deduped", func() {
		capture.TailReturns("curl: (7) Failed to connect", true)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-nopod", "deadline_exceeded", nil,
			),
		).To(Succeed())
		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-nopod", "deadline_exceeded", nil,
			),
		).To(Succeed())

		Expect(capture.ReleaseCallCount()).To(Equal(1))
		Expect(capture.TailCallCount()).To(Equal(1), "the deduped writer reads nothing")
	})

	It("writes no log block when the capture holds no output and no pod is left", func() {
		capture.TailReturns("", true)

		Expect(
			f.pub.PublishFailure(
				context.Background(), f.task, "job-nopod", "deadline_exceeded", nil,
			),
		).To(Succeed())

		Expect(f.reader.TailCallCount()).To(Equal(0))
		_, updateCmd := decodeUpdateFrontmatterCommand(f.producer.messages[0])
		Expect(updateCmd.Body.Section).NotTo(ContainSubstring("Log tail"))
	})
})

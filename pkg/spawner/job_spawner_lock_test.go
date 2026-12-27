// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package spawner_test

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	libtimetest "github.com/bborbe/time/test"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/spawner"
)

var _ = Describe("JobSpawner Lock mode", func() {
	var (
		ctx             context.Context
		fakeClient      *fake.Clientset
		jobSpawner      spawner.JobSpawner
		currentDateTime libtime.CurrentDateTime
	)

	BeforeEach(func() {
		ctx = context.Background()
		fakeClient = fake.NewClientset()
		currentDateTime = libtime.NewCurrentDateTime()
		currentDateTime.SetNow(libtimetest.ParseDateTime("2026-04-03T17:35:00Z"))
		jobSpawner = spawner.NewJobSpawner(
			fakeClient,
			"test-ns",
			"kafka:9092",
			"develop",
			"test-prefix",
			currentDateTime,
			1800,
			"",
			"",
			0,
		)
	})

	It("Lock: creates the Job with the given lock name, deadline, env and annotations", func() {
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("abc12345-rest"),
			Frontmatter: lib.TaskFrontmatter{
				"assignee": "claude",
				"phase":    "execution",
			},
			Content: lib.TaskContent("do the work"),
		}
		config := pkg.AgentConfiguration{
			Assignee: "claude",
			Image:    "my-image:latest",
			Env:      map[string]string{"LOCK_CHECK_ENABLED": "true"},
		}
		validUntil := time.Date(2026, 4, 3, 18, 5, 0, 0, time.UTC)
		lockInfo := &spawner.LockInfo{
			JobName:         "claude-lockjob-1",
			ID:              "lock-id-123",
			ValidUntil:      validUntil,
			TakeStatus:      "in_progress",
			TakePhase:       "execution",
			CheckURL:        "http://vault-api/api/v1/tasks/abc12345-rest/lock",
			SecretName:      "vault-api-gateway",
			DeadlineSeconds: 777,
		}

		jobName, err := jobSpawner.SpawnJob(ctx, task, config, "session-id", lockInfo)
		Expect(err).To(BeNil())
		Expect(jobName).To(Equal("claude-lockjob-1"))

		jobs, err := fakeClient.BatchV1().Jobs("test-ns").List(ctx, metav1.ListOptions{})
		Expect(err).To(BeNil())
		Expect(jobs.Items).To(HaveLen(1))

		job := jobs.Items[0]
		Expect(job.Name).To(Equal("claude-lockjob-1"))
		Expect(job.Spec.ActiveDeadlineSeconds).NotTo(BeNil())
		Expect(*job.Spec.ActiveDeadlineSeconds).To(Equal(int64(777)))

		Expect(job.Annotations["agent.benjamin-borbe.de/lock-id"]).To(Equal("lock-id-123"))
		Expect(job.Annotations["agent.benjamin-borbe.de/lock-valid-until"]).
			To(Equal("2026-04-03T18:05:00Z"))
		Expect(job.Annotations["agent.benjamin-borbe.de/lock-take-status"]).
			To(Equal("in_progress"))
		Expect(job.Annotations["agent.benjamin-borbe.de/lock-take-phase"]).
			To(Equal("execution"))

		container := job.Spec.Template.Spec.Containers[0]
		envByName := map[string]corev1.EnvVar{}
		for _, env := range container.Env {
			envByName[env.Name] = env
		}
		Expect(envByName["LOCK_CHECK_URL"].Value).
			To(Equal("http://vault-api/api/v1/tasks/abc12345-rest/lock"))
		Expect(envByName["LOCK_ID"].Value).To(Equal("lock-id-123"))

		secretEnv, ok := envByName["LOCK_CHECK_SECRET"]
		Expect(ok).To(BeTrue())
		Expect(secretEnv.Value).To(BeEmpty(), "the secret must never be a literal value")
		Expect(secretEnv.ValueFrom).NotTo(BeNil())
		Expect(secretEnv.ValueFrom.SecretKeyRef).NotTo(BeNil())
		Expect(secretEnv.ValueFrom.SecretKeyRef.Name).To(Equal("vault-api-gateway"))
		Expect(secretEnv.ValueFrom.SecretKeyRef.Key).To(Equal("gateway-secret"))
		Expect(secretEnv.ValueFrom.SecretKeyRef.Optional).To(Equal(ptrBool(true)))
	})

	It("Lock: omits LOCK_CHECK_SECRET when the secret name is empty", func() {
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("abc12345-rest"),
			Frontmatter: lib.TaskFrontmatter{
				"assignee": "claude",
				"phase":    "execution",
			},
		}
		config := pkg.AgentConfiguration{
			Assignee: "claude",
			Image:    "my-image:latest",
			Env:      map[string]string{"LOCK_CHECK_ENABLED": "true"},
		}
		lockInfo := &spawner.LockInfo{
			JobName:         "claude-lockjob-2",
			ID:              "lock-id-456",
			ValidUntil:      time.Date(2026, 4, 3, 18, 5, 0, 0, time.UTC),
			TakeStatus:      "in_progress",
			TakePhase:       "execution",
			CheckURL:        "http://vault-api/api/v1/tasks/abc12345-rest/lock",
			DeadlineSeconds: 900,
		}
		_, err := jobSpawner.SpawnJob(ctx, task, config, "session-id", lockInfo)
		Expect(err).To(BeNil())

		jobs, err := fakeClient.BatchV1().Jobs("test-ns").List(ctx, metav1.ListOptions{})
		Expect(err).To(BeNil())
		Expect(jobs.Items).To(HaveLen(1))
		container := jobs.Items[0].Spec.Template.Spec.Containers[0]
		for _, env := range container.Env {
			Expect(env.Name).NotTo(Equal("LOCK_CHECK_SECRET"))
		}
	})

	It("Lock: omits all lock check env for an agent without LOCK_CHECK_ENABLED=true", func() {
		task := lib.Task{
			TaskIdentifier: lib.TaskIdentifier("abc12345-rest"),
			Frontmatter: lib.TaskFrontmatter{
				"assignee": "other-agent",
				"phase":    "execution",
			},
		}
		config := pkg.AgentConfiguration{Assignee: "other-agent", Image: "my-image:latest"}
		lockInfo := &spawner.LockInfo{
			JobName:         "other-agent-lockjob-1",
			ID:              "lock-id-789",
			ValidUntil:      time.Date(2026, 4, 3, 18, 5, 0, 0, time.UTC),
			TakeStatus:      "in_progress",
			TakePhase:       "execution",
			CheckURL:        "http://vault-api/api/v1/tasks/abc12345-rest/lock",
			SecretName:      "vault-api-gateway",
			DeadlineSeconds: 900,
		}
		_, err := jobSpawner.SpawnJob(ctx, task, config, "session-id", lockInfo)
		Expect(err).To(BeNil())

		jobs, err := fakeClient.BatchV1().Jobs("test-ns").List(ctx, metav1.ListOptions{})
		Expect(err).To(BeNil())
		Expect(jobs.Items).To(HaveLen(1))
		for _, env := range jobs.Items[0].Spec.Template.Spec.Containers[0].Env {
			Expect(env.Name).NotTo(BeElementOf(
				"LOCK_CHECK_URL", "LOCK_ID", "LOCK_CHECK_SECRET",
			))
		}
	})

	It(
		"Lock: nil lock keeps the claim-ref Job byte-for-byte with no lock env or annotations",
		func() {
			task := lib.Task{
				TaskIdentifier: lib.TaskIdentifier("abc12345-rest"),
				Frontmatter: lib.TaskFrontmatter{
					"assignee": "claude",
					"phase":    "execution",
				},
				Content: lib.TaskContent("do the work"),
			}
			config := pkg.AgentConfiguration{
				Assignee:                "claude",
				Image:                   "my-image:latest",
				ZombieJobTimeoutSeconds: ptrInt32(900),
			}
			jobName, err := jobSpawner.SpawnJob(ctx, task, config, "session-id", nil)
			Expect(err).To(BeNil())
			Expect(jobName).To(Equal("claude-abc12345-20260403173500"))

			jobs, err := fakeClient.BatchV1().Jobs("test-ns").List(ctx, metav1.ListOptions{})
			Expect(err).To(BeNil())
			Expect(jobs.Items).To(HaveLen(1))
			job := jobs.Items[0]
			Expect(job.Name).To(Equal("claude-abc12345-20260403173500"))
			Expect(job.Spec.ActiveDeadlineSeconds).NotTo(BeNil())
			Expect(*job.Spec.ActiveDeadlineSeconds).To(Equal(int64(900)))
			for _, key := range []string{
				"agent.benjamin-borbe.de/lock-id",
				"agent.benjamin-borbe.de/lock-valid-until",
				"agent.benjamin-borbe.de/lock-take-status",
				"agent.benjamin-borbe.de/lock-take-phase",
			} {
				Expect(job.Annotations).NotTo(HaveKey(key))
			}
			for _, env := range job.Spec.Template.Spec.Containers[0].Env {
				Expect(env.Name).NotTo(BeElementOf(
					"LOCK_CHECK_URL", "LOCK_ID", "LOCK_CHECK_SECRET",
				))
			}
			// The task phase annotation still applies on both paths.
			Expect(job.Annotations[pkg.TaskPhaseAnnotationKey]).To(Equal("execution"))
		},
	)
})

func ptrInt32(v int32) *int32 { return &v }

func ptrBool(v bool) *bool { return &v }

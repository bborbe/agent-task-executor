// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package spawner

import (
	"time"

	lib "github.com/bborbe/agent"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	pkg "github.com/bborbe/agent-task-executor/pkg"
)

func berlinClockAt(hour, minute int) time.Time {
	location, err := time.LoadLocation("Europe/Berlin")
	Expect(err).NotTo(HaveOccurred())
	return time.Date(2026, time.November, 17, hour, minute, 0, 0, location)
}

var _ = Describe("applyActiveDeadlineSeconds", func() {
	// A task admitted by its own always-open window is spawned with that window
	// in its config (see the handler's spawnClaimedJob). Such a window never
	// closes, so the run budget alone caps the Job — it is not cut at 06:00 or
	// anywhere else.
	It("uses the budget for an always-open task window", func() {
		job := &batchv1.Job{}
		zombie := int32(10800)
		config := pkg.AgentConfiguration{
			RunWindow: &agentv1.RunWindow{
				Timezone:      "Europe/Berlin",
				WeekdayStart:  "00:00",
				WeekdayEnd:    "00:00",
				WeekendAllDay: true,
			},
			RunBudgetSeconds:        7200,
			ZombieJobTimeoutSeconds: &zombie,
		}

		applyActiveDeadlineSeconds(
			config,
			"job",
			lib.TaskIdentifier("task"),
			job,
			berlinClockAt(15, 0),
		)

		Expect(job.Spec.ActiveDeadlineSeconds).NotTo(BeNil())
		Expect(*job.Spec.ActiveDeadlineSeconds).To(Equal(int64(7200)))
	})

	// A task window that closes before the budget still caps the Job at its close.
	It("caps at a task window close", func() {
		job := &batchv1.Job{}
		zombie := int32(10800)
		config := pkg.AgentConfiguration{
			RunWindow: &agentv1.RunWindow{
				Timezone:     "Europe/Berlin",
				WeekdayStart: "08:00",
				WeekdayEnd:   "18:00",
			},
			RunBudgetSeconds:        7200,
			ZombieJobTimeoutSeconds: &zombie,
		}

		applyActiveDeadlineSeconds(
			config,
			"job",
			lib.TaskIdentifier("task"),
			job,
			berlinClockAt(17, 0),
		)

		Expect(job.Spec.ActiveDeadlineSeconds).NotTo(BeNil())
		Expect(*job.Spec.ActiveDeadlineSeconds).To(Equal(int64(3600)))
	})
})

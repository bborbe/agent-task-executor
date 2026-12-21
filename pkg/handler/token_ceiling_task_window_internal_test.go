// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"time"

	lib "github.com/bborbe/agent"
	libtime "github.com/bborbe/time"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
)

var _ = Describe("deferIfOverTokenCeiling", func() {
	// The token ceiling sums from the agent window's previous close plus the
	// tail grace (pkg.TokenWindowStart): a run a task window admitted at 16:00
	// is charged to the window that opens that evening, while a night's tail
	// run completed at 06:10 stays with the night before.
	It("charges a gap run to the next window", func() {
		berlin, err := time.LoadLocation("Europe/Berlin")
		Expect(err).NotTo(HaveOccurred())
		ceiling := int64(1000)
		config := &pkg.AgentConfiguration{
			Assignee:     "claude",
			TokenCeiling: &ceiling,
			RunWindow: &agentv1.RunWindow{
				Timezone: "Europe/Berlin", WeekdayStart: "20:00", WeekdayEnd: "06:00", WeekendAllDay: true,
			},
		}
		readerWith := func(completedAt time.Time) tokenSpendStubReader {
			return tokenSpendStubReader{
				items: []claim.TaskIndexItem{{ID: "spent"}},
				docs: map[string]*claim.TaskDocumentItem{
					"spent": {ID: "spent", Frontmatter: map[string]any{
						"metrics_runs": []any{map[string]any{
							"completed_at": completedAt.UTC().Format(time.RFC3339),
							"input_tokens": int64(1000),
						}},
					}},
				},
			}
		}
		// Tuesday 2026-12-22 20:05 Europe/Berlin: the agent's window is open.
		now := libtime.NewCurrentDateTime()
		now.SetNow(libtime.DateTime(time.Date(2026, time.December, 22, 20, 5, 0, 0, berlin)))

		gap := &taskEventHandler{
			currentDateTime:  now,
			tokenSpendReader: readerWith(time.Date(2026, time.December, 22, 16, 0, 0, 0, berlin)),
			deferredRespawns: map[lib.TaskIdentifier]deferredEntry{},
		}
		over, err := gap.deferIfOverTokenCeiling(
			context.Background(),
			lib.Task{TaskIdentifier: "next"},
			config,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(over).To(BeTrue(), "gap run at 16:00: want deferred (charged to this window)")

		tail := &taskEventHandler{
			currentDateTime:  now,
			tokenSpendReader: readerWith(time.Date(2026, time.December, 22, 6, 10, 0, 0, berlin)),
			deferredRespawns: map[lib.TaskIdentifier]deferredEntry{},
		}
		over, err = tail.deferIfOverTokenCeiling(
			context.Background(),
			lib.Task{TaskIdentifier: "next"},
			config,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(over).To(BeFalse(), "tail run at 06:10: want admitted (belongs to last night)")
	})
})

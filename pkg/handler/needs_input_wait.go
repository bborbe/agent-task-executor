// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	lib "github.com/bborbe/agent"
)

// waitingForNeedsInput reports whether the task is waiting for a person: its
// latest saved result is needs_input and no operator re-delegation has changed
// it since.
//
// The deliverer clears the assignee on a needs_input result so the task
// surfaces in the operator inbox, and the spawn funnel's own park matrix
// assumes that clear is what stops the task ("the deliverer has already
// cleared the assignee, so the spawn funnel skips the task"). Two executor
// paths defeated that assumption:
//
//   - the reconcile floor's parked-assignee restore writes the routing value
//     back onto any empty-assignee task whose task_type resolves, and the
//     TaskUpdated that follows spawns it again after the 900 s grace
//     (measured 2026-12-30 on 18dc2cb8, 1d6550ad and ee1c7f07: 3 to 5 Jobs
//     each at ~15 minute gaps);
//   - an agent whose needs_input payload still carries the named assignee
//     leaves the controller's ownership guard keeping the on-disk name, and
//     the floor re-drives that named-assignee task after the grace.
//
// A person re-delegates by writing the assignee back (runbook: Agent - Re-Drive
// Parked Tasks). The controller's vault scanner reads that empty -> named
// assignee transition as an operator re-delegation and resets trigger_count to
// 0 (vault_scanner.go writeCounterReset), so trigger_count 0 is the marker that
// the task changed since the result was saved and the task may start again. A
// task whose assignee is still empty has not been re-delegated at all.
func waitingForNeedsInput(task lib.Task) bool {
	resultStatus, ok := task.Frontmatter.String("last_result_status")
	if !ok || resultStatus != string(lib.AgentStatusNeedsInput) {
		return false
	}
	if task.Frontmatter.Assignee() == "" {
		return true
	}
	return task.Frontmatter.TriggerCount() != 0
}

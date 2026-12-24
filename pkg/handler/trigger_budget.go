// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	"github.com/golang/glog"
)

// triggerScopeRefLen is how much of the ref is kept in a scope key. A short prefix
// is enough to distinguish commits while keeping the frontmatter value readable in
// the task file, where an operator has to be able to eyeball it.
const triggerScopeRefLen = 8

// triggerScope keys the spawn budget to the work being attempted rather than to the
// task's whole lifetime.
//
// A re-dispatch that represents real progress — a new lifecycle phase, or a new
// commit on the target repo — produces a different scope and earns a fresh budget.
// A deterministic failure retried against the same phase and the same ref keeps the
// same scope and burns the budget down. That difference is what lets the cap run by
// default instead of opt-in.
//
// Phase comes from the normalizing accessor, so a phase alias does not split a scope
// and silently hand out a second budget. ref is absent on human-authored tasks
// (it is written by the agents that clone a repo, alongside clone_url and base_ref);
// those tasks scope on phase alone, which is the correct degradation — there is no
// commit for them to make progress against.
func triggerScope(fm lib.TaskFrontmatter) string {
	var phase string
	if p := fm.Phase(); p != nil {
		phase = string(*p)
	}
	ref, _ := fm.String("ref")
	if len(ref) > triggerScopeRefLen {
		ref = ref[:triggerScopeRefLen]
	}
	return phase + ":" + ref
}

// recordTriggerSpawn publishes the counter write that charges one spawn against
// the task's scoped budget. Called only after SpawnJob succeeded.
//
// Exactly one publish per spawn in every branch. Splitting "write the scope"
// and "count the spawn" into two commands would emit two writes for one spawn
// and let them interleave with a concurrent write.
func (h *taskEventHandler) recordTriggerSpawn(ctx context.Context, task lib.Task) error {
	currentScope := triggerScope(task.Frontmatter)
	storedScope, hasScope := task.Frontmatter.String("trigger_scope")
	scopeChanged := hasScope && storedScope != currentScope

	count, useScopeWrite := triggerBudgetWrite(task.Frontmatter, scopeChanged, hasScope)
	if !useScopeWrite {
		if err := h.resultPublisher.PublishIncrementTriggerCount(ctx, task); err != nil {
			return errors.Wrapf(
				ctx, err, "publish increment trigger_count for task %s", task.TaskIdentifier,
			)
		}
		return nil
	}

	glog.V(2).Infof("task %s: trigger scope %q -> %q, trigger_count -> %d",
		task.TaskIdentifier, storedScope, currentScope, count,
	)
	if err := h.resultPublisher.PublishSetTriggerScope(ctx, task, currentScope, count); err != nil {
		return errors.Wrapf(
			ctx, err, "publish set trigger scope for task %s", task.TaskIdentifier,
		)
	}
	return nil
}

// triggerBudgetWrite decides which counter write a spawn needs. useScopeWrite
// reports whether the scope itself must be persisted alongside the count.
//
//   - scope changed: fresh budget at 1, counting the spawn about to happen.
//   - scope absent: adopt at count+1 — carry the existing attempts forward rather
//     than resetting, so the migration to this field grants nobody a free budget.
//   - scope unchanged: no scope write; the ordinary increment path applies.
func triggerBudgetWrite(
	fm lib.TaskFrontmatter,
	scopeChanged bool,
	hasScope bool,
) (int, bool) {
	switch {
	case scopeChanged:
		return 1, true
	case !hasScope:
		return fm.TriggerCount() + 1, true
	default:
		return 0, false
	}
}

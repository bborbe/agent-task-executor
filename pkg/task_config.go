// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"context"
	stderrors "errors"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	"github.com/golang/glog"
)

// ResolveConfigForTask returns the AgentConfiguration the spawn path resolves
// for a task: the Config matching the task's assignee when the assignee is set,
// otherwise the Config declaring the task's task_type, narrowed by
// previous_assignee when several declare it. The rule lives here once so the
// zombie sweeper resolves the same Config — and therefore the same jobNamespace
// — the spawn path used for the Job it is looking for.
//
// A non-empty assignee that matches no Config resolves to no Config, exactly as
// the reconcile spawn path skips it: only an empty assignee falls back to
// task_type. ok is false when no Config matches; err carries an ambiguous
// match or a resolver error.
func ResolveConfigForTask(
	ctx context.Context,
	resolver ConfigResolver,
	task lib.Task,
) (AgentConfiguration, bool, error) {
	if assignee := string(task.Frontmatter.Assignee()); assignee != "" {
		resolved, err := resolver.Resolve(ctx, assignee)
		if err == nil {
			return resolved, true, nil
		}
		if !stderrors.Is(err, ErrConfigNotFound) {
			return AgentConfiguration{}, false, errors.Wrapf(
				ctx,
				err,
				"resolve agent config for task %s",
				task.TaskIdentifier,
			)
		}
		return AgentConfiguration{}, false, nil
	}
	return ResolveConfigByTaskType(ctx, resolver, task)
}

// ResolveConfigByTaskType resolves the Config for a task by its declared
// task_type, with previous_assignee narrowing several Configs that declare the
// same type. It is the task_type half of ResolveConfigForTask, shared with the
// paths that fall back to task_type even for a non-empty unknown assignee.
//
// It returns ok=false when the task declares no task_type or no Config declares
// it; err carries an ambiguous match or a resolver error.
func ResolveConfigByTaskType(
	ctx context.Context,
	resolver ConfigResolver,
	task lib.Task,
) (AgentConfiguration, bool, error) {
	taskType := task.Frontmatter.TaskType()
	if taskType == "" {
		return AgentConfiguration{}, false, nil
	}
	rawPreviousAssignee, _ := task.Frontmatter.String("previous_assignee")
	previousAssignee, err := inTypePreviousAssignee(
		ctx,
		resolver,
		rawPreviousAssignee,
		string(taskType),
	)
	if err != nil {
		return AgentConfiguration{}, false, err
	}
	resolved, err := resolver.ResolveByTaskType(ctx, string(taskType), previousAssignee)
	if err != nil {
		if stderrors.Is(err, ErrConfigNotFound) {
			return AgentConfiguration{}, false, nil
		}
		return AgentConfiguration{}, false, err
	}
	return resolved, true, nil
}

// inTypePreviousAssignee returns previousAssignee only when the Config it names
// declares taskType.
//
// previous_assignee is a tie-break among Configs that already declare the
// record's type, so an agent declaring none of them is not a candidate for that
// role: handing the name to ResolveByTaskType can only produce
// ErrConfigAmbiguous, and it produces it on the non-empty arm rather than the
// empty one. That is not a cosmetic difference. The non-empty arm reads as
// "several Configs, and the tie-break named none of them", while the truth is
// "no tie-break was available at all" — and the resolver consults the
// designated default only once preferAssignee is empty, so passing a name that
// cannot win hides the very input that resolves the record.
//
// An assignee with no Config in this stage is dropped for the same reason: there
// is no type set to check against, so the name cannot break a tie here. A store
// error is returned rather than swallowed, so the caller reports it as a
// resolve_error skip instead of routing on a partial read.
func inTypePreviousAssignee(
	ctx context.Context,
	resolver ConfigResolver,
	previousAssignee string,
	taskType string,
) (string, error) {
	if previousAssignee == "" {
		return "", nil
	}
	config, err := resolver.Resolve(ctx, previousAssignee)
	if err != nil {
		if stderrors.Is(err, ErrConfigNotFound) {
			// V(4), not V(2): a retired assignee leaves this line firing on every
			// reconcile pass, and the drop is the ordinary case, not an incident —
			// the signal lives on the metrics, not this line. Mirrors the
			// unknown-assignee skip's demotion to V(4) in v0.64.2.
			glog.V(4).Infof(
				"ignore previous_assignee %s: no config in this stage",
				previousAssignee,
			)
			return "", nil
		}
		return "", errors.Wrapf(ctx, err, "resolve previous_assignee %q", previousAssignee)
	}
	effectiveTypes := EffectiveTaskTypes(config.TaskType, config.TaskTypes)
	if !TaskTypeInSet(taskType, effectiveTypes) {
		glog.V(2).Infof(
			"ignore previous_assignee %s: its config declares %v, not task_type %s",
			previousAssignee,
			effectiveTypes,
			taskType,
		)
		return "", nil
	}
	return previousAssignee, nil
}

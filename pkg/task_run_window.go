// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"time"

	lib "github.com/bborbe/agent"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
)

// TaskRunWindowKey is the task frontmatter key holding a task's own run
// window. Its value is a map with the same fields as the Config CRD's
// runWindow, in snake case: timezone, weekday_start, weekday_end,
// weekend_all_day.
const TaskRunWindowKey = "run_window"

// TaskRunWindowSetByKey records who set TaskRunWindowKey. Only
// TaskRunWindowSetByOperator makes the task's window count.
const TaskRunWindowSetByKey = "run_window_set_by"

// TaskRunWindowSetByOperator is the only provenance that lets a task's own
// window replace its agent's window. A task window can waive the agent's
// business-hours rule, so an agent-written window is ignored.
const TaskRunWindowSetByOperator = "operator"

// EffectiveRunWindow returns the run window that governs admission and the Job
// deadline for task: the task's own window when it carries one set by the
// operator, otherwise the agent's window from its Config.
//
// A task window that is present and operator-set but cannot be read admits
// nothing, so a typo fails closed exactly as a malformed Config window does —
// it never silently falls back to a wider window.
func EffectiveRunWindow(task lib.Task, agentWindow *agentv1.RunWindow) *agentv1.RunWindow {
	window, present := TaskRunWindow(task.Frontmatter)
	if !present {
		return agentWindow
	}
	return window
}

// TaskRunWindow reads the task's own run window. present is false when the
// task carries none, or carries one whose provenance is not the operator. A
// present but unreadable window is returned as a window that admits nothing.
func TaskRunWindow(frontmatter lib.TaskFrontmatter) (*agentv1.RunWindow, bool) {
	raw, ok := frontmatter[TaskRunWindowKey]
	if !ok {
		return nil, false
	}
	setBy, _ := frontmatter.String(TaskRunWindowSetByKey)
	if setBy != TaskRunWindowSetByOperator {
		return nil, false
	}
	// An operator-set but empty `run_window:` is malformed, not absent.
	if raw == nil {
		return closedRunWindow(), true
	}
	fields, ok := stringKeyedMap(raw)
	if !ok {
		return closedRunWindow(), true
	}
	window := &agentv1.RunWindow{}
	for key, value := range fields {
		switch key {
		case "timezone":
			s, ok := value.(string)
			if !ok {
				return closedRunWindow(), true
			}
			window.Timezone = s
		case "weekday_start":
			s, ok := value.(string)
			if !ok {
				return closedRunWindow(), true
			}
			window.WeekdayStart = s
		case "weekday_end":
			s, ok := value.(string)
			if !ok {
				return closedRunWindow(), true
			}
			window.WeekdayEnd = s
		case "weekend_all_day":
			b, ok := value.(bool)
			if !ok {
				return closedRunWindow(), true
			}
			window.WeekendAllDay = b
		default:
			// An unknown field is a typo of a known one; guessing what it meant
			// could widen the window.
			return closedRunWindow(), true
		}
	}
	if !runWindowParses(window) {
		return closedRunWindow(), true
	}
	return window, true
}

// runWindowParses reports whether a task window's times and zone are readable.
// The Config path tolerates an empty weekday pair (weekends only); a task
// window follows the same rule, but a set value must parse.
func runWindowParses(window *agentv1.RunWindow) bool {
	if window.Timezone != "" && !runWindowLocationValid(window.Timezone) {
		return false
	}
	if window.WeekdayStart == "" && window.WeekdayEnd == "" {
		return true
	}
	_, startOK := parseClock(window.WeekdayStart)
	_, endOK := parseClock(window.WeekdayEnd)
	return startOK && endOK
}

// closedRunWindow admits no minute: its weekday times do not parse and its
// weekend flag is off.
func closedRunWindow() *agentv1.RunWindow {
	return &agentv1.RunWindow{WeekdayStart: "invalid", WeekdayEnd: "invalid"}
}

// stringKeyedMap normalises the decoded shapes a nested frontmatter map
// arrives in: JSON and yaml.v3 decode to map[string]interface{}, yaml.v2 to
// map[interface{}]interface{}.
func stringKeyedMap(raw interface{}) (map[string]interface{}, bool) {
	switch m := raw.(type) {
	case map[string]interface{}:
		return m, true
	case lib.TaskFrontmatter:
		return m, true
	case map[interface{}]interface{}:
		out := make(map[string]interface{}, len(m))
		for k, v := range m {
			key, ok := k.(string)
			if !ok {
				return nil, false
			}
			out[key] = v
		}
		return out, true
	default:
		return nil, false
	}
}

// runWindowLocationValid reports whether name is a loadable IANA zone. The
// Config path falls back to UTC on an unknown zone; a task window fails closed
// instead, because UTC would shift its hours by one or two.
func runWindowLocationValid(name string) bool {
	_, err := time.LoadLocation(name)
	return err == nil
}

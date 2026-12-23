// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"strings"

	lib "github.com/bborbe/agent"
)

// completeGateRefuses reports whether vault-api's complete gate would refuse
// the park's `status: completed` write for this task body.
//
// The park is published asynchronously: the executor sends the command and
// returns, and vault-api's complete gate refuses the PATCH on the controller
// side, so the executor never sees the refusal. The refusal is a property of
// the body the gate reads, so the executor evaluates the same rule before it
// publishes and treats an open gate as a terminal refusal.
//
// It mirrors vault-api's completeGateOpen (bborbe/vault-api
// pkg/handler/patch_guards.go): an open box under # Success Criteria, or no
// # Results / # Pull Requests evidence section.
//
// An empty body is "unknown", not "open": the task view drops the body of a
// terminal or foreign-vault task, and a park never applies to those, so an
// empty content falls back to the existing publish-and-retry behaviour rather
// than refusing every park.
func completeGateRefuses(content lib.TaskContent) bool {
	body := string(content)
	if strings.TrimSpace(body) == "" {
		return false
	}
	section := markdownSection(body, "# Success Criteria")
	for _, line := range strings.Split(section, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "- [ ]") || strings.HasPrefix(trimmed, "- [/]") {
			return true
		}
	}
	return !strings.Contains(body, "# Results") && !strings.Contains(body, "# Pull Requests")
}

// markdownSection returns the text under the given heading up to the next H1.
// It mirrors vault-api's markdownSection so the executor and the gate read the
// same section boundaries.
func markdownSection(body, heading string) string {
	lines := strings.Split(body, "\n")
	var out strings.Builder
	inSection := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "# ") {
			if inSection {
				break
			}
			inSection = trimmed == heading
			continue
		}
		if inSection {
			out.WriteString(line)
			out.WriteString("\n")
		}
	}
	return out.String()
}

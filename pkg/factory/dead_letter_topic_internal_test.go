// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package factory

import (
	"testing"

	"github.com/bborbe/cqrs/base"
)

// TestDeadLetterTopic pins the topic name the dead-letter publisher writes to and
// the provisioner creates. The prod name matters most: the missing
// master-agent-task-v1-dead-letter topic is what armed the NUKE-PROD-DC crash loop.
func TestDeadLetterTopic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix base.TopicPrefix
		want   string
	}{
		{
			name:   "develop",
			prefix: base.TopicPrefix("develop"),
			want:   "develop-agent-task-v1-dead-letter",
		},
		{
			name:   "master",
			prefix: base.TopicPrefix("master"),
			want:   "master-agent-task-v1-dead-letter",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := DeadLetterTopic(tc.prefix).String(); got != tc.want {
				t.Fatalf("DeadLetterTopic(%q) = %q, want %q", tc.prefix, got, tc.want)
			}
		})
	}
}

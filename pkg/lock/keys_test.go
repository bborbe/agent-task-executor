// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bborbe/agent-task-executor/pkg/lock"
)

var _ = Describe("State.ValidUntil", func() {
	It("parses an RFC3339 timestamp in UTC", func() {
		state := lock.State{LockValidUntil: "2026-12-24T10:00:00+02:00"}
		parsed, ok := state.ValidUntil()
		Expect(ok).To(BeTrue())
		Expect(parsed).To(Equal(time.Date(2026, 12, 24, 8, 0, 0, 0, time.UTC)))
	})

	It("reports false for an empty or unparseable value", func() {
		_, ok := lock.State{}.ValidUntil()
		Expect(ok).To(BeFalse())
		_, ok = lock.State{LockValidUntil: "not-a-time"}.ValidUntil()
		Expect(ok).To(BeFalse())
	})
})

var _ = Describe("DeriveKeys", func() {
	DescribeTable(
		"maps a task to its lock keys",
		func(
			taskType, taskID, owner, repo, body string,
			wantKeys []string,
			wantFallback bool,
			wantErr bool,
		) {
			keys, fallback, err := lock.DeriveKeys(
				context.Background(), taskType, taskID, owner, repo, body,
			)
			if wantErr {
				Expect(err).To(HaveOccurred())
				Expect(keys).To(BeNil())
				Expect(fallback).To(BeFalse())
				return
			}
			Expect(err).NotTo(HaveOccurred())
			Expect(keys).To(Equal(wantKeys))
			Expect(fallback).To(Equal(wantFallback))
		},
		Entry(
			"task-only type",
			"claude", "abc123", "bborbe", "agent", "",
			[]string{"task/abc123"}, false, false,
		),
		Entry(
			"task-only type ignores owner and repo",
			"backtest", "ABC-1.2_3", "", "", "",
			[]string{"task/ABC-1.2_3"}, false, false,
		),
		Entry(
			"pr-review with a pull-request URL",
			"pr-review", "abc123", "bborbe", "nuke",
			"https://github.com/bborbe/nuke/pull/658",
			[]string{"task/abc123", "pr/bborbe/nuke/658"}, false, false,
		),
		Entry(
			"pr-review lower-cases owner and repo",
			"pr-review", "abc123", "BBorbe", "Nuke",
			"title\nhttps://github.com/BBorbe/Nuke/pull/658\n",
			[]string{"task/abc123", "pr/bborbe/nuke/658"}, false, false,
		),
		Entry(
			"pr-review without a URL falls back",
			"pr-review", "abc123", "bborbe", "nuke", "no url here",
			[]string{"task/abc123"}, true, false,
		),
		Entry(
			"pr-review with another repository's URL falls back",
			"pr-review", "abc123", "bborbe", "nuke",
			"https://github.com/other/repo/pull/1",
			[]string{"task/abc123"}, true, false,
		),
		Entry(
			"update-go adds the repo key",
			"update-go", "abc123", "BBorbe", "Agent", "",
			[]string{"task/abc123", "repo/bborbe/agent"}, false, false,
		),
		Entry(
			"release adds the repo key",
			"release", "abc123", "bborbe", "agent", "",
			[]string{"task/abc123", "repo/bborbe/agent"}, false, false,
		),
		Entry(
			"build-fix adds the repo key",
			"build-fix", "abc123", "bborbe", "agent", "",
			[]string{"task/abc123", "repo/bborbe/agent"}, false, false,
		),
		Entry(
			"empty task id",
			"claude", "", "", "", "", nil, false, true,
		),
		Entry(
			"task id with slash",
			"claude", "a/b", "", "", "", nil, false, true,
		),
		Entry(
			"task id with dotdot",
			"claude", "a..b", "", "", "", nil, false, true,
		),
		Entry(
			"task id leading dot",
			"claude", ".abc", "", "", "", nil, false, true,
		),
		Entry(
			"task id trailing lock",
			"claude", "abc.lock", "", "", "", nil, false, true,
		),
		Entry(
			"task id invalid character",
			"claude", "abc def", "", "", "", nil, false, true,
		),
		Entry(
			"repo keyed type with empty owner",
			"update-go", "abc123", "", "agent", "", nil, false, true,
		),
		Entry(
			"repo keyed type with empty repo",
			"release", "abc123", "bborbe", "", "", nil, false, true,
		),
		Entry(
			"repo keyed type with slash in owner",
			"build-fix", "abc123", "bb/orbe", "agent", "", nil, false, true,
		),
		Entry(
			"repo keyed type with dotdot in repo",
			"update-go", "abc123", "bborbe", "ag..ent", "", nil, false, true,
		),
		Entry(
			"pr-review URL with invalid owner",
			"pr-review", "abc123", "bb orbe", "nuke",
			"https://github.com/bb orbe/nuke/pull/1",
			nil, false, true,
		),
		Entry(
			"pr-review URL with trailing .lock repo",
			"pr-review", "abc123", "bborbe", "nuke.lock",
			"https://github.com/bborbe/nuke.lock/pull/1",
			nil, false, true,
		),
	)
})

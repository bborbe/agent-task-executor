// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"strings"

	"github.com/golang/glog"
)

// withReconcilePassCaches returns ctx carrying every per-pass cache a reconcile
// pass shares across its candidates. Each cache is scoped to the pass context,
// never to the handler, so the Kafka consumer and the deferred-respawn loop keep
// reading live state.
//
// The caches, in the order they are applied:
//   - withJobCache — one `list jobs` per assignee for the whole pass.
//   - withRedriveStreakCache — one `list refs` of the streak prefix for the pass
//     (see redrive_streak_cache.go for the measurement).
//   - withSuccessCache — one `list refs` of the success prefix (success_cache.go).
//   - withVaultIndexCache — one vault-api index read per pass (vault_index_cache.go).
//   - withTokenSpendCache — one token-spend scan per (assignee, window) per pass
//     (token_spend_cache.go).
func withReconcilePassCaches(ctx context.Context) context.Context {
	ctx = withJobCache(ctx)
	ctx = withRedriveStreakCache(ctx)
	ctx = withSuccessCache(ctx)
	ctx = withVaultIndexCache(ctx)
	return withTokenSpendCache(ctx)
}

// logReconcileWaiting records the candidate set the pass is about to drive.
// The prod 15-minute check reads the task ids from this line and confirms each
// has an event=reconcile_drive within the window.
func (h *taskEventHandler) logReconcileWaiting(candidates []reconcileCandidate) {
	if len(candidates) == 0 {
		return
	}
	ids := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		ids = append(ids, string(candidate.task.TaskIdentifier))
	}
	glog.Infof(
		"event=reconcile_waiting count=%d tasks=%s",
		len(candidates), strings.Join(ids, ","),
	)
}

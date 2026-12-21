// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	"sync"
	"time"
)

// tokenSpendCacheKey is the context key carrying a pass's token-spend cache.
type tokenSpendCacheKey struct{}

// tokenSpendKey identifies one window-token sum: the assignee whose tasks are
// summed and the instant the run window opened.
type tokenSpendKey struct {
	assignee  string
	sinceUnix int64
}

// newTokenSpendKey builds the cache key for one lookup.
func newTokenSpendKey(assignee string, since time.Time) tokenSpendKey {
	return tokenSpendKey{assignee: assignee, sinceUnix: since.UTC().Unix()}
}

// passTokenSpendCache answers every candidate's token-ceiling lookup from ONE
// scan of the assignee's task documents for the whole pass.
//
// The ceiling is per assignee and per run window, not per task: every candidate
// of a pass shares the same assignee and the same window start, so without this
// cache a pass with N candidates re-reads the assignee's M documents N times.
// Measured on nuke dev 2026-12-20: 21 candidates of a reconcile pass and 16
// deferred-respawn entries per 30 s tick each called ReadForAssignee + 112 ×
// ReadDocument — ~5,800 document reads a minute, each decoding the whole
// frontmatter map — on a 256Mi pod whose live heap was already ~170MB, which
// is what pushed it over the limit and OOM-killed it every ~17 minutes.
//
// The cache is per pass, never shared across passes: a run that completes
// mid-pass must be counted by the next pass, and the window start rolls over
// when the window reopens.
type passTokenSpendCache struct {
	mu      sync.Mutex
	entries map[tokenSpendKey]int64
}

// withTokenSpendCache returns a context carrying an empty per-pass token-spend
// cache. The cache travels on the pass's context, never on the handler, so the
// Kafka consumer and the deferred-respawn loop keep reading live spend.
func withTokenSpendCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, tokenSpendCacheKey{}, &passTokenSpendCache{
		entries: map[tokenSpendKey]int64{},
	})
}

// tokenSpendCacheFrom returns the pass cache carried by ctx, or nil outside a pass.
func tokenSpendCacheFrom(ctx context.Context) *passTokenSpendCache {
	cache, _ := ctx.Value(tokenSpendCacheKey{}).(*passTokenSpendCache)
	return cache
}

// lookup returns the cached sum for key, or false when the pass has not read it yet.
func (c *passTokenSpendCache) lookup(key tokenSpendKey) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	total, ok := c.entries[key]
	return total, ok
}

// store records the sum for key so every later candidate of the pass reuses it.
func (c *passTokenSpendCache) store(key tokenSpendKey, total int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = total
}

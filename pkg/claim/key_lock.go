// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"sort"
	"sync"
)

// keyLocks serialises operations on one claim key without serialising operations
// on unrelated keys.
//
// It replaces the single manager-wide mutex that used to be held across every
// claim HTTP call: one slow claim-ref push (a git-rest push retry measured at
// 21.4 s, vault-api answering 500 at its 10 s cap) held that mutex and queued
// every unrelated ClaimPair, MarkSpawned and the 10 s Tick behind it.
//
// Each key maps to its own mutex with a reference count, so the map holds an
// entry only while some goroutine is waiting on or holding it. A multi-key
// operation (a claim pair) acquires every key in sorted order, which keeps two
// opposite-order pair operations from deadlocking.
type keyLocks struct {
	mu    sync.Mutex
	locks map[string]*keyLock
}

// keyLock is one key's mutex plus the number of goroutines holding or waiting
// for it. refs is guarded by keyLocks.mu.
type keyLock struct {
	mu   sync.Mutex
	refs int
}

func newKeyLocks() *keyLocks {
	return &keyLocks{locks: map[string]*keyLock{}}
}

// entry returns the lock entry for key with its reference count incremented.
// The caller must release it with release.
func (k *keyLocks) entry(key string) *keyLock {
	k.mu.Lock()
	defer k.mu.Unlock()
	lock, ok := k.locks[key]
	if !ok {
		lock = &keyLock{}
		k.locks[key] = lock
	}
	lock.refs++
	return lock
}

// release decrements key's reference count and drops the map entry when no
// goroutine holds or waits for it any more.
func (k *keyLocks) release(key string, lock *keyLock) {
	k.mu.Lock()
	defer k.mu.Unlock()
	lock.refs--
	if lock.refs == 0 {
		delete(k.locks, key)
	}
}

// lock acquires every non-empty key's lock in sorted order and returns the
// unlock function. Duplicate keys are collapsed.
func (k *keyLocks) lock(keys ...string) func() {
	unique := uniqueSortedKeys(keys)
	entries := make([]*keyLock, 0, len(unique))
	for _, key := range unique {
		entry := k.entry(key)
		entry.mu.Lock()
		entries = append(entries, entry)
	}
	return func() {
		for i := len(entries) - 1; i >= 0; i-- {
			entries[i].mu.Unlock()
			k.release(unique[i], entries[i])
		}
	}
}

// tryLock acquires key's lock only when it is currently free. It reports false
// without blocking when another goroutine holds the key.
func (k *keyLocks) tryLock(key string) (func(), bool) {
	entry := k.entry(key)
	if !entry.mu.TryLock() {
		k.release(key, entry)
		return nil, false
	}
	return func() {
		entry.mu.Unlock()
		k.release(key, entry)
	}, true
}

// uniqueSortedKeys returns the distinct non-empty keys sorted ascending.
func uniqueSortedKeys(keys []string) []string {
	seen := make(map[string]struct{}, len(keys))
	unique := make([]string, 0, len(keys))
	for _, key := range keys {
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, key)
	}
	sort.Strings(unique)
	return unique
}

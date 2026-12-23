// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

// Plain Go tests, not Ginkgo: specs declared in an internal test package of
// this repository are not discovered by the package-external suite.

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// lockEntryCount returns how many key entries the lock set still holds.
func lockEntryCount(k *keyLocks) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.locks)
}

// TestKeyLocksNoLeakOverManyKeys pins that every entry is dropped once its last
// holder unlocks, so a long-running executor claiming thousands of keys does
// not accumulate a keyLock per key.
func TestKeyLocksNoLeakOverManyKeys(t *testing.T) {
	k := newKeyLocks()
	for i := 0; i < 2000; i++ {
		key := fmt.Sprintf("claims/task/t-%d", i)
		unlock := k.lock(key)
		unlock()
		tryUnlock, ok := k.tryLock(key)
		if !ok {
			t.Fatalf("tryLock(%q) failed on a free key", key)
		}
		tryUnlock()
	}
	unlock := k.lock("claims/task/a", "claims/task/b", "", "claims/task/a")
	unlock()
	if n := lockEntryCount(k); n != 0 {
		t.Fatalf("key lock entries left after unlock: %d; want 0", n)
	}
}

// TestKeyLocksConcurrentNoLeak pins that concurrent lockers on distinct keys
// leave no entry behind once they all unlock.
func TestKeyLocksConcurrentNoLeak(t *testing.T) {
	k := newKeyLocks()
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("claims/task/g%d-i%d", g, i)
				unlock := k.lock(key)
				unlock()
				if tryUnlock, ok := k.tryLock(key); ok {
					tryUnlock()
				}
			}
		}(g)
	}
	wg.Wait()
	if n := lockEntryCount(k); n != 0 {
		t.Fatalf("key lock entries left after concurrent unlock: %d; want 0", n)
	}
}

// TestKeyLocksTryLockFailsWhileHeld pins that tryLock reports false without
// blocking while the key is held, and succeeds once it is released.
func TestKeyLocksTryLockFailsWhileHeld(t *testing.T) {
	k := newKeyLocks()
	unlock := k.lock("claims/task/held")
	if tryUnlock, ok := k.tryLock("claims/task/held"); ok {
		tryUnlock()
		t.Fatal("tryLock succeeded on a held key")
	}
	unlock()
	tryUnlock, ok := k.tryLock("claims/task/held")
	if !ok {
		t.Fatal("tryLock failed on a free key")
	}
	tryUnlock()
	if n := lockEntryCount(k); n != 0 {
		t.Fatalf("key lock entries left: %d; want 0", n)
	}
}

// TestKeyLocksPairLockOrderDoesNotDeadlock pins that two pair operations over
// the same two keys in opposite argument order serialise without deadlocking:
// the lock set acquires keys in sorted order.
func TestKeyLocksPairLockOrderDoesNotDeadlock(t *testing.T) {
	k := newKeyLocks()
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := 0; i < 200; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				k.lock("claims/task/one", "claims/task/two")()
			}()
			go func() {
				defer wg.Done()
				k.lock("claims/task/two", "claims/task/one")()
			}()
		}
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pair lock operations deadlocked")
	}
	if n := lockEntryCount(k); n != 0 {
		t.Fatalf("key lock entries left: %d; want 0", n)
	}
}

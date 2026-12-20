// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package factory

import (
	"testing"

	libkafka "github.com/bborbe/kafka"
)

// TestTaskConsumerOptions pins that the task event consumer opts into the
// library's out-of-range self-heal: a stored offset below the broker's retained
// oldest offset resets to the fallback offset and resumes instead of failing
// the consumer run.
func TestTaskConsumerOptions(t *testing.T) {
	options := libkafka.ConsumerOptions{}
	for _, option := range taskConsumerOptions() {
		option(&options)
	}
	if !options.AutoResetOffsetOutOfRange {
		t.Fatal("taskConsumerOptions did not enable AutoResetOffsetOutOfRange")
	}
}

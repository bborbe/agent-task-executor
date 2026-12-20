// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package factory

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	libkafka "github.com/bborbe/kafka"
	"github.com/bborbe/log"
	"github.com/bborbe/run"
)

// fakeSaramaClient satisfies the parts of sarama.Client the highwater consumer
// touches before it starts reading messages. The embedded nil sarama.Client
// makes any method the test did not override panic, so a test fails loudly if
// the consumer starts calling more of the client.
type fakeSaramaClient struct {
	sarama.Client
	highwater int64
}

func (f *fakeSaramaClient) Config() *sarama.Config { return sarama.NewConfig() }

func (f *fakeSaramaClient) Closed() bool { return false }

func (f *fakeSaramaClient) Close() error { return nil }

func (f *fakeSaramaClient) Partitions(string) ([]int32, error) {
	return []int32{0}, nil
}

func (f *fakeSaramaClient) GetOffset(string, int32, int64) (int64, error) {
	return f.highwater, nil
}

func (f *fakeSaramaClient) LeaderAndEpoch(string, int32) (*sarama.Broker, int32, error) {
	return nil, 0, stderrors.New("no leader in fake")
}

type fakeOffsetManager struct {
	stored libkafka.Offset
}

func (f *fakeOffsetManager) InitialOffset() libkafka.Offset { return libkafka.OffsetOldest }

func (f *fakeOffsetManager) FallbackOffset() libkafka.Offset { return libkafka.OffsetOldest }

func (f *fakeOffsetManager) NextOffset(
	context.Context,
	libkafka.Topic,
	libkafka.Partition,
) (libkafka.Offset, error) {
	return f.stored, nil
}

func (f *fakeOffsetManager) MarkOffset(
	context.Context,
	libkafka.Topic,
	libkafka.Partition,
	libkafka.Offset,
) error {
	return nil
}

func (f *fakeOffsetManager) ResetOffset(
	context.Context,
	libkafka.Topic,
	libkafka.Partition,
	libkafka.Offset,
) error {
	return nil
}

func (f *fakeOffsetManager) Close() error { return nil }

type noopMessageHandler struct{}

func (noopMessageHandler) ConsumeMessage(context.Context, *sarama.ConsumerMessage) error {
	return nil
}

// assertTriggerFires runs the highwater consumer with the given stored offset
// against a fake broker whose highwater mark is 5 and asserts the trigger
// fires without any message being delivered. The consumer returns an error
// because the fake client has no partition leader; only the trigger timing is
// under test.
func assertTriggerFires(t *testing.T, stored libkafka.Offset) {
	t.Helper()
	trigger := run.NewTrigger()
	done := trigger.Done()
	consumer := libkafka.NewOffsetConsumerHighwaterMarks(
		&fakeSaramaClient{highwater: 5},
		libkafka.Topic("test-topic"),
		&fakeOffsetManager{stored: stored},
		noopMessageHandler{},
		trigger,
		log.DefaultSamplerFactory,
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumeErr := make(chan error, 1)
	go func() { consumeErr <- consumer.Consume(ctx) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("trigger did not fire for stored offset %d with highwater 5", stored)
	}
	cancel()
	select {
	case <-consumeErr:
	case <-time.After(2 * time.Second):
		t.Fatalf("consumer did not return for stored offset %d", stored)
	}
}

// TestHighwaterConsumerTriggerFiresWhenStoredOffsetAtOrBeyondHighwater pins
// the kafka v1.30.8 fix: a stored offset at or beyond the highwater mark is
// caught up, so the trigger fires at startup instead of waiting for a message
// that never arrives. On v1.30.0 the stored offset 7 case waits forever.
func TestHighwaterConsumerTriggerFiresWhenStoredOffsetAtOrBeyondHighwater(t *testing.T) {
	assertTriggerFires(t, 5)
	assertTriggerFires(t, 7)
}

// TestHighwaterConsumerTriggerWaitsWhenStoredOffsetBelowHighwater pins that
// the fix only skips caught-up partitions: a stored offset behind the highwater
// mark still arms the trigger and waits for a message.
func TestHighwaterConsumerTriggerWaitsWhenStoredOffsetBelowHighwater(t *testing.T) {
	trigger := run.NewTrigger()
	done := trigger.Done()
	consumer := libkafka.NewOffsetConsumerHighwaterMarks(
		&fakeSaramaClient{highwater: 5},
		libkafka.Topic("test-topic"),
		&fakeOffsetManager{stored: 3},
		noopMessageHandler{},
		trigger,
		log.DefaultSamplerFactory,
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumeErr := make(chan error, 1)
	go func() { consumeErr <- consumer.Consume(ctx) }()
	select {
	case <-consumeErr:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not return after the fake leader lookup failed")
	}
	select {
	case <-done:
		t.Fatal("trigger fired although the stored offset is below the highwater mark")
	case <-time.After(100 * time.Millisecond):
	}
}

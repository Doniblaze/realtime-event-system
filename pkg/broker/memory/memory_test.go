package memory

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/doniblaze/realtime-event-system/pkg/broker"
	"github.com/doniblaze/realtime-event-system/pkg/event"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

func TestCreateAndDeleteTopic(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	if err := b.CreateTopic("test", 4); err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}

	topics := b.Topics()
	if len(topics) != 1 || topics[0] != "test" {
		t.Errorf("expected [test], got %v", topics)
	}

	if err := b.CreateTopic("test", 4); err == nil {
		t.Error("expected error for duplicate topic")
	}

	if err := b.DeleteTopic("test"); err != nil {
		t.Fatalf("DeleteTopic failed: %v", err)
	}

	if len(b.Topics()) != 0 {
		t.Error("expected 0 topics after delete")
	}
}

func TestPublishAndSubscribe(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("events", 4)

	sub := &broker.Subscriber{
		ID:      "sub-1",
		Channel: make(chan *event.Event, 10),
		Topics:  make(map[string]bool),
	}

	if err := b.Subscribe(context.Background(), sub, "events"); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	e, _ := event.New("events", "test.event", map[string]string{"key": "value"})
	if err := b.Publish(context.Background(), e); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	select {
	case received := <-sub.Channel:
		if received.ID != e.ID {
			t.Errorf("expected event %s, got %s", e.ID, received.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event")
	}
}

func TestFanOut(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("broadcast", 1)

	const numSubs = 5
	subs := make([]*broker.Subscriber, numSubs)
	for i := 0; i < numSubs; i++ {
		subs[i] = &broker.Subscriber{
			ID:      fmt.Sprintf("sub-%d", i),
			Channel: make(chan *event.Event, 10),
			Topics:  make(map[string]bool),
		}
		b.Subscribe(context.Background(), subs[i], "broadcast")
	}

	e, _ := event.New("broadcast", "test.fanout", "hello")
	b.Publish(context.Background(), e)

	for i, sub := range subs {
		select {
		case received := <-sub.Channel:
			if received.ID != e.ID {
				t.Errorf("sub %d: expected event %s, got %s", i, e.ID, received.ID)
			}
		case <-time.After(time.Second):
			t.Errorf("sub %d: timed out", i)
		}
	}
}

func TestPartitionConsistency(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("orders", 8)

	// Events with the same partition key should always go to the same partition
	for i := 0; i < 50; i++ {
		e, _ := event.New("orders", "order.created", map[string]int{"i": i})
		e.WithPartitionKey("user-123")
		b.Publish(context.Background(), e)
	}

	stats, _ := b.Stats("orders")

	// All 50 events should be in exactly one partition
	nonEmpty := 0
	for _, ps := range stats.PartitionStats {
		if ps.EventCount > 0 {
			nonEmpty++
			if ps.EventCount != 50 {
				t.Errorf("expected 50 events in partition, got %d", ps.EventCount)
			}
		}
	}

	if nonEmpty != 1 {
		t.Errorf("expected events in exactly 1 partition, found %d non-empty", nonEmpty)
	}
}

func TestPartitionDistribution(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("analytics", 4)

	// Publish events with different partition keys — should distribute across partitions
	keys := []string{"user-1", "user-2", "user-3", "user-4", "user-5", "user-6", "user-7", "user-8"}
	for _, key := range keys {
		for i := 0; i < 10; i++ {
			e, _ := event.New("analytics", "pageview", nil)
			e.WithPartitionKey(key)
			b.Publish(context.Background(), e)
		}
	}

	stats, _ := b.Stats("analytics")
	if stats.TotalEvents != 80 {
		t.Errorf("expected 80 total events, got %d", stats.TotalEvents)
	}

	// With 8 keys and 4 partitions, FNV hashing should use at least 2 partitions
	usedPartitions := 0
	for _, ps := range stats.PartitionStats {
		if ps.EventCount > 0 {
			usedPartitions++
		}
	}
	if usedPartitions < 2 {
		t.Errorf("expected at least 2 partitions used, got %d", usedPartitions)
	}
}

func TestConcurrentPublish(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("concurrent", 4)

	sub := &broker.Subscriber{
		ID:      "sub-1",
		Channel: make(chan *event.Event, 1000),
		Topics:  make(map[string]bool),
	}
	b.Subscribe(context.Background(), sub, "concurrent")

	var wg sync.WaitGroup
	var published atomic.Int64

	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func(goroutine int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				e, _ := event.New("concurrent", "test", map[string]int{"g": goroutine, "i": i})
				if err := b.Publish(context.Background(), e); err != nil {
					t.Errorf("publish failed: %v", err)
				}
				published.Add(1)
			}
		}(g)
	}

	wg.Wait()

	if published.Load() != 1000 {
		t.Errorf("expected 1000 published, got %d", published.Load())
	}

	stats, _ := b.Stats("concurrent")
	if stats.TotalEvents != 1000 {
		t.Errorf("expected 1000 total events, got %d", stats.TotalEvents)
	}
}

func TestUnsubscribe(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("temp", 1)

	sub := &broker.Subscriber{
		ID:      "sub-1",
		Channel: make(chan *event.Event, 10),
		Topics:  make(map[string]bool),
	}

	b.Subscribe(context.Background(), sub, "temp")

	// Unsubscribe
	b.Unsubscribe(context.Background(), sub)

	// Publish after unsubscribe — should not receive
	e, _ := event.New("temp", "test", nil)
	b.Publish(context.Background(), e)

	select {
	case <-sub.Channel:
		t.Error("received event after unsubscribe")
	case <-time.After(100 * time.Millisecond):
		// Expected — no event received
	}
}

func TestSlowSubscriberDoesNotBlock(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("fast", 1)

	// Subscriber with tiny buffer that won't be drained
	slowSub := &broker.Subscriber{
		ID:      "slow",
		Channel: make(chan *event.Event, 1),
		Topics:  make(map[string]bool),
	}
	b.Subscribe(context.Background(), slowSub, "fast")

	// Should not block even though subscriber is full
	done := make(chan bool)
	go func() {
		for i := 0; i < 100; i++ {
			e, _ := event.New("fast", "test", nil)
			b.Publish(context.Background(), e)
		}
		done <- true
	}()

	select {
	case <-done:
		// Publisher was not blocked
	case <-time.After(2 * time.Second):
		t.Fatal("publisher blocked by slow subscriber")
	}
}

func TestStats(t *testing.T) {
	b := New(testLogger())
	defer b.Close()

	b.CreateTopic("metrics", 4)

	for i := 0; i < 20; i++ {
		e, _ := event.New("metrics", "test", nil)
		b.Publish(context.Background(), e)
	}

	stats, err := b.Stats("metrics")
	if err != nil {
		t.Fatalf("Stats failed: %v", err)
	}

	if stats.Name != "metrics" {
		t.Errorf("expected name 'metrics', got '%s'", stats.Name)
	}
	if stats.Partitions != 4 {
		t.Errorf("expected 4 partitions, got %d", stats.Partitions)
	}
	if stats.TotalEvents != 20 {
		t.Errorf("expected 20 total events, got %d", stats.TotalEvents)
	}
}

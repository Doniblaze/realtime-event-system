package memory

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/doniblaze/realtime-event-system/pkg/broker"
	"github.com/doniblaze/realtime-event-system/pkg/event"
)

type partition struct {
	id     int
	events []*event.Event
	offset int64
	mu     sync.RWMutex
}

func (p *partition) append(e *event.Event) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, e)
	p.offset++
	return p.offset
}

type topic struct {
	name        string
	partitions  []*partition
	subscribers map[string]*broker.Subscriber
	totalEvents atomic.Int64
	mu          sync.RWMutex
}

type MemoryBroker struct {
	topics map[string]*topic
	mu     sync.RWMutex
	logger *slog.Logger
}

func New(logger *slog.Logger) *MemoryBroker {
	return &MemoryBroker{
		topics: make(map[string]*topic),
		logger: logger,
	}
}

func (b *MemoryBroker) CreateTopic(name string, numPartitions int) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.topics[name]; exists {
		return fmt.Errorf("topic %q already exists", name)
	}

	if numPartitions < 1 {
		numPartitions = 1
	}

	parts := make([]*partition, numPartitions)
	for i := 0; i < numPartitions; i++ {
		parts[i] = &partition{id: i}
	}

	b.topics[name] = &topic{
		name:        name,
		partitions:  parts,
		subscribers: make(map[string]*broker.Subscriber),
	}

	b.logger.Info("topic created",
		slog.String("topic", name),
		slog.Int("partitions", numPartitions),
	)
	return nil
}

func (b *MemoryBroker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	t, exists := b.topics[name]
	if !exists {
		return fmt.Errorf("topic %q not found", name)
	}

	t.mu.Lock()
	for _, sub := range t.subscribers {
		close(sub.Channel)
	}
	t.mu.Unlock()

	delete(b.topics, name)
	b.logger.Info("topic deleted", slog.String("topic", name))
	return nil
}

// Publish routes the event to the correct partition using consistent hashing
// on the partition key, then fans out to all subscribers. If no partition key
// is set, events round-robin across partitions.
func (b *MemoryBroker) Publish(ctx context.Context, e *event.Event) error {
	b.mu.RLock()
	t, exists := b.topics[e.Topic]
	b.mu.RUnlock()

	if !exists {
		// Auto-create topic with default 4 partitions
		if err := b.CreateTopic(e.Topic, 4); err != nil {
			return err
		}
		b.mu.RLock()
		t = b.topics[e.Topic]
		b.mu.RUnlock()
	}

	p := b.resolvePartition(t, e.PartitionKey)
	p.append(e)
	t.totalEvents.Add(1)

	// Fan-out to all subscribers on this topic
	t.mu.RLock()
	subscribers := make([]*broker.Subscriber, 0, len(t.subscribers))
	for _, sub := range t.subscribers {
		subscribers = append(subscribers, sub)
	}
	t.mu.RUnlock()

	for _, sub := range subscribers {
		select {
		case sub.Channel <- e:
		default:
			// Subscriber is slow — drop the event to avoid backpressure
			b.logger.Warn("dropping event for slow subscriber",
				slog.String("subscriber", sub.ID),
				slog.String("topic", e.Topic),
				slog.String("event_id", e.ID),
			)
		}
	}

	return nil
}

// resolvePartition uses FNV-1a hashing on the partition key for consistent
// routing. Same key always lands on the same partition — preserving ordering
// per entity (like Kafka's key-based partitioning).
func (b *MemoryBroker) resolvePartition(t *topic, key string) *partition {
	if key == "" {
		// No partition key — round-robin based on total event count
		idx := int(t.totalEvents.Load()) % len(t.partitions)
		return t.partitions[idx]
	}

	h := fnv.New32a()
	h.Write([]byte(key))
	idx := int(h.Sum32()) % len(t.partitions)
	return t.partitions[idx]
}

func (b *MemoryBroker) Subscribe(_ context.Context, sub *broker.Subscriber, topics ...string) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, topicName := range topics {
		t, exists := b.topics[topicName]
		if !exists {
			return fmt.Errorf("topic %q not found", topicName)
		}

		t.mu.Lock()
		t.subscribers[sub.ID] = sub
		if sub.Topics == nil {
			sub.Topics = make(map[string]bool)
		}
		sub.Topics[topicName] = true
		t.mu.Unlock()

		b.logger.Debug("subscriber added",
			slog.String("subscriber", sub.ID),
			slog.String("topic", topicName),
		)
	}

	return nil
}

func (b *MemoryBroker) Unsubscribe(_ context.Context, sub *broker.Subscriber) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for topicName := range sub.Topics {
		t, exists := b.topics[topicName]
		if !exists {
			continue
		}

		t.mu.Lock()
		delete(t.subscribers, sub.ID)
		t.mu.Unlock()
	}

	b.logger.Debug("subscriber removed", slog.String("subscriber", sub.ID))
	return nil
}

func (b *MemoryBroker) Topics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()

	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	return names
}

func (b *MemoryBroker) Stats(topicName string) (*broker.TopicStats, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	t, exists := b.topics[topicName]
	if !exists {
		return nil, fmt.Errorf("topic %q not found", topicName)
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	partStats := make([]broker.PartitionStats, len(t.partitions))
	for i, p := range t.partitions {
		p.mu.RLock()
		partStats[i] = broker.PartitionStats{
			ID:         p.id,
			Offset:     p.offset,
			EventCount: int64(len(p.events)),
		}
		p.mu.RUnlock()
	}

	return &broker.TopicStats{
		Name:           t.name,
		Partitions:     len(t.partitions),
		TotalEvents:    t.totalEvents.Load(),
		Subscribers:    len(t.subscribers),
		PartitionStats: partStats,
	}, nil
}

func (b *MemoryBroker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, t := range b.topics {
		t.mu.Lock()
		for _, sub := range t.subscribers {
			close(sub.Channel)
		}
		t.mu.Unlock()
	}

	b.topics = make(map[string]*topic)
	return nil
}

var _ broker.Broker = (*MemoryBroker)(nil)

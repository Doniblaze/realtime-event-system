package broker

import (
	"context"

	"github.com/doniblaze/realtime-event-system/pkg/event"
)

type Subscriber struct {
	ID       string
	Channel  chan *event.Event
	Topics   map[string]bool
	ClientID string
}

type TopicStats struct {
	Name           string           `json:"name"`
	Partitions     int              `json:"partitions"`
	TotalEvents    int64            `json:"total_events"`
	Subscribers    int              `json:"subscribers"`
	PartitionStats []PartitionStats `json:"partition_stats"`
}

type PartitionStats struct {
	ID         int   `json:"id"`
	Offset     int64 `json:"offset"`
	EventCount int64 `json:"event_count"`
}

type Broker interface {
	Publish(ctx context.Context, e *event.Event) error
	Subscribe(ctx context.Context, sub *Subscriber, topics ...string) error
	Unsubscribe(ctx context.Context, sub *Subscriber) error
	CreateTopic(name string, partitions int) error
	DeleteTopic(name string) error
	Topics() []string
	Stats(topic string) (*TopicStats, error)
	Close() error
}

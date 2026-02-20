package event

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type Event struct {
	ID           string          `json:"id"`
	Topic        string          `json:"topic"`
	PartitionKey string          `json:"partition_key,omitempty"`
	Type         string          `json:"type"`
	Payload      json.RawMessage `json:"payload"`
	Metadata     Metadata        `json:"metadata"`
	CreatedAt    time.Time       `json:"created_at"`
}

type Metadata struct {
	Source  string            `json:"source,omitempty"`
	TraceID string            `json:"trace_id,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

func New(topic, eventType string, payload interface{}) (*Event, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	return &Event{
		ID:        uuid.New().String(),
		Topic:     topic,
		Type:      eventType,
		Payload:   data,
		CreatedAt: time.Now().UTC(),
		Metadata: Metadata{
			TraceID: uuid.New().String()[:8],
		},
	}, nil
}

func (e *Event) WithPartitionKey(key string) *Event {
	e.PartitionKey = key
	return e
}

func (e *Event) WithSource(source string) *Event {
	e.Metadata.Source = source
	return e
}

func (e *Event) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

func Unmarshal(data []byte) (*Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, err
	}
	return &e, nil
}

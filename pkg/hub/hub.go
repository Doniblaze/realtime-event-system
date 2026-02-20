package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/doniblaze/realtime-event-system/pkg/broker"
	"github.com/doniblaze/realtime-event-system/pkg/event"
	"github.com/doniblaze/realtime-event-system/pkg/ratelimit"
	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingInterval   = (pongWait * 9) / 10
	maxMessageSize = 4096
)

type Client struct {
	ID         string
	conn       *websocket.Conn
	hub        *Hub
	send       chan []byte
	subscriber *broker.Subscriber
	done       chan struct{}
	closeOnce  sync.Once
}

func newClient(id string, conn *websocket.Conn, h *Hub) *Client {
	return &Client{
		ID:   id,
		conn: conn,
		hub:  h,
		send: make(chan []byte, 256),
		subscriber: &broker.Subscriber{
			ID:       id,
			Channel:  make(chan *event.Event, 256),
			Topics:   make(map[string]bool),
			ClientID: id,
		},
		done: make(chan struct{}),
	}
}

func (c *Client) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.conn.Close()
		c.hub.unregister <- c
	})
}

// ClientMessage is the protocol for messages sent from clients over WebSocket.
type ClientMessage struct {
	Action string          `json:"action"`
	Topic  string          `json:"topic,omitempty"`
	Data   json.RawMessage `json:"data,omitempty"`
}

// ServerMessage wraps events and control messages sent to clients.
type ServerMessage struct {
	Type  string          `json:"type"`
	Topic string          `json:"topic,omitempty"`
	Event *event.Event    `json:"event,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
	Error string          `json:"error,omitempty"`
}

type HubConfig struct {
	RateLimit float64 // events per second per client
	RateBurst int
	Logger    *slog.Logger
}

func DefaultHubConfig() HubConfig {
	return HubConfig{
		RateLimit: 50,
		RateBurst: 100,
		Logger:    slog.Default(),
	}
}

type Hub struct {
	broker     broker.Broker
	clients    map[string]*Client
	register   chan *Client
	unregister chan *Client
	limiter    *ratelimit.TokenBucket
	config     HubConfig
	mu         sync.RWMutex
}

func NewHub(b broker.Broker, config HubConfig) *Hub {
	return &Hub{
		broker:     b,
		clients:    make(map[string]*Client),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		limiter:    ratelimit.NewTokenBucket(config.RateLimit, config.RateBurst),
		config:     config,
	}
}

func (h *Hub) Run(ctx context.Context) {
	h.config.Logger.Info("hub started")

	for {
		select {
		case <-ctx.Done():
			h.mu.Lock()
			for _, client := range h.clients {
				client.close()
			}
			h.mu.Unlock()
			h.config.Logger.Info("hub stopped")
			return

		case client := <-h.register:
			h.mu.Lock()
			h.clients[client.ID] = client
			h.mu.Unlock()

			h.config.Logger.Info("client connected",
				slog.String("client_id", client.ID),
				slog.Int("total_clients", h.ClientCount()),
			)

			h.sendToClient(client, ServerMessage{
				Type: "connected",
				Data: mustMarshal(map[string]interface{}{
					"client_id": client.ID,
					"topics":    h.broker.Topics(),
				}),
			})

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client.ID]; ok {
				delete(h.clients, client.ID)
				close(client.send)
				h.broker.Unsubscribe(context.Background(), client.subscriber)
			}
			h.mu.Unlock()

			h.config.Logger.Info("client disconnected",
				slog.String("client_id", client.ID),
				slog.Int("total_clients", h.ClientCount()),
			)
		}
	}
}

func (h *Hub) HandleConnection(conn *websocket.Conn, clientID string) {
	client := newClient(clientID, conn, h)
	h.register <- client

	go client.writePump()
	go client.eventPump()
	client.readPump()
}

func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// readPump reads messages from the WebSocket and routes them to handlers.
func (c *Client) readPump() {
	defer c.close()

	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				c.hub.config.Logger.Error("read error",
					slog.String("client_id", c.ID),
					slog.String("error", err.Error()),
				)
			}
			return
		}

		if !c.hub.limiter.Allow(c.ID) {
			c.hub.sendToClient(c, ServerMessage{
				Type:  "error",
				Error: "rate limit exceeded",
			})
			continue
		}

		c.handleMessage(message)
	}
}

func (c *Client) handleMessage(message []byte) {
	var msg ClientMessage
	if err := json.Unmarshal(message, &msg); err != nil {
		c.hub.sendToClient(c, ServerMessage{
			Type:  "error",
			Error: "invalid message format",
		})
		return
	}

	switch msg.Action {
	case "subscribe":
		c.handleSubscribe(msg)
	case "unsubscribe":
		c.handleUnsubscribe(msg)
	case "publish":
		c.handlePublish(msg)
	case "list_topics":
		c.handleListTopics()
	default:
		c.hub.sendToClient(c, ServerMessage{
			Type:  "error",
			Error: fmt.Sprintf("unknown action: %s", msg.Action),
		})
	}
}

func (c *Client) handleSubscribe(msg ClientMessage) {
	if msg.Topic == "" {
		c.hub.sendToClient(c, ServerMessage{Type: "error", Error: "topic is required"})
		return
	}

	// Auto-create topic if it doesn't exist
	topics := c.hub.broker.Topics()
	found := false
	for _, t := range topics {
		if t == msg.Topic {
			found = true
			break
		}
	}
	if !found {
		c.hub.broker.CreateTopic(msg.Topic, 4)
	}

	if err := c.hub.broker.Subscribe(context.Background(), c.subscriber, msg.Topic); err != nil {
		c.hub.sendToClient(c, ServerMessage{
			Type:  "error",
			Error: fmt.Sprintf("subscribe failed: %s", err.Error()),
		})
		return
	}

	c.hub.config.Logger.Debug("client subscribed",
		slog.String("client_id", c.ID),
		slog.String("topic", msg.Topic),
	)

	c.hub.sendToClient(c, ServerMessage{
		Type:  "subscribed",
		Topic: msg.Topic,
	})
}

func (c *Client) handleUnsubscribe(msg ClientMessage) {
	delete(c.subscriber.Topics, msg.Topic)

	c.hub.sendToClient(c, ServerMessage{
		Type:  "unsubscribed",
		Topic: msg.Topic,
	})
}

func (c *Client) handlePublish(msg ClientMessage) {
	if msg.Topic == "" {
		c.hub.sendToClient(c, ServerMessage{Type: "error", Error: "topic is required"})
		return
	}

	e, err := event.New(msg.Topic, "client.publish", msg.Data)
	if err != nil {
		c.hub.sendToClient(c, ServerMessage{Type: "error", Error: err.Error()})
		return
	}
	e.WithSource(c.ID)

	if err := c.hub.broker.Publish(context.Background(), e); err != nil {
		c.hub.sendToClient(c, ServerMessage{Type: "error", Error: err.Error()})
		return
	}

	c.hub.sendToClient(c, ServerMessage{
		Type:  "published",
		Topic: msg.Topic,
		Data:  mustMarshal(map[string]string{"event_id": e.ID}),
	})
}

func (c *Client) handleListTopics() {
	c.hub.sendToClient(c, ServerMessage{
		Type: "topics",
		Data: mustMarshal(map[string]interface{}{
			"topics": c.hub.broker.Topics(),
		}),
	})
}

// writePump sends messages from the send channel to the WebSocket connection.
// Uses ping/pong for keepalive detection.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingInterval)
	defer func() {
		ticker.Stop()
		c.close()
	}()

	for {
		select {
		case <-c.done:
			return

		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := c.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			w.Write(message)

			// Drain queued messages into the same write for efficiency
			n := len(c.send)
			for i := 0; i < n; i++ {
				w.Write([]byte("\n"))
				w.Write(<-c.send)
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// eventPump forwards events from the broker subscriber channel to the WebSocket.
func (c *Client) eventPump() {
	for {
		select {
		case <-c.done:
			return
		case evt, ok := <-c.subscriber.Channel:
			if !ok {
				return
			}
			data, err := json.Marshal(ServerMessage{
				Type:  "event",
				Topic: evt.Topic,
				Event: evt,
			})
			if err != nil {
				continue
			}

			select {
			case c.send <- data:
			default:
				// Client's send buffer is full — they're too slow
				c.hub.config.Logger.Warn("client send buffer full, disconnecting",
					slog.String("client_id", c.ID),
				)
				c.close()
				return
			}
		}
	}
}

func (h *Hub) sendToClient(c *Client, msg ServerMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	select {
	case c.send <- data:
	default:
	}
}

func mustMarshal(v interface{}) json.RawMessage {
	data, _ := json.Marshal(v)
	return data
}

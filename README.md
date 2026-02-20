# Real-Time Event System (WebSockets + Go)

A real-time event streaming system inspired by **Apache Kafka**, built in Go. Supports WebSocket clients, Kafka-style partitioning, fan-out to multiple subscribers, and per-client rate limiting.

![Go](https://img.shields.io/badge/Go-1.23+-00ADD8?style=flat-square&logo=go)
![WebSocket](https://img.shields.io/badge/WebSocket-RFC%206455-blue?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

---

## Architecture

```
  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
  │  HTTP Client │     │ WS Client A  │     │ WS Client B  │
  │  (Producer)  │     │ (Consumer)   │     │ (Consumer)   │
  └──────┬───────┘     └──────┬───────┘     └──────┬───────┘
         │                    │                     │
         │ POST /events       │ ws://               │ ws://
         ▼                    ▼                     ▼
  ┌──────────────────────────────────────────────────────────┐
  │                    API SERVER (:8080)                     │
  │                                                          │
  │  ┌─────────────────┐     ┌───────────────────────────┐  │
  │  │  Rate Limiter    │     │    WebSocket Hub           │  │
  │  │                  │     │                           │  │
  │  │  Token Bucket    │     │  register ──► client map  │  │
  │  │  (per-client)    │     │  unregister               │  │
  │  │                  │     │                           │  │
  │  │  Sliding Window  │     │  readPump  ◄── client     │  │
  │  │  (per-IP, HTTP)  │     │  writePump ──► client     │  │
  │  │                  │     │  eventPump ──► client     │  │
  │  └─────────────────┘     └───────────┬───────────────┘  │
  │                                       │                  │
  └───────────────────────────────────────┼──────────────────┘
                                          │
                                          ▼
  ┌──────────────────────────────────────────────────────────┐
  │                  MESSAGE BROKER                          │
  │                                                          │
  │  ┌─────────────────────────────────────────────────┐    │
  │  │  Topic: "notifications"                          │    │
  │  │  ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐           │    │
  │  │  │ P-0  │ │ P-1  │ │ P-2  │ │ P-3  │           │    │
  │  │  │      │ │      │ │      │ │      │           │    │
  │  │  │ e,e  │ │ e,e  │ │ e    │ │ e,e  │           │    │
  │  │  └──────┘ └──────┘ └──────┘ └──────┘           │    │
  │  │                                                  │    │
  │  │  Partition routing: FNV-1a(partition_key) % N    │    │
  │  │  Same key → same partition → ordered per entity  │    │
  │  └─────────────────────────────────────────────────┘    │
  │                                                          │
  │  ┌─────────────────────────────────────────────────┐    │
  │  │  Topic: "events"    (8 partitions)               │    │
  │  └─────────────────────────────────────────────────┘    │
  │                                                          │
  │  ┌─────────────────────────────────────────────────┐    │
  │  │  Topic: "chat"      (4 partitions)               │    │
  │  └─────────────────────────────────────────────────┘    │
  │                                                          │
  │  Fan-out: event → all subscribers on that topic          │
  │  Backpressure: non-blocking send, drop for slow clients  │
  └──────────────────────────────────────────────────────────┘
```

### Data Flow

```
  Producer publishes event with partition_key="user-123"
         │
         ▼
  ┌─────────────────────────┐
  │  Partition Resolution   │
  │                         │
  │  FNV-1a("user-123")    │
  │    = 0x3A7F2B1C         │
  │    % 4 partitions       │
  │    = partition 0        │  ← same key always hits same partition
  └────────────┬────────────┘
               │
               ▼
  ┌─────────────────────────┐
  │  Append to partition 0  │
  │  offset: 47 → 48       │
  └────────────┬────────────┘
               │
               ▼
  ┌─────────────────────────┐
  │  Fan-out to subscribers │
  │                         │
  │  sub-1: ✓ delivered     │
  │  sub-2: ✓ delivered     │
  │  sub-3: ✗ dropped       │  ← buffer full, slow consumer
  └─────────────────────────┘
```

---

## Features

| Feature | Implementation |
|---------|---------------|
| **WebSocket Server** | Full duplex with ping/pong keepalive, write coalescing |
| **Message Broker** | Pluggable interface, in-memory implementation with partitions |
| **Kafka-style Partitioning** | FNV-1a consistent hashing on partition key |
| **Fan-out** | All subscribers on a topic receive every event |
| **Rate Limiting** | Token bucket (per-client WebSocket) + sliding window (HTTP API) |
| **Backpressure** | Non-blocking sends drop events for slow consumers |
| **Topic Management** | Create/delete topics via API, auto-create on publish |
| **Partition Stats** | Per-topic and per-partition offset tracking |
| **Graceful Shutdown** | Clean WebSocket close, drain in-flight messages |
| **Protocol** | JSON-based subscribe/unsubscribe/publish over WebSocket |

---

## Project Structure

```
realtime-event-system/
├── cmd/
│   ├── server/              # Main server binary
│   └── producer/            # Demo event producer
├── pkg/
│   ├── event/               # Core event model
│   ├── broker/              # Broker interface
│   │   └── memory/          # In-memory broker with partitioning
│   ├── hub/                 # WebSocket connection hub
│   ├── ratelimit/           # Token bucket + sliding window
│   └── api/                 # HTTP + WebSocket API server
├── Dockerfile
├── docker-compose.yml
├── Makefile
└── README.md
```

---

## Quick Start

```bash
# Run the server
go run ./cmd/server

# In another terminal, connect via WebSocket (using websocat or similar)
websocat ws://localhost:8080/ws

# Or run the demo producer
go run ./cmd/producer
```

### Docker

```bash
docker compose up -d server
docker compose run --rm producer
```

---

## WebSocket Protocol

Connect to `ws://localhost:8080/ws?client_id=my-client`.

### Subscribe to a Topic

```json
{"action": "subscribe", "topic": "notifications"}
```

Response:
```json
{"type": "subscribed", "topic": "notifications"}
```

### Publish an Event

```json
{
  "action": "publish",
  "topic": "notifications",
  "data": {"user_id": "alice", "message": "Hello world"}
}
```

### Receive Events

```json
{
  "type": "event",
  "topic": "notifications",
  "event": {
    "id": "a1b2c3d4-...",
    "topic": "notifications",
    "type": "client.publish",
    "payload": {"user_id": "alice", "message": "Hello world"},
    "created_at": "2025-01-20T12:00:00Z"
  }
}
```

### List Topics

```json
{"action": "list_topics"}
```

### Unsubscribe

```json
{"action": "unsubscribe", "topic": "notifications"}
```

---

## HTTP API

### Publish Event

```bash
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "notifications",
    "type": "user.signup",
    "partition_key": "user-123",
    "payload": {"user_id": "user-123", "email": "user@example.com"}
  }'
```

### Create Topic

```bash
curl -X POST http://localhost:8080/api/v1/topics \
  -d '{"name": "orders", "partitions": 8}'
```

### Topic Stats

```bash
curl http://localhost:8080/api/v1/topics/notifications/stats
```

```json
{
  "name": "notifications",
  "partitions": 4,
  "total_events": 1234,
  "subscribers": 3,
  "partition_stats": [
    {"id": 0, "offset": 312, "event_count": 312},
    {"id": 1, "offset": 308, "event_count": 308},
    {"id": 2, "offset": 310, "event_count": 310},
    {"id": 3, "offset": 304, "event_count": 304}
  ]
}
```

### Global Stats

```bash
curl http://localhost:8080/api/v1/stats
```

---

## System Design

### Why Kafka-style Partitioning?

The fundamental problem with naive pub/sub is ordering. If user-123 creates an order and then cancels it, those two events must be processed **in order**. With random distribution across consumers, you get race conditions.

Kafka solves this with **partition-key routing**: all events for the same entity (user, order, session) go to the same partition. Within a partition, ordering is guaranteed. Across partitions, events are processed independently.

This implementation uses **FNV-1a hashing** for partition assignment:

```
partition = FNV-1a(key) % num_partitions
```

**Why FNV-1a over SHA-256 or CRC32?**
- FNV-1a: fast, good distribution, 32-bit output — ideal for hash-to-partition
- SHA-256: cryptographic overhead we don't need
- CRC32: similar speed but worse distribution for short keys
- Consistent hashing (ring): overkill when partition count is fixed

### Fan-out vs. Consumer Groups

This system uses **fan-out** (every subscriber gets every event), which maps to these use cases:

| Pattern | Use Case | This System |
|---------|----------|-------------|
| **Fan-out** | Notifications, live dashboards, chat | ✓ Implemented |
| **Consumer groups** | Load-balanced workers (Kafka-style) | Future work |
| **Exclusive consumer** | Single processor per queue | Not applicable |

For a full consumer-group model, you'd add:
1. Partition ownership tracking (which consumer owns which partition)
2. Rebalancing protocol (when consumers join/leave)
3. Offset commits (consumer checkpointing)

### Rate Limiting: Two Layers

| Layer | Algorithm | Scope | Why |
|-------|-----------|-------|-----|
| **WebSocket** | Token bucket | Per-client | Smooth rate control, allows bursts |
| **HTTP API** | Sliding window | Per-IP | Strict "N events per minute" enforcement |

**Token bucket** was chosen for WebSocket because real-time clients are bursty — a chat user types 5 messages quickly then pauses. The bucket absorbs bursts and refills smoothly.

**Sliding window** was chosen for HTTP because API rate limits are typically expressed as "100 requests per minute" — a sliding window matches that mental model exactly.

### Connection Lifecycle & Failure Handling

```
  Client connects
       │
       ▼
  ┌── Upgrade to WebSocket ──┐
  │                           │  failure → HTTP 400
  ▼                           │
  Register in hub             │
       │                      │
       ▼                      │
  ┌── readPump ◄─── client    │   Goroutine: reads messages, routes to handlers
  │   writePump ──► client    │   Goroutine: sends messages, handles ping/pong
  │   eventPump ──► client    │   Goroutine: forwards broker events to writePump
  │                           │
  │   On read error:          │
  │     close connection      │
  │     unregister from hub   │
  │     unsubscribe from      │
  │       all topics          │
  └───────────────────────────┘
```

**Failure cases:**

| Failure | Behavior |
|---------|----------|
| Client disconnects | `readPump` reads EOF → `close()` → unsubscribe + cleanup |
| Client stops reading | `send` channel fills → events dropped (backpressure) |
| Client send buffer full | Hub logs warning, further events dropped |
| Ping timeout (60s) | `pong` not received → connection considered dead |
| Server shutdown | All clients receive close frame, connections drained |

### Scaling Considerations

| Dimension | Current Limit | Scaling Path |
|-----------|--------------|--------------|
| Connections | ~10K per instance (goroutine-per-conn) | Horizontal: load balance WebSocket connections |
| Events/sec | ~100K in-memory | Swap broker to Redis Pub/Sub or NATS |
| Topics | Unbounded (in-memory) | Partition across broker instances |
| Partitions | Per-topic, configurable | Match to consumer parallelism |
| State | In-memory (lost on restart) | Add persistence layer (WAL, snapshots) |

**Horizontal scaling architecture:**

```
  ┌─────────┐  ┌─────────┐  ┌─────────┐
  │ Server 1│  │ Server 2│  │ Server 3│
  │ (hub)   │  │ (hub)   │  │ (hub)   │
  └────┬────┘  └────┬────┘  └────┬────┘
       │            │            │
       └────────────┼────────────┘
                    │
              ┌─────┴─────┐
              │ Redis/NATS │  ← Shared broker for cross-instance fan-out
              └───────────┘
```

Each server instance runs its own hub for local WebSocket clients. A shared broker (Redis Pub/Sub or NATS) provides cross-instance event delivery.

---

## Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `-addr` | `:8080` | HTTP/WebSocket listen address |
| `-rate-limit` | `50` | Max events/sec per WebSocket client |
| `-rate-burst` | `100` | Token bucket burst size |

---

## Testing

```bash
# All tests with race detection
go test -v -race ./...
```

Tests cover:
- ✅ Topic creation and deletion
- ✅ Publish and subscribe
- ✅ Fan-out to multiple subscribers
- ✅ Partition consistency (same key → same partition)
- ✅ Partition distribution across keys
- ✅ Concurrent publishing (10 goroutines × 100 events)
- ✅ Unsubscribe stops delivery
- ✅ Slow subscriber doesn't block publisher
- ✅ Token bucket rate limiting
- ✅ Sliding window rate limiting

---

## License

MIT

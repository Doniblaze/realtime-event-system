package api

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/doniblaze/realtime-event-system/pkg/broker"
	"github.com/doniblaze/realtime-event-system/pkg/event"
	"github.com/doniblaze/realtime-event-system/pkg/hub"
	"github.com/doniblaze/realtime-event-system/pkg/ratelimit"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type Server struct {
	hub     *hub.Hub
	broker  broker.Broker
	logger  *slog.Logger
	limiter *ratelimit.SlidingWindow
	mux     *http.ServeMux
}

func NewServer(h *hub.Hub, b broker.Broker, logger *slog.Logger) *Server {
	s := &Server{
		hub:     h,
		broker:  b,
		logger:  logger,
		limiter: ratelimit.NewSlidingWindow(100, 60_000_000_000), // 100 req/min
		mux:     http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /ws", s.handleWebSocket)
	s.mux.HandleFunc("POST /api/v1/events", s.handlePublish)
	s.mux.HandleFunc("POST /api/v1/topics", s.handleCreateTopic)
	s.mux.HandleFunc("DELETE /api/v1/topics/{name}", s.handleDeleteTopic)
	s.mux.HandleFunc("GET /api/v1/topics", s.handleListTopics)
	s.mux.HandleFunc("GET /api/v1/topics/{name}/stats", s.handleTopicStats)
	s.mux.HandleFunc("GET /api/v1/stats", s.handleGlobalStats)
	s.mux.HandleFunc("GET /api/v1/health", s.handleHealth)
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.logger.Error("websocket upgrade failed", slog.String("error", err.Error()))
		return
	}

	clientID := r.URL.Query().Get("client_id")
	if clientID == "" {
		clientID = uuid.New().String()[:8]
	}

	s.hub.HandleConnection(conn, clientID)
}

type publishRequest struct {
	Topic        string          `json:"topic"`
	Type         string          `json:"type"`
	PartitionKey string          `json:"partition_key,omitempty"`
	Payload      json.RawMessage `json:"payload"`
}

func (s *Server) handlePublish(w http.ResponseWriter, r *http.Request) {
	clientIP := r.RemoteAddr
	if !s.limiter.Allow(clientIP) {
		s.writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
		return
	}

	var req publishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.Topic == "" || req.Type == "" {
		s.writeError(w, http.StatusBadRequest, "topic and type are required")
		return
	}

	e, err := event.New(req.Topic, req.Type, req.Payload)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to create event")
		return
	}

	if req.PartitionKey != "" {
		e.WithPartitionKey(req.PartitionKey)
	}
	e.WithSource("http-api")

	if err := s.broker.Publish(r.Context(), e); err != nil {
		s.writeError(w, http.StatusInternalServerError, "publish failed")
		return
	}

	s.writeJSON(w, http.StatusCreated, map[string]interface{}{
		"event_id": e.ID,
		"topic":    e.Topic,
		"type":     e.Type,
	})
}

type createTopicRequest struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
}

func (s *Server) handleCreateTopic(w http.ResponseWriter, r *http.Request) {
	var req createTopicRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.Name == "" {
		s.writeError(w, http.StatusBadRequest, "topic name is required")
		return
	}

	if req.Partitions < 1 {
		req.Partitions = 4
	}

	if err := s.broker.CreateTopic(req.Name, req.Partitions); err != nil {
		s.writeError(w, http.StatusConflict, err.Error())
		return
	}

	s.writeJSON(w, http.StatusCreated, map[string]interface{}{
		"topic":      req.Name,
		"partitions": req.Partitions,
	})
}

func (s *Server) handleDeleteTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.broker.DeleteTopic(name); err != nil {
		s.writeError(w, http.StatusNotFound, err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]string{"deleted": name})
}

func (s *Server) handleListTopics(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"topics": s.broker.Topics(),
	})
}

func (s *Server) handleTopicStats(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	stats, err := s.broker.Stats(name)
	if err != nil {
		s.writeError(w, http.StatusNotFound, err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleGlobalStats(w http.ResponseWriter, _ *http.Request) {
	topics := s.broker.Topics()
	allStats := make(map[string]*broker.TopicStats)

	for _, t := range topics {
		stats, err := s.broker.Stats(t)
		if err == nil {
			allStats[t] = stats
		}
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"connected_clients": s.hub.ClientCount(),
		"total_topics":      len(topics),
		"topics":            allStats,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (s *Server) writeError(w http.ResponseWriter, status int, message string) {
	s.writeJSON(w, status, map[string]interface{}{"error": message, "code": status})
}

package api

import (
	"crypto/subtle"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/411sst/conduit/internal/auth"
	"github.com/411sst/conduit/internal/broker"
	"github.com/411sst/conduit/internal/delivery"
	"github.com/411sst/conduit/internal/hashing"
	"github.com/411sst/conduit/internal/models"
	"github.com/411sst/conduit/internal/registry"
	"github.com/411sst/conduit/internal/storage"
)

// Handler holds dependencies for HTTP handlers.
type Handler struct {
	broker         *broker.Broker
	store          *storage.Store     // nil when running without Postgres
	engine         *delivery.Engine   // nil when running without Postgres
	auth           *auth.Manager      // nil when running without multi-tenancy
	registry       *registry.Registry // nil when running single-node
	ring           *hashing.Ring      // nil when running single-node
	internalSecret string             // shared secret for cross-node /internal/* endpoints
}

// namespaceTopic prefixes the topic with the tenant ID when auth is enabled.
func (h *Handler) namespaceTopic(r *http.Request, topic string) string {
	if h.auth == nil {
		return topic
	}
	if t := auth.TenantFromContext(r.Context()); t != nil {
		return auth.NamespaceTopic(t.ID, topic)
	}
	return topic
}

// stripNamespace removes the tenant prefix when auth is enabled.
func (h *Handler) stripNamespace(r *http.Request, topic string) string {
	if h.auth == nil {
		return topic
	}
	if t := auth.TenantFromContext(r.Context()); t != nil {
		return auth.StripNamespace(t.ID, topic)
	}
	return topic
}

// tenantPrefix returns "tenantID:" or "" depending on auth state.
func (h *Handler) tenantPrefix(r *http.Request) string {
	if h.auth == nil {
		return ""
	}
	if t := auth.TenantFromContext(r.Context()); t != nil {
		return t.ID + ":"
	}
	return ""
}

// Publish handles POST /api/publish.
func (h *Handler) Publish(w http.ResponseWriter, r *http.Request) {
	var req models.PublishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if req.Topic == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "topic is required"})
		return
	}

	nsTopic := h.namespaceTopic(r, req.Topic)
	msg, count, err := h.broker.Publish(r.Context(), nsTopic, req.Payload)
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		} else {
			// Storage or other internal failure — log the full error but return
			// a generic message so internal details are not leaked to callers.
			log.Printf("publish: internal error topic=%s: %v", req.Topic, err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		}
		return
	}

	writeJSON(w, http.StatusOK, models.PublishResponse{
		MessageID:   msg.ID,
		Topic:       req.Topic, // return the un-namespaced topic to the caller
		Subscribers: count,
		PublishedAt: msg.PublishedAt,
	})
}

// ListTopics handles GET /api/topics.
func (h *Handler) ListTopics(w http.ResponseWriter, r *http.Request) {
	prefix := h.tenantPrefix(r)
	all := h.broker.ListTopics()

	var filtered []models.TopicInfo
	for _, t := range all {
		if prefix == "" || len(t.Name) > len(prefix) && t.Name[:len(prefix)] == prefix {
			t.Name = h.stripNamespace(r, t.Name)
			filtered = append(filtered, t)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"topics": filtered})
}

// CreateTopic handles POST /api/topics.
func (h *Handler) CreateTopic(w http.ResponseWriter, r *http.Request) {
	var req models.CreateTopicRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if req.Name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name is required"})
		return
	}

	nsTopic := h.namespaceTopic(r, req.Name)
	if err := h.broker.CreateTopic(nsTopic); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	info, _ := h.broker.GetTopic(nsTopic)
	info.Name = req.Name
	writeJSON(w, http.StatusCreated, info)
}

// DeleteTopic handles DELETE /api/topics/{name}.
func (h *Handler) DeleteTopic(w http.ResponseWriter, r *http.Request) {
	nsTopic := h.namespaceTopic(r, r.PathValue("name"))
	if err := h.broker.DeleteTopic(nsTopic); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// GetStats handles GET /api/stats.
func (h *Handler) GetStats(w http.ResponseWriter, r *http.Request) {
	stats := h.broker.Stats()

	if h.store != nil {
		delivered, dead, err := h.store.DeliveryStats(r.Context())
		if err == nil {
			stats.TotalDelivered = delivered
			stats.TotalDead = dead
		}
	}

	if h.registry != nil {
		stats.NodeID = h.registry.NodeID()
		if nodes, err := h.registry.ListNodes(r.Context()); err == nil {
			stats.ActiveNodes = len(nodes)
		}
	}

	writeJSON(w, http.StatusOK, stats)
}

// ListMessages handles GET /api/messages?topic=X&status=Y&limit=N.
func (h *Handler) ListMessages(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "persistence not enabled"})
		return
	}

	topic := r.URL.Query().Get("topic")
	if topic != "" {
		topic = h.namespaceTopic(r, topic)
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	afterSeqID, _ := strconv.ParseInt(r.URL.Query().Get("after_seq_id"), 10, 64)
	msgs, err := h.store.GetMessages(r.Context(), models.MessageFilter{
		Topic:      topic,
		Status:     models.MessageStatus(r.URL.Query().Get("status")),
		Limit:      limit,
		AfterSeqID: afterSeqID,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	// Strip namespace from topic names in results
	for i := range msgs {
		msgs[i].Topic = h.stripNamespace(r, msgs[i].Topic)
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

// GetMessage handles GET /api/messages/{id}.
func (h *Handler) GetMessage(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "persistence not enabled"})
		return
	}

	msg, err := h.store.GetMessage(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	msg.Topic = h.stripNamespace(r, msg.Topic)
	writeJSON(w, http.StatusOK, msg)
}

// ListDeadLetters handles GET /api/dlq?topic=X&limit=N.
func (h *Handler) ListDeadLetters(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "persistence not enabled"})
		return
	}

	topic := r.URL.Query().Get("topic")
	if topic != "" {
		topic = h.namespaceTopic(r, topic)
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	dls, err := h.store.GetDeadLetters(r.Context(), topic, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	for i := range dls {
		dls[i].Topic = h.stripNamespace(r, dls[i].Topic)
	}
	writeJSON(w, http.StatusOK, map[string]any{"dead_letters": dls})
}

// RetryDeadLetter handles POST /api/dlq/{id}/retry.
func (h *Handler) RetryDeadLetter(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "persistence not enabled"})
		return
	}

	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid delivery id"})
		return
	}

	if err := h.store.RetryDeadLetter(r.Context(), id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "requeued"})
}

// ListNodes handles GET /api/nodes.
func (h *Handler) ListNodes(w http.ResponseWriter, r *http.Request) {
	if h.registry == nil && h.ring == nil {
		// Single-node mode — return this node only.
		writeJSON(w, http.StatusOK, map[string]any{
			"nodes": []models.NodeInfo{{
				ID:     "local",
				Status: "online",
			}},
		})
		return
	}

	var nodes []models.NodeInfo
	if h.registry != nil {
		entries, err := h.registry.ListNodes(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		for _, e := range entries {
			info := models.NodeInfo{
				ID:          e.NodeID,
				Address:     e.Address,
				Status:      "online",
				Connections: e.Connections,
				LastSeen:    e.LastSeen,
			}
			if h.ring != nil {
				info.KeyRange = h.ring.GetKeyRange(e.NodeID)
			}
			nodes = append(nodes, info)
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

// Health handles GET /health.
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	status := map[string]string{"status": "ok"}
	if h.store != nil {
		if err := h.store.DB().PingContext(r.Context()); err != nil {
			status["postgres"] = "down"
			status["status"] = "degraded"
		} else {
			status["postgres"] = "ok"
		}
	}
	if h.registry != nil {
		if err := h.registry.Client().Ping(r.Context()).Err(); err != nil {
			status["redis"] = "down"
			status["status"] = "degraded"
		} else {
			status["redis"] = "ok"
		}
	}
	writeJSON(w, http.StatusOK, status)
}

// HandleForward handles POST /internal/forward from remote nodes.
// It delivers a message to locally connected subscribers without writing
// to the WAL (the publishing node already persisted it).
func (h *Handler) HandleForward(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic     string `json:"topic"`
		MessageID string `json:"message_id"`
		Payload   any    `json:"payload"`
		TenantID  string `json:"tenant_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}

	// Integrity check: when persistence is enabled, verify that the claimed
	// message_id actually exists in the WAL before delivering it locally.
	// This prevents spoofed forward requests from injecting arbitrary payloads.
	if h.store != nil && req.MessageID != "" {
		stored, err := h.store.GetMessage(r.Context(), req.MessageID)
		if err != nil || stored == nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown message_id"})
			return
		}
	}

	msg := &models.Message{
		ID:      req.MessageID,
		Topic:   req.Topic,
		Payload: req.Payload,
	}

	count := h.broker.DeliverLocal(req.Topic, msg)
	writeJSON(w, http.StatusOK, map[string]any{
		"delivered": count,
	})
}

// internalSecretMiddleware rejects requests that don't carry the correct
// X-Internal-Secret header. Uses constant-time comparison to prevent
// timing side-channel attacks that could leak the secret byte-by-byte.
func internalSecretMiddleware(secret string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		provided := r.Header.Get("X-Internal-Secret")
		if subtle.ConstantTimeCompare([]byte(provided), []byte(secret)) != 1 {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

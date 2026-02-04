package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/411sst/conduit/internal/auth"
	"github.com/411sst/conduit/internal/broker"
	"github.com/411sst/conduit/internal/models"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	// writeWait is the deadline for a single write operation on the WebSocket.
	writeWait = 10 * time.Second
	// pongWait is how long we wait for the client to send a pong before
	// considering the connection dead.
	pongWait = 60 * time.Second
	// pingPeriod is how often the server sends a ping frame. Must be less than pongWait.
	pingPeriod = 30 * time.Second
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// HandleWebSocket upgrades the HTTP connection and manages the subscriber
// lifecycle.
//
// Query parameters:
//
//	?id=<subscriber-id>  — resume a persistent identity across reconnections
//	?key=<api-key>       — authenticate when multi-tenancy is enabled
func (h *Handler) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	// Authenticate via query param when auth is enabled.
	var tenantID string
	if h.auth != nil {
		key := r.URL.Query().Get("key")
		if key == "" {
			http.Error(w, `{"error":"missing api key"}`, http.StatusUnauthorized)
			return
		}
		tenant, ok := h.auth.Validate(key)
		if !ok {
			http.Error(w, `{"error":"invalid api key"}`, http.StatusUnauthorized)
			return
		}
		tenantID = tenant.ID
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("websocket upgrade error: %v", err)
		return
	}

	subID := r.URL.Query().Get("id")
	if subID == "" {
		subID = uuid.New().String()
	}

	sub := broker.NewSubscriber(subID)
	log.Printf("new websocket connection: subscriber %s", sub.ID)

	// Configure ping/pong keepalive: set an initial read deadline and extend
	// it every time a pong frame is received from the client.
	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// Register in Redis if distributed mode is active, and start a
	// periodic refresh so the subscriber's TTL doesn't expire while connected.
	if h.registry != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		h.registry.RegisterSubscriber(ctx, sub.ID, nil)
		cancel()
		go h.subscriberTTLRefresh(sub)
	}

	go h.writePump(conn, sub, tenantID)
	h.readPump(conn, sub, tenantID)
}

// writePump sends messages from the broker to the WebSocket client.
// It also sends periodic ping frames to detect dead connections, and sets
// a per-write deadline on every frame to prevent slow clients from blocking
// the goroutine indefinitely.
func (h *Handler) writePump(conn *websocket.Conn, sub *broker.Subscriber, tenantID string) {
	defer conn.Close()

	pingTicker := time.NewTicker(pingPeriod)
	defer pingTicker.Stop()

	for {
		select {
		case msg, ok := <-sub.SendCh:
			if !ok {
				return
			}

			// Strip tenant namespace from topic before sending to client.
			topic := msg.Topic
			if tenantID != "" {
				topic = auth.StripNamespace(tenantID, topic)
			}

			out := models.WSOutgoing{
				Type:        "message",
				MessageID:   msg.ID,
				Topic:       topic,
				Payload:     msg.Payload,
				PublishedAt: msg.PublishedAt,
			}
			conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteJSON(out); err != nil {
				log.Printf("write error for subscriber %s: %v", sub.ID, err)
				return
			}

			// Signal backpressure to slow consumers.
			if bp := sub.BackpressureStatus(); bp == models.BackpressureWarning {
				conn.SetWriteDeadline(time.Now().Add(writeWait))
				conn.WriteJSON(models.WSOutgoing{
					Type:    "backpressure",
					Message: "buffer filling up — consume faster or reduce subscription scope",
				})
			}

		case <-pingTicker.C:
			// Send a ping frame; if the client doesn't pong within pongWait
			// the read deadline will fire and readPump will close the connection.
			conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				log.Printf("ping error for subscriber %s: %v", sub.ID, err)
				return
			}

		case <-sub.Done():
			return
		}
	}
}

// readPump reads client commands from the WebSocket and dispatches them.
func (h *Handler) readPump(conn *websocket.Conn, sub *broker.Subscriber, tenantID string) {
	defer func() {
		// Deregister from Redis.
		if h.registry != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			h.registry.UnregisterSubscriber(ctx, sub.ID)
			cancel()
		}
		h.broker.RemoveSubscriber(sub)
		conn.Close()
	}()

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Printf("read error for subscriber %s: %v", sub.ID, err)
			}
			return
		}

		var in models.WSIncoming
		if err := json.Unmarshal(raw, &in); err != nil {
			sendWSError(conn, "invalid message format")
			continue
		}

		switch in.Type {
		case "subscribe":
			if in.Topic == "" {
				sendWSError(conn, "topic is required")
				continue
			}
			nsTopic := in.Topic
			if tenantID != "" {
				nsTopic = auth.NamespaceTopic(tenantID, in.Topic)
			}
			if err := h.broker.Subscribe(sub, nsTopic); err != nil {
				sendWSError(conn, err.Error())
				continue
			}

			// Update registry with new topic list.
			if h.registry != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				h.registry.UpdateSubscriberTopics(ctx, sub.ID, sub.Topics())
				cancel()
			}

			conn.WriteJSON(models.WSOutgoing{Type: "subscribed", Topic: in.Topic})

		case "unsubscribe":
			if in.Topic == "" {
				sendWSError(conn, "topic is required")
				continue
			}
			nsTopic := in.Topic
			if tenantID != "" {
				nsTopic = auth.NamespaceTopic(tenantID, in.Topic)
			}
			if err := h.broker.Unsubscribe(sub, nsTopic); err != nil {
				sendWSError(conn, err.Error())
				continue
			}
			conn.WriteJSON(models.WSOutgoing{Type: "unsubscribed", Topic: in.Topic})

		case "ack":
			if in.MessageID == "" {
				sendWSError(conn, "message_id is required")
				continue
			}
			if h.engine != nil {
				if err := h.engine.Ack(context.Background(), in.MessageID, sub.ID); err != nil {
					log.Printf("ack error for subscriber %s message %s: %v", sub.ID, in.MessageID, err)
				}
			}

		case "heartbeat":
			conn.WriteJSON(models.WSOutgoing{Type: "heartbeat_ack"})

		default:
			sendWSError(conn, "unknown message type: "+in.Type)
		}
	}
}

// subscriberTTLRefresh periodically re-registers the subscriber in Redis
// so the 30-second TTL doesn't expire while the connection is still alive.
func (h *Handler) subscriberTTLRefresh(sub *broker.Subscriber) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			h.registry.RegisterSubscriber(ctx, sub.ID, sub.Topics())
			cancel()
		case <-sub.Done():
			return
		}
	}
}

func sendWSError(conn *websocket.Conn, message string) {
	conn.WriteJSON(models.WSOutgoing{Type: "error", Message: message})
}

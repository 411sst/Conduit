package forwarding

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/411sst/conduit/internal/broker"
)

func TestForwardToNodes_DeliversToRemote(t *testing.T) {
	var received atomic.Int32
	var lastPayload broker.ForwardPayload

	// Start a fake remote node server.
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Internal-Secret") != "test-secret" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		var req broker.ForwardPayload
		json.NewDecoder(r.Body).Decode(&req)
		lastPayload = req
		received.Add(1)
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]int{"delivered": 1})
	}))
	defer remote.Close()

	fwd := New("test-secret")

	// Extract host:port from the test server URL (strip "http://")
	addr := remote.URL[len("http://"):]

	targets := []broker.ForwardTarget{
		{NodeID: "node-2", Address: addr},
	}

	payload := broker.ForwardPayload{
		Topic:     "orders",
		MessageID: "msg-123",
		Payload:   map[string]string{"hello": "world"},
	}

	fwd.ForwardToNodes(context.Background(), targets, payload)

	if received.Load() != 1 {
		t.Fatalf("expected 1 forward, got %d", received.Load())
	}
	if lastPayload.MessageID != "msg-123" {
		t.Fatalf("expected msg-123, got %s", lastPayload.MessageID)
	}
	if lastPayload.Topic != "orders" {
		t.Fatalf("expected topic orders, got %s", lastPayload.Topic)
	}
}

func TestForwardToNodes_HandlesFailureGracefully(t *testing.T) {
	// Remote node returns 500.
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer remote.Close()

	fwd := New("test-secret")
	addr := remote.URL[len("http://"):]

	targets := []broker.ForwardTarget{
		{NodeID: "node-2", Address: addr},
	}

	payload := broker.ForwardPayload{
		Topic:     "orders",
		MessageID: "msg-456",
		Payload:   nil,
	}

	// Should not panic or block — errors are logged.
	fwd.ForwardToNodes(context.Background(), targets, payload)
}

func TestForwardToNodes_MultipleNodes(t *testing.T) {
	var count atomic.Int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]int{"delivered": 1})
	})

	remote1 := httptest.NewServer(handler)
	defer remote1.Close()
	remote2 := httptest.NewServer(handler)
	defer remote2.Close()

	fwd := New("secret")
	targets := []broker.ForwardTarget{
		{NodeID: "node-2", Address: remote1.URL[len("http://"):]},
		{NodeID: "node-3", Address: remote2.URL[len("http://"):]},
	}

	fwd.ForwardToNodes(context.Background(), targets, broker.ForwardPayload{
		Topic:     "events",
		MessageID: "msg-789",
	})

	if count.Load() != 2 {
		t.Fatalf("expected 2 forwards, got %d", count.Load())
	}
}

func TestForwardToNodes_UnreachableNode(t *testing.T) {
	fwd := New("secret")

	// Use a closed port — connection will fail.
	targets := []broker.ForwardTarget{
		{NodeID: "dead-node", Address: "127.0.0.1:1"},
	}

	// Should not block or panic.
	fwd.ForwardToNodes(context.Background(), targets, broker.ForwardPayload{
		Topic:     "orders",
		MessageID: "msg-000",
	})
}

// Package forwarding handles cross-node message delivery. When a message is
// published to node A but some subscribers are connected to node B, the
// forwarder sends the message to node B's /internal/forward endpoint so it
// can be delivered locally.
package forwarding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/411sst/conduit/internal/broker"
)

// Forwarder sends messages to remote Conduit nodes. It implements
// broker.MessageForwarder.
type Forwarder struct {
	client *http.Client
	secret string
}

// New creates a Forwarder. secret is the shared INTERNAL_SECRET.
func New(secret string) *Forwarder {
	return &Forwarder{
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		secret: secret,
	}
}

// ForwardToNodes sends a message to each remote node concurrently.
// Errors are logged but not returned — the retry engine will handle
// redelivery for failed forwards.
func (f *Forwarder) ForwardToNodes(ctx context.Context, targets []broker.ForwardTarget, req broker.ForwardPayload) {
	if len(targets) == 0 {
		return
	}

	var wg sync.WaitGroup
	for _, target := range targets {
		wg.Add(1)
		go func(t broker.ForwardTarget) {
			defer wg.Done()
			if err := f.forward(ctx, t, req); err != nil {
				log.Printf("forwarding: failed to forward message %s to node %s (%s): %v",
					req.MessageID, t.NodeID, t.Address, err)
			}
		}(target)
	}
	wg.Wait()
}

func (f *Forwarder) forward(ctx context.Context, target broker.ForwardTarget, req broker.ForwardPayload) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	url := fmt.Sprintf("http://%s/internal/forward", target.Address)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Internal-Secret", f.secret)

	resp, err := f.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}
	return nil
}

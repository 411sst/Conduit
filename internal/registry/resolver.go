package registry

import (
	"context"

	"github.com/411sst/conduit/internal/broker"
)

// Resolver adapts the Registry to satisfy broker.NodeResolver.
type Resolver struct {
	reg *Registry
}

// NewResolver wraps a Registry as a broker.NodeResolver.
func NewResolver(reg *Registry) *Resolver {
	return &Resolver{reg: reg}
}

// GetNodeForSubscriber returns the node ID for a subscriber.
func (r *Resolver) GetNodeForSubscriber(ctx context.Context, subscriberID string) (string, error) {
	return r.reg.GetNodeForSubscriber(ctx, subscriberID)
}

// ListNodes returns all active nodes as broker.NodeInfo.
func (r *Resolver) ListNodes(ctx context.Context) ([]broker.NodeInfo, error) {
	entries, err := r.reg.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]broker.NodeInfo, len(entries))
	for i, e := range entries {
		out[i] = broker.NodeInfo{NodeID: e.NodeID, Address: e.Address}
	}
	return out, nil
}

// NodeID returns this node's identifier.
func (r *Resolver) NodeID() string {
	return r.reg.NodeID()
}

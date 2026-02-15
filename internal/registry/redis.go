package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// subscriberPrefix is the Redis key prefix for subscriber → node mapping.
	subscriberPrefix = "conduit:sub:"
	// presencePrefix is the Redis key prefix for node presence/heartbeat.
	presencePrefix = "conduit:node:"
	// subscriberTTL controls how long a subscriber registration persists
	// without renewal. A missed heartbeat will cause stale cleanup.
	subscriberTTL = 30 * time.Second
	// nodeTTL controls how long a node presence persists without renewal.
	nodeTTL = 15 * time.Second
)

// SubscriberEntry is the data stored for each subscriber in Redis.
type SubscriberEntry struct {
	SubscriberID string   `json:"subscriber_id"`
	NodeID       string   `json:"node_id"`
	Topics       []string `json:"topics"`
	ConnectedAt  string   `json:"connected_at"`
}

// NodeEntry is the data stored for each node's presence heartbeat.
type NodeEntry struct {
	NodeID      string `json:"node_id"`
	Address     string `json:"address"`
	Connections int    `json:"connections"`
	LastSeen    string `json:"last_seen"`
}

// ConnCounter provides the current connection count for heartbeat reporting.
type ConnCounter interface {
	ActiveConnections() int
}

// Registry provides distributed subscriber registration and node presence
// tracking backed by Redis. Any node can look up where a subscriber is
// connected and route messages accordingly.
type Registry struct {
	client  *redis.Client
	nodeID  string
	addr    string
	done    chan struct{}
	counter ConnCounter // optional, set via SetConnCounter
}

// New creates a Redis-backed registry for the given node.
func New(redisURL, nodeID, nodeAddr string) (*Registry, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("registry: parse redis url: %w", err)
	}
	client := redis.NewClient(opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("registry: ping redis: %w", err)
	}

	return &Registry{
		client: client,
		nodeID: nodeID,
		addr:   nodeAddr,
		done:   make(chan struct{}),
	}, nil
}

// Close stops background goroutines and closes the Redis connection.
func (r *Registry) Close() error {
	close(r.done)
	return r.client.Close()
}

// Start launches the node presence heartbeat loop.
func (r *Registry) Start() {
	go r.heartbeat()
	log.Printf("registry: node %s registered at %s", r.nodeID, r.addr)
}

// RegisterSubscriber records that a subscriber is connected to this node.
func (r *Registry) RegisterSubscriber(ctx context.Context, subscriberID string, topics []string) error {
	entry := SubscriberEntry{
		SubscriberID: subscriberID,
		NodeID:       r.nodeID,
		Topics:       topics,
		ConnectedAt:  time.Now().UTC().Format(time.RFC3339),
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return r.client.Set(ctx, subscriberPrefix+subscriberID, data, subscriberTTL).Err()
}

// UnregisterSubscriber removes a subscriber from the registry.
func (r *Registry) UnregisterSubscriber(ctx context.Context, subscriberID string) error {
	return r.client.Del(ctx, subscriberPrefix+subscriberID).Err()
}

// LookupSubscriber returns the entry for a subscriber, including which node
// they are connected to.
func (r *Registry) LookupSubscriber(ctx context.Context, subscriberID string) (*SubscriberEntry, error) {
	data, err := r.client.Get(ctx, subscriberPrefix+subscriberID).Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var entry SubscriberEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return nil, err
	}
	return &entry, nil
}

// UpdateSubscriberTopics refreshes the topic list and TTL for a subscriber.
func (r *Registry) UpdateSubscriberTopics(ctx context.Context, subscriberID string, topics []string) error {
	return r.RegisterSubscriber(ctx, subscriberID, topics)
}

// GetNodeForSubscriber returns the node ID that a subscriber is connected to.
func (r *Registry) GetNodeForSubscriber(ctx context.Context, subscriberID string) (string, error) {
	entry, err := r.LookupSubscriber(ctx, subscriberID)
	if err != nil {
		return "", err
	}
	if entry == nil {
		return "", nil
	}
	return entry.NodeID, nil
}

// ListNodes returns all active nodes from the registry.
// Uses SCAN instead of KEYS to avoid blocking Redis at scale.
func (r *Registry) ListNodes(ctx context.Context) ([]NodeEntry, error) {
	var keys []string
	var cursor uint64
	for {
		var batch []string
		var err error
		batch, cursor, err = r.client.Scan(ctx, cursor, presencePrefix+"*", 100).Result()
		if err != nil {
			return nil, err
		}
		keys = append(keys, batch...)
		if cursor == 0 {
			break
		}
	}

	var nodes []NodeEntry
	for _, key := range keys {
		data, err := r.client.Get(ctx, key).Bytes()
		if err != nil {
			continue
		}
		var entry NodeEntry
		if err := json.Unmarshal(data, &entry); err != nil {
			continue
		}
		nodes = append(nodes, entry)
	}
	return nodes, nil
}

// NodeID returns this node's identifier.
func (r *Registry) NodeID() string {
	return r.nodeID
}

// SetConnCounter sets the connection counter used by heartbeat.
func (r *Registry) SetConnCounter(c ConnCounter) {
	r.counter = c
}

// Client exposes the underlying Redis client for health checks.
func (r *Registry) Client() *redis.Client {
	return r.client
}

// heartbeat publishes this node's presence every nodeTTL/2 seconds.
func (r *Registry) heartbeat() {
	interval := nodeTTL / 2
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Register immediately on start
	r.publishPresence()

	for {
		select {
		case <-ticker.C:
			r.publishPresence()
		case <-r.done:
			// Deregister on shutdown
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			r.client.Del(ctx, presencePrefix+r.nodeID)
			cancel()
			return
		}
	}
}

func (r *Registry) publishPresence() {
	conns := 0
	if r.counter != nil {
		conns = r.counter.ActiveConnections()
	}
	entry := NodeEntry{
		NodeID:      r.nodeID,
		Address:     r.addr,
		Connections: conns,
		LastSeen:    time.Now().UTC().Format(time.RFC3339),
	}
	data, _ := json.Marshal(entry)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.client.Set(ctx, presencePrefix+r.nodeID, data, nodeTTL).Err(); err != nil {
		log.Printf("registry: heartbeat failed: %v", err)
	}
}

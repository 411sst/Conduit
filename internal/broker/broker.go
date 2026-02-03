package broker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/411sst/conduit/internal/models"
	"github.com/google/uuid"
)

// MessageStore is the optional persistence interface.
// When non-nil, every message is written to the WAL before fan-out.
type MessageStore interface {
	SaveMessage(ctx context.Context, msg *models.Message) error
	CreateDeliveries(ctx context.Context, messageID string, subscriberIDs []string) error
	// DeleteMessage removes a WAL entry used as compensation when CreateDeliveries fails.
	DeleteMessage(ctx context.Context, id string) error
	// SaveTopic persists a topic name across restarts.
	SaveTopic(ctx context.Context, name string) error
	// DeleteTopicRecord removes a persisted topic.
	DeleteTopicRecord(ctx context.Context, name string) error
}

// NodeResolver looks up which node a subscriber is connected to and
// lists all nodes in the cluster. Used for cross-node forwarding.
type NodeResolver interface {
	GetNodeForSubscriber(ctx context.Context, subscriberID string) (string, error)
	ListNodes(ctx context.Context) ([]NodeInfo, error)
	NodeID() string
}

// NodeInfo is a minimal view of a remote node used by the forwarder.
type NodeInfo struct {
	NodeID  string
	Address string
}

// MessageForwarder sends messages to remote nodes.
type MessageForwarder interface {
	ForwardToNodes(ctx context.Context, targets []ForwardTarget, req ForwardPayload)
}

// ForwardTarget describes a remote node endpoint.
type ForwardTarget struct {
	NodeID  string
	Address string
}

// ForwardPayload is the data forwarded between nodes.
type ForwardPayload struct {
	Topic     string `json:"topic"`
	MessageID string `json:"message_id"`
	Payload   any    `json:"payload"`
	TenantID  string `json:"tenant_id,omitempty"`
}

// topic is the internal representation of a named message channel.
type topic struct {
	name        string
	subscribers map[string]*Subscriber
	mu          sync.RWMutex
	createdAt   time.Time
	msgCount    atomic.Int64
}

// Broker manages the in-memory topic tree, subscriber fan-out, and stats.
type Broker struct {
	mu          sync.RWMutex
	topics      map[string]*topic
	subscribers map[string]*Subscriber

	store     MessageStore     // nil = in-memory only (Phase 1 mode)
	resolver  NodeResolver     // nil = single-node mode
	forwarder MessageForwarder // nil = single-node mode

	totalMessages atomic.Int64

	// Sliding-window rate tracking (5-second rolling average over 1-second buckets)
	rateMu      sync.Mutex
	rateBuckets []int64
	rateIdx     int
	currentRate float64

	startTime time.Time
	done      chan struct{}
}

// New creates and starts a Broker.
func New() *Broker {
	b := &Broker{
		topics:      make(map[string]*topic),
		subscribers: make(map[string]*Subscriber),
		rateBuckets: make([]int64, 60),
		startTime:   time.Now(),
		done:        make(chan struct{}),
	}
	go b.trackRate()
	return b
}

// SetStore attaches a persistent message store. When set, messages are
// written to the WAL before fan-out and delivery records are created for
// each subscriber.
func (b *Broker) SetStore(s MessageStore) {
	b.store = s
}

// SetForwarder configures cross-node message forwarding.
func (b *Broker) SetForwarder(f MessageForwarder, r NodeResolver) {
	b.forwarder = f
	b.resolver = r
}

// Close stops background goroutines.
func (b *Broker) Close() {
	close(b.done)
}

// trackRate recalculates the message rate every second.
func (b *Broker) trackRate() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			b.rateMu.Lock()
			b.rateIdx = (b.rateIdx + 1) % len(b.rateBuckets)
			b.rateBuckets[b.rateIdx] = 0
			var sum int64
			for i := 1; i <= 5; i++ {
				idx := (b.rateIdx - i + len(b.rateBuckets)) % len(b.rateBuckets)
				sum += b.rateBuckets[idx]
			}
			b.currentRate = float64(sum) / 5.0
			b.rateMu.Unlock()
		case <-b.done:
			return
		}
	}
}

func (b *Broker) incrementRate() {
	b.rateMu.Lock()
	b.rateBuckets[b.rateIdx]++
	b.rateMu.Unlock()
}

// CreateTopic explicitly creates a named topic. Returns an error if it exists.
func (b *Broker) CreateTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.topics[name]; exists {
		return fmt.Errorf("topic %q already exists", name)
	}
	b.topics[name] = &topic{
		name:        name,
		subscribers: make(map[string]*Subscriber),
		createdAt:   time.Now(),
	}
	if b.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.store.SaveTopic(ctx, name); err != nil {
			log.Printf("broker: persist topic %q: %v", name, err)
		}
	}
	return nil
}

// DeleteTopic removes a topic and detaches all its subscribers.
func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, exists := b.topics[name]
	if !exists {
		return fmt.Errorf("topic %q not found", name)
	}
	t.mu.Lock()
	for _, sub := range t.subscribers {
		sub.RemoveTopic(name)
	}
	t.mu.Unlock()
	delete(b.topics, name)
	if b.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.store.DeleteTopicRecord(ctx, name); err != nil {
			log.Printf("broker: delete topic record %q: %v", name, err)
		}
	}
	return nil
}

// Subscribe attaches a subscriber to a topic, creating the topic if it does
// not exist (implicit creation on first subscribe).
func (b *Broker) Subscribe(sub *Subscriber, topicName string) error {
	b.mu.Lock()
	t, exists := b.topics[topicName]
	if !exists {
		t = &topic{
			name:        topicName,
			subscribers: make(map[string]*Subscriber),
			createdAt:   time.Now(),
		}
		b.topics[topicName] = t
	}
	b.subscribers[sub.ID] = sub
	b.mu.Unlock()

	t.mu.Lock()
	t.subscribers[sub.ID] = sub
	t.mu.Unlock()

	sub.AddTopic(topicName)
	log.Printf("subscriber %s subscribed to %s", sub.ID, topicName)
	return nil
}

// Unsubscribe detaches a subscriber from a topic.
func (b *Broker) Unsubscribe(sub *Subscriber, topicName string) error {
	b.mu.RLock()
	t, exists := b.topics[topicName]
	b.mu.RUnlock()
	if !exists {
		return fmt.Errorf("topic %q not found", topicName)
	}
	t.mu.Lock()
	delete(t.subscribers, sub.ID)
	t.mu.Unlock()

	sub.RemoveTopic(topicName)
	log.Printf("subscriber %s unsubscribed from %s", sub.ID, topicName)
	return nil
}

// RemoveSubscriber detaches a subscriber from every topic and cleans up.
func (b *Broker) RemoveSubscriber(sub *Subscriber) {
	for _, topicName := range sub.Topics() {
		b.mu.RLock()
		t, exists := b.topics[topicName]
		b.mu.RUnlock()
		if exists {
			t.mu.Lock()
			delete(t.subscribers, sub.ID)
			t.mu.Unlock()
		}
	}
	b.mu.Lock()
	delete(b.subscribers, sub.ID)
	b.mu.Unlock()

	sub.Close()
	log.Printf("subscriber %s removed", sub.ID)
}

// Publish fans out a message to every subscriber on a topic.
// When a store is configured, the message is durably written before fan-out
// and delivery records are created for each subscriber.
func (b *Broker) Publish(ctx context.Context, topicName string, payload any) (*models.Message, int, error) {
	b.mu.RLock()
	t, exists := b.topics[topicName]
	b.mu.RUnlock()
	if !exists {
		return nil, 0, fmt.Errorf("topic %q not found", topicName)
	}

	msg := &models.Message{
		ID:          uuid.New().String(),
		Topic:       topicName,
		Payload:     payload,
		Status:      models.MessagePending,
		PublishedAt: time.Now(),
	}

	// Durable write — message hits the WAL before any delivery.
	if b.store != nil {
		if err := b.store.SaveMessage(ctx, msg); err != nil {
			return nil, 0, fmt.Errorf("persist message: %w", err)
		}
	}

	t.msgCount.Add(1)
	b.totalMessages.Add(1)
	b.incrementRate()

	// Collect subscriber IDs under the topic lock.
	t.mu.RLock()
	subs := make([]*Subscriber, 0, len(t.subscribers))
	subIDs := make([]string, 0, len(t.subscribers))
	for _, sub := range t.subscribers {
		subs = append(subs, sub)
		subIDs = append(subIDs, sub.ID)
	}
	t.mu.RUnlock()

	// Create delivery records BEFORE fan-out so the retry engine can
	// track acknowledgments even if the process crashes mid-delivery.
	if b.store != nil && len(subIDs) > 0 {
		if err := b.store.CreateDeliveries(ctx, msg.ID, subIDs); err != nil {
			// Compensate: remove the WAL entry so we don't leave an orphaned
			// message with no delivery records that the retry engine would
			// silently ignore forever.
			if delErr := b.store.DeleteMessage(ctx, msg.ID); delErr != nil {
				log.Printf("publish: create deliveries failed AND compensation failed: %v / %v", err, delErr)
			}
			return nil, 0, fmt.Errorf("create deliveries: %w", err)
		}
	}

	// Fan-out to locally connected subscribers.
	count := 0
	for _, sub := range subs {
		if sub.IsClosed() {
			continue
		}
		select {
		case sub.SendCh <- msg:
			count++
		default:
			log.Printf("subscriber %s buffer full, dropping message %s", sub.ID, msg.ID)
		}
	}

	// Cross-node forwarding: if we have a resolver and forwarder, check
	// which remote nodes also have subscribers for this topic and forward
	// the message to them. This runs asynchronously — forwarding failures
	// are logged and the retry engine handles redelivery.
	if b.resolver != nil && b.forwarder != nil {
		go b.forwardToRemoteNodes(ctx, topicName, msg)
	}

	return msg, count, nil
}

// forwardToRemoteNodes looks up all subscriber-to-node mappings for a topic
// and sends the message to each distinct remote node.
func (b *Broker) forwardToRemoteNodes(ctx context.Context, topicName string, msg *models.Message) {
	nodes, err := b.resolver.ListNodes(ctx)
	if err != nil {
		log.Printf("forwarding: list nodes: %v", err)
		return
	}

	selfID := b.resolver.NodeID()

	// Build a set of remote node addresses that have subscribers on this topic.
	// We forward to every remote node — the receiving node will deliver
	// only to its locally connected subscribers.
	remoteTargets := make([]ForwardTarget, 0)
	seen := make(map[string]bool)
	for _, n := range nodes {
		if n.NodeID == selfID || seen[n.NodeID] {
			continue
		}
		seen[n.NodeID] = true
		remoteTargets = append(remoteTargets, ForwardTarget{
			NodeID:  n.NodeID,
			Address: n.Address,
		})
	}

	if len(remoteTargets) == 0 {
		return
	}

	b.forwarder.ForwardToNodes(ctx, remoteTargets, ForwardPayload{
		Topic:     topicName,
		MessageID: msg.ID,
		Payload:   msg.Payload,
	})
}

// DeliverLocal fans out a message to locally connected subscribers on a topic
// without writing to the WAL. Used by the cross-node forwarding endpoint —
// the publishing node already persisted the message.
func (b *Broker) DeliverLocal(topicName string, msg *models.Message) int {
	b.mu.RLock()
	t, exists := b.topics[topicName]
	b.mu.RUnlock()
	if !exists {
		return 0
	}

	t.mu.RLock()
	subs := make([]*Subscriber, 0, len(t.subscribers))
	for _, sub := range t.subscribers {
		subs = append(subs, sub)
	}
	t.mu.RUnlock()

	count := 0
	for _, sub := range subs {
		if sub.IsClosed() {
			continue
		}
		select {
		case sub.SendCh <- msg:
			count++
		default:
			log.Printf("subscriber %s buffer full, dropping forwarded message %s", sub.ID, msg.ID)
		}
	}
	return count
}

// SendToSubscriber pushes a message to a connected subscriber's channel.
// Used by the delivery engine for retries. Returns true if queued.
func (b *Broker) SendToSubscriber(subscriberID string, msg *models.Message) bool {
	b.mu.RLock()
	sub, exists := b.subscribers[subscriberID]
	b.mu.RUnlock()
	if !exists || sub.IsClosed() {
		return false
	}
	select {
	case sub.SendCh <- msg:
		return true
	default:
		return false
	}
}

// SubscriberIDs returns the IDs of all subscribers on a topic.
func (b *Broker) SubscriberIDs(topicName string) []string {
	b.mu.RLock()
	t, exists := b.topics[topicName]
	b.mu.RUnlock()
	if !exists {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	ids := make([]string, 0, len(t.subscribers))
	for id := range t.subscribers {
		ids = append(ids, id)
	}
	return ids
}

// ListTopics returns metadata about every topic.
func (b *Broker) ListTopics() []models.TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()

	out := make([]models.TopicInfo, 0, len(b.topics))
	for _, t := range b.topics {
		t.mu.RLock()
		out = append(out, models.TopicInfo{
			Name:            t.name,
			SubscriberCount: len(t.subscribers),
			MessageCount:    t.msgCount.Load(),
			CreatedAt:       t.createdAt,
		})
		t.mu.RUnlock()
	}
	return out
}

// GetTopic returns metadata for a single topic.
func (b *Broker) GetTopic(name string) (models.TopicInfo, error) {
	b.mu.RLock()
	t, exists := b.topics[name]
	b.mu.RUnlock()
	if !exists {
		return models.TopicInfo{}, fmt.Errorf("topic %q not found", name)
	}
	t.mu.RLock()
	info := models.TopicInfo{
		Name:            t.name,
		SubscriberCount: len(t.subscribers),
		MessageCount:    t.msgCount.Load(),
		CreatedAt:       t.createdAt,
	}
	t.mu.RUnlock()
	return info, nil
}

// Stats returns current system-wide statistics.
func (b *Broker) Stats() models.Stats {
	b.mu.RLock()
	topicCount := len(b.topics)
	subCount := len(b.subscribers)
	b.mu.RUnlock()

	b.rateMu.Lock()
	rate := b.currentRate
	b.rateMu.Unlock()

	return models.Stats{
		MessagesPerSec:    rate,
		TotalMessages:     b.totalMessages.Load(),
		ActiveSubscribers: subCount,
		ActiveTopics:      topicCount,
		UptimeSeconds:     time.Since(b.startTime).Seconds(),
	}
}

// ActiveConnections returns the number of active subscribers. Implements
// registry.ConnCounter for heartbeat reporting.
func (b *Broker) ActiveConnections() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subscribers)
}

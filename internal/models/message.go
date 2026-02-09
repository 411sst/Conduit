package models

import "time"

// MessageStatus represents the lifecycle state of a message.
type MessageStatus string

const (
	MessagePending   MessageStatus = "pending"
	MessageDelivered MessageStatus = "delivered"
	MessageDead      MessageStatus = "dead"
)

// DeliveryStatus represents the lifecycle state of a per-subscriber delivery.
type DeliveryStatus string

const (
	DeliveryPending   DeliveryStatus = "pending"
	DeliveryDelivered DeliveryStatus = "delivered"
	DeliveryRetrying  DeliveryStatus = "retrying"
	DeliveryDead      DeliveryStatus = "dead"
)

// Message represents a published event flowing through Conduit.
type Message struct {
	ID          string        `json:"message_id"`
	SeqID       int64         `json:"seq_id,omitempty"`
	Topic       string        `json:"topic"`
	Payload     any           `json:"payload"`
	Status      MessageStatus `json:"status,omitempty"`
	PublishedAt time.Time     `json:"published_at"`
}

// Delivery tracks the delivery of a single message to a single subscriber.
type Delivery struct {
	ID           int64          `json:"id"`
	MessageID    string         `json:"message_id"`
	SubscriberID string         `json:"subscriber_id"`
	Status       DeliveryStatus `json:"status"`
	Attempts     int            `json:"attempts"`
	MaxAttempts  int            `json:"max_attempts"`
	NextRetryAt  *time.Time     `json:"next_retry_at,omitempty"`
	DeliveredAt  *time.Time     `json:"delivered_at,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// DeadLetter is a delivery that exhausted all retry attempts, joined with
// its message data for the DLQ API.
type DeadLetter struct {
	Delivery
	Topic       string    `json:"topic"`
	Payload     any       `json:"payload"`
	PublishedAt time.Time `json:"published_at"`
}

// MessageFilter holds optional filters for the message listing API.
type MessageFilter struct {
	Topic      string
	Status     MessageStatus
	Limit      int
	AfterSeqID int64 // cursor-based pagination: return only seq_id > AfterSeqID
}

// PublishRequest is the REST API request body for publishing a message.
type PublishRequest struct {
	Topic   string `json:"topic"`
	Payload any    `json:"payload"`
}

// PublishResponse is returned after a successful publish.
type PublishResponse struct {
	MessageID   string    `json:"message_id"`
	Topic       string    `json:"topic"`
	Subscribers int       `json:"subscribers"`
	PublishedAt time.Time `json:"published_at"`
}

// TopicInfo represents a topic in API responses.
type TopicInfo struct {
	Name            string    `json:"name"`
	SubscriberCount int       `json:"subscriber_count"`
	MessageCount    int64     `json:"message_count"`
	CreatedAt       time.Time `json:"created_at"`
}

// CreateTopicRequest is the REST API request body for creating a topic.
type CreateTopicRequest struct {
	Name string `json:"name"`
}

// Stats represents system-wide statistics.
type Stats struct {
	NodeID            string  `json:"node_id,omitempty"`
	MessagesPerSec    float64 `json:"messages_per_sec"`
	TotalMessages     int64   `json:"total_messages"`
	TotalDelivered    int64   `json:"total_delivered"`
	TotalDead         int64   `json:"total_dead"`
	ActiveSubscribers int     `json:"active_subscribers"`
	ActiveTopics      int     `json:"active_topics"`
	ActiveNodes       int     `json:"active_nodes,omitempty"`
	UptimeSeconds     float64 `json:"uptime_seconds"`
}

// NodeInfo represents a node in the distributed cluster.
type NodeInfo struct {
	ID          string  `json:"id"`
	Address     string  `json:"address"`
	Status      string  `json:"status"`
	Connections int     `json:"connections"`
	KeyRange    float64 `json:"key_range"`
	LastSeen    string  `json:"last_seen,omitempty"`
}

// BackpressureStatus describes the load state of a subscriber.
type BackpressureStatus string

const (
	BackpressureNone    BackpressureStatus = "none"
	BackpressureWarning BackpressureStatus = "warning" // buffer > 75%
	BackpressureFull    BackpressureStatus = "full"     // buffer 100%
)

// WSIncoming represents a message from the client over WebSocket.
type WSIncoming struct {
	Type      string `json:"type"`
	Topic     string `json:"topic,omitempty"`
	MessageID string `json:"message_id,omitempty"`
}

// WSOutgoing represents a message from the server over WebSocket.
type WSOutgoing struct {
	Type        string    `json:"type"`
	Topic       string    `json:"topic,omitempty"`
	MessageID   string    `json:"message_id,omitempty"`
	Payload     any       `json:"payload,omitempty"`
	Message     string    `json:"message,omitempty"`
	PublishedAt time.Time `json:"published_at,omitempty"`
}

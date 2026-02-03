package broker

import (
	"sync"
	"sync/atomic"

	"github.com/411sst/conduit/internal/models"
)

const subscriberBufferSize = 256

// Subscriber represents a connected client receiving messages.
type Subscriber struct {
	ID     string
	SendCh chan *models.Message

	mu     sync.Mutex
	topics map[string]bool
	closed atomic.Bool
	done   chan struct{}
}

// NewSubscriber creates a subscriber with a buffered send channel.
func NewSubscriber(id string) *Subscriber {
	return &Subscriber{
		ID:     id,
		SendCh: make(chan *models.Message, subscriberBufferSize),
		topics: make(map[string]bool),
		done:   make(chan struct{}),
	}
}

// Close signals the subscriber to stop. Safe to call multiple times.
func (s *Subscriber) Close() {
	if s.closed.CompareAndSwap(false, true) {
		close(s.done)
	}
}

// IsClosed returns whether the subscriber has been closed.
func (s *Subscriber) IsClosed() bool {
	return s.closed.Load()
}

// Done returns a channel that is closed when the subscriber stops.
func (s *Subscriber) Done() <-chan struct{} {
	return s.done
}

// AddTopic records that this subscriber is listening on a topic.
func (s *Subscriber) AddTopic(topic string) {
	s.mu.Lock()
	s.topics[topic] = true
	s.mu.Unlock()
}

// RemoveTopic removes a topic from the subscriber's tracked set.
func (s *Subscriber) RemoveTopic(topic string) {
	s.mu.Lock()
	delete(s.topics, topic)
	s.mu.Unlock()
}

// Topics returns the list of topics this subscriber is listening on.
func (s *Subscriber) Topics() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.topics))
	for t := range s.topics {
		out = append(out, t)
	}
	return out
}

// BufferUsage returns the fraction of the send channel buffer in use (0.0–1.0).
func (s *Subscriber) BufferUsage() float64 {
	return float64(len(s.SendCh)) / float64(cap(s.SendCh))
}

// BackpressureStatus returns the current load state of the subscriber.
func (s *Subscriber) BackpressureStatus() models.BackpressureStatus {
	usage := s.BufferUsage()
	switch {
	case usage >= 1.0:
		return models.BackpressureFull
	case usage >= 0.75:
		return models.BackpressureWarning
	default:
		return models.BackpressureNone
	}
}

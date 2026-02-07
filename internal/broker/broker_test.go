package broker

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/411sst/conduit/internal/models"
)

func TestCreateTopic(t *testing.T) {
	b := New()
	defer b.Close()

	if err := b.CreateTopic("orders"); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if err := b.CreateTopic("orders"); err == nil {
		t.Fatal("expected error on duplicate topic creation")
	}
}

func TestDeleteTopic(t *testing.T) {
	b := New()
	defer b.Close()

	b.CreateTopic("orders")
	if err := b.DeleteTopic("orders"); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if err := b.DeleteTopic("orders"); err == nil {
		t.Fatal("expected error deleting nonexistent topic")
	}
}

func TestSubscribeCreatesTopicImplicitly(t *testing.T) {
	b := New()
	defer b.Close()

	sub := NewSubscriber("s1")
	if err := b.Subscribe(sub, "events"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	topics := b.ListTopics()
	if len(topics) != 1 || topics[0].Name != "events" {
		t.Fatalf("expected topic 'events', got %v", topics)
	}
}

func TestPublishFanout(t *testing.T) {
	b := New()
	defer b.Close()
	ctx := context.Background()

	s1 := NewSubscriber("s1")
	s2 := NewSubscriber("s2")
	b.Subscribe(s1, "orders")
	b.Subscribe(s2, "orders")

	msg, count, err := b.Publish(ctx, "orders", map[string]string{"id": "123"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 subscribers, got %d", count)
	}
	if msg.Topic != "orders" {
		t.Fatalf("expected topic 'orders', got %s", msg.Topic)
	}

	// Both subscribers should receive the message
	select {
	case m := <-s1.SendCh:
		if m.ID != msg.ID {
			t.Fatalf("s1 got wrong message")
		}
	case <-time.After(time.Second):
		t.Fatal("s1 did not receive message")
	}

	select {
	case m := <-s2.SendCh:
		if m.ID != msg.ID {
			t.Fatalf("s2 got wrong message")
		}
	case <-time.After(time.Second):
		t.Fatal("s2 did not receive message")
	}
}

func TestPublishToNonexistentTopic(t *testing.T) {
	b := New()
	defer b.Close()

	_, _, err := b.Publish(context.Background(), "nonexistent", nil)
	if err == nil {
		t.Fatal("expected error publishing to nonexistent topic")
	}
}

func TestUnsubscribe(t *testing.T) {
	b := New()
	defer b.Close()

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "orders")
	b.Unsubscribe(sub, "orders")

	_, count, _ := b.Publish(context.Background(), "orders", "test")
	if count != 0 {
		t.Fatalf("expected 0 subscribers after unsubscribe, got %d", count)
	}
}

func TestRemoveSubscriber(t *testing.T) {
	b := New()
	defer b.Close()

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "orders")
	b.Subscribe(sub, "events")

	b.RemoveSubscriber(sub)

	if !sub.IsClosed() {
		t.Fatal("expected subscriber to be closed")
	}

	stats := b.Stats()
	if stats.ActiveSubscribers != 0 {
		t.Fatalf("expected 0 active subscribers, got %d", stats.ActiveSubscribers)
	}
}

func TestDeleteTopicRemovesFromSubscriber(t *testing.T) {
	b := New()
	defer b.Close()

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "orders")
	b.DeleteTopic("orders")

	topics := sub.Topics()
	if len(topics) != 0 {
		t.Fatalf("expected subscriber to have no topics, got %v", topics)
	}
}

func TestStats(t *testing.T) {
	b := New()
	defer b.Close()

	b.CreateTopic("t1")
	b.CreateTopic("t2")
	sub := NewSubscriber("s1")
	b.Subscribe(sub, "t1")

	stats := b.Stats()
	if stats.ActiveTopics != 2 {
		t.Fatalf("expected 2 topics, got %d", stats.ActiveTopics)
	}
	if stats.ActiveSubscribers != 1 {
		t.Fatalf("expected 1 subscriber, got %d", stats.ActiveSubscribers)
	}
	if stats.UptimeSeconds <= 0 {
		t.Fatal("expected positive uptime")
	}
}

func TestConcurrentPublish(t *testing.T) {
	b := New()
	defer b.Close()
	ctx := context.Background()

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "load")

	var wg sync.WaitGroup
	n := 100
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			b.Publish(ctx, "load", i)
		}(i)
	}
	wg.Wait()

	if b.totalMessages.Load() != int64(n) {
		t.Fatalf("expected %d total messages, got %d", n, b.totalMessages.Load())
	}

	received := 0
	for {
		select {
		case <-sub.SendCh:
			received++
		default:
			goto done
		}
	}
done:
	if received != n {
		t.Fatalf("expected %d messages received, got %d", n, received)
	}
}

func TestDropOnFullBuffer(t *testing.T) {
	b := New()
	defer b.Close()
	ctx := context.Background()

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "flood")

	// Fill the buffer
	for i := 0; i < subscriberBufferSize; i++ {
		b.Publish(ctx, "flood", i)
	}

	// Next message should be dropped (buffer full)
	_, count, _ := b.Publish(ctx, "flood", "overflow")
	if count != 0 {
		t.Fatalf("expected 0 deliveries on full buffer, got %d", count)
	}
}

func TestSendToSubscriber(t *testing.T) {
	b := New()
	defer b.Close()
	ctx := context.Background()

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "test")

	msg, _, _ := b.Publish(ctx, "test", "hello")
	// Drain the original delivery
	<-sub.SendCh

	// SendToSubscriber should push to the channel
	if !b.SendToSubscriber("s1", msg) {
		t.Fatal("expected send to succeed")
	}

	select {
	case m := <-sub.SendCh:
		if m.ID != msg.ID {
			t.Fatal("got wrong message from SendToSubscriber")
		}
	case <-time.After(time.Second):
		t.Fatal("did not receive retried message")
	}

	// Unknown subscriber should return false
	if b.SendToSubscriber("unknown", msg) {
		t.Fatal("expected send to unknown subscriber to fail")
	}
}

// mockWALStore records the order of operations to verify WAL-before-fanout.
type mockWALStore struct {
	mu     sync.Mutex
	events []string
	saved  atomic.Bool
}

func (s *mockWALStore) SaveMessage(_ context.Context, _ *models.Message) error {
	s.mu.Lock()
	s.events = append(s.events, "save")
	s.mu.Unlock()
	s.saved.Store(true)
	return nil
}

func (s *mockWALStore) CreateDeliveries(_ context.Context, _ string, _ []string) error {
	s.mu.Lock()
	s.events = append(s.events, "deliveries")
	s.mu.Unlock()
	return nil
}

func TestWALWriteBeforeFanout(t *testing.T) {
	store := &mockWALStore{}
	b := New()
	defer b.Close()
	b.SetStore(store)

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "orders")

	// Start a goroutine that records when the subscriber receives a message.
	received := make(chan struct{})
	go func() {
		<-sub.SendCh
		store.mu.Lock()
		store.events = append(store.events, "received")
		store.mu.Unlock()
		close(received)
	}()

	_, _, err := b.Publish(context.Background(), "orders", map[string]string{"item": "widget"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber never received message")
	}

	store.mu.Lock()
	defer store.mu.Unlock()

	// Verify ordering: save must come before deliveries and received.
	if len(store.events) < 3 {
		t.Fatalf("expected at least 3 events, got %d: %v", len(store.events), store.events)
	}
	if store.events[0] != "save" {
		t.Fatalf("expected first event to be 'save', got %q in sequence: %v", store.events[0], store.events)
	}
	if store.events[1] != "deliveries" {
		t.Fatalf("expected second event to be 'deliveries', got %q in sequence: %v", store.events[1], store.events)
	}
}

func TestWALFailureBlocksPublish(t *testing.T) {
	store := &failingStore{}
	b := New()
	defer b.Close()
	b.SetStore(store)

	sub := NewSubscriber("s1")
	b.Subscribe(sub, "orders")

	_, _, err := b.Publish(context.Background(), "orders", "payload")
	if err == nil {
		t.Fatal("expected error when WAL write fails")
	}

	// Subscriber should NOT have received anything.
	select {
	case <-sub.SendCh:
		t.Fatal("subscriber received a message despite WAL failure")
	default:
		// Good — no message delivered.
	}
}

type failingStore struct{}

func (s *failingStore) SaveMessage(_ context.Context, _ *models.Message) error {
	return fmt.Errorf("disk full")
}
func (s *failingStore) CreateDeliveries(_ context.Context, _ string, _ []string) error {
	return nil
}

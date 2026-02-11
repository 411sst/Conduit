package delivery

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/411sst/conduit/internal/models"
)

func TestBackoff(t *testing.T) {
	tests := []struct {
		attempt  int
		expected time.Duration
	}{
		{1, 1 * time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 16 * time.Second},
		{6, 32 * time.Second},
		{7, 60 * time.Second}, // capped
		{10, 60 * time.Second},
	}

	for _, tt := range tests {
		got := Backoff(tt.attempt)
		if got != tt.expected {
			t.Errorf("Backoff(%d) = %v, want %v", tt.attempt, got, tt.expected)
		}
	}
}

// mockStore implements the Store interface for testing the delivery engine.
type mockStore struct {
	mu         sync.Mutex
	deliveries map[int64]*models.Delivery
	messages   map[string]*models.Message
	deadIDs    []int64
}

func newMockStore() *mockStore {
	return &mockStore{
		deliveries: make(map[int64]*models.Delivery),
		messages:   make(map[string]*models.Message),
	}
}

func (s *mockStore) GetPendingDeliveries(_ context.Context, limit int) ([]models.Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []models.Delivery
	for _, d := range s.deliveries {
		if (d.Status == models.DeliveryPending || d.Status == models.DeliveryRetrying) &&
			(d.NextRetryAt == nil || !d.NextRetryAt.After(time.Now())) {
			out = append(out, *d)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *mockStore) GetMessage(_ context.Context, id string) (*models.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m, ok := s.messages[id]; ok {
		return m, nil
	}
	return nil, fmt.Errorf("not found")
}

func (s *mockStore) UpdateDeliveryRetry(_ context.Context, id int64, attempts int, nextRetry time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.deliveries[id]; ok {
		d.Attempts = attempts
		d.Status = models.DeliveryRetrying
		d.NextRetryAt = &nextRetry
	}
	return nil
}

func (s *mockStore) MarkDeliveryDead(_ context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.deliveries[id]; ok {
		d.Status = models.DeliveryDead
		s.deadIDs = append(s.deadIDs, id)
	}
	return nil
}

func (s *mockStore) AckDelivery(_ context.Context, messageID, subscriberID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.deliveries {
		if d.MessageID == messageID && d.SubscriberID == subscriberID {
			d.Status = models.DeliveryDelivered
			now := time.Now()
			d.DeliveredAt = &now
		}
	}
	return nil
}

// mockSender tracks whether messages were sent.
type mockSender struct {
	online bool
	sent   int
}

func (s *mockSender) SendToSubscriber(_ string, _ *models.Message) bool {
	if s.online {
		s.sent++
		return true
	}
	return false
}

func TestProcessOne_DLQ(t *testing.T) {
	store := newMockStore()
	sender := &mockSender{online: true}

	now := time.Now()
	retryAt := now.Add(-time.Second) // already due

	store.messages["msg-1"] = &models.Message{
		ID:    "msg-1",
		Topic: "test",
	}
	store.deliveries[1] = &models.Delivery{
		ID:           1,
		MessageID:    "msg-1",
		SubscriberID: "sub-1",
		Status:       models.DeliveryRetrying,
		Attempts:     5,
		MaxAttempts:  5,
		NextRetryAt:  &retryAt,
	}

	e := NewEngine(store, sender, 5)

	// With 5 attempts already used, processOne should move to DLQ
	e.processOne(context.Background(), *store.deliveries[1])

	store.mu.Lock()
	defer store.mu.Unlock()

	if store.deliveries[1].Status != models.DeliveryDead {
		t.Fatalf("expected dead status, got %s", store.deliveries[1].Status)
	}
	if len(store.deadIDs) != 1 || store.deadIDs[0] != 1 {
		t.Fatalf("expected delivery 1 in dead list, got %v", store.deadIDs)
	}
	if sender.sent != 0 {
		t.Fatalf("expected no sends for DLQ, got %d", sender.sent)
	}
}

func TestProcessOne_OfflineDoesNotConsumeAttempt(t *testing.T) {
	store := newMockStore()
	sender := &mockSender{online: false}

	now := time.Now()
	retryAt := now.Add(-time.Second)

	store.messages["msg-1"] = &models.Message{
		ID:    "msg-1",
		Topic: "test",
	}
	store.deliveries[1] = &models.Delivery{
		ID:           1,
		MessageID:    "msg-1",
		SubscriberID: "sub-1",
		Status:       models.DeliveryPending,
		Attempts:     0,
		MaxAttempts:  5,
		NextRetryAt:  &retryAt,
	}

	e := NewEngine(store, sender, 5)
	e.processOne(context.Background(), *store.deliveries[1])

	store.mu.Lock()
	defer store.mu.Unlock()

	// Attempts should still be 0 — offline retries don't consume budget
	if store.deliveries[1].Attempts != 0 {
		t.Fatalf("expected 0 attempts (offline), got %d", store.deliveries[1].Attempts)
	}
}

func TestProcessOne_OnlineIncrementsAttempt(t *testing.T) {
	store := newMockStore()
	sender := &mockSender{online: true}

	now := time.Now()
	retryAt := now.Add(-time.Second)

	store.messages["msg-1"] = &models.Message{
		ID:    "msg-1",
		Topic: "test",
	}
	store.deliveries[1] = &models.Delivery{
		ID:           1,
		MessageID:    "msg-1",
		SubscriberID: "sub-1",
		Status:       models.DeliveryPending,
		Attempts:     2,
		MaxAttempts:  5,
		NextRetryAt:  &retryAt,
	}

	e := NewEngine(store, sender, 5)
	e.processOne(context.Background(), *store.deliveries[1])

	store.mu.Lock()
	defer store.mu.Unlock()

	if store.deliveries[1].Attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", store.deliveries[1].Attempts)
	}
	if sender.sent != 1 {
		t.Fatalf("expected 1 send, got %d", sender.sent)
	}
}

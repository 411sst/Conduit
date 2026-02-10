package delivery

import (
	"context"
	"log"
	"math"
	"time"

	"github.com/411sst/conduit/internal/models"
)

// Store is the subset of storage operations the delivery engine needs.
type Store interface {
	GetPendingDeliveries(ctx context.Context, limit int) ([]models.Delivery, error)
	GetMessage(ctx context.Context, id string) (*models.Message, error)
	UpdateDeliveryRetry(ctx context.Context, id int64, attempts int, nextRetry time.Time) error
	MarkDeliveryDead(ctx context.Context, id int64) error
	AckDelivery(ctx context.Context, messageID, subscriberID string) error
	// AllDeliveriesTerminal returns true when every delivery for a message
	// has reached a terminal state (delivered or dead). Used to promote the
	// parent message status to dead once all retries are exhausted.
	AllDeliveriesTerminal(ctx context.Context, messageID string) (bool, error)
	// UpdateMessageStatus sets the overall status of a message.
	UpdateMessageStatus(ctx context.Context, id string, status models.MessageStatus) error
}

// SubscriberSender pushes a message to a connected subscriber.
// Returns true if the subscriber was found and the message was queued.
type SubscriberSender interface {
	SendToSubscriber(subscriberID string, msg *models.Message) bool
}

// Engine polls for unacknowledged deliveries and retries them with
// exponential backoff. Deliveries that exhaust their retry budget are
// routed to the dead letter queue.
type Engine struct {
	store        Store
	sender       SubscriberSender
	maxAttempts  int
	pollInterval time.Duration
	batchSize    int
	done         chan struct{}
}

// NewEngine creates a delivery engine.
func NewEngine(store Store, sender SubscriberSender, maxAttempts int) *Engine {
	return &Engine{
		store:        store,
		sender:       sender,
		maxAttempts:  maxAttempts,
		pollInterval: time.Second,
		batchSize:    100,
		done:         make(chan struct{}),
	}
}

// Start launches the background retry loop.
func (e *Engine) Start() {
	go e.retryLoop()
	log.Printf("delivery engine started (max_attempts=%d, poll=%s)", e.maxAttempts, e.pollInterval)
}

// Stop signals the retry loop to exit.
func (e *Engine) Stop() {
	close(e.done)
}

// Ack records a successful delivery acknowledgment from a subscriber.
func (e *Engine) Ack(ctx context.Context, messageID, subscriberID string) error {
	return e.store.AckDelivery(ctx, messageID, subscriberID)
}

func (e *Engine) retryLoop() {
	ticker := time.NewTicker(e.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			e.processRetries()
		case <-e.done:
			return
		}
	}
}

func (e *Engine) processRetries() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	deliveries, err := e.store.GetPendingDeliveries(ctx, e.batchSize)
	if err != nil {
		log.Printf("delivery: fetch pending: %v", err)
		return
	}

	for _, d := range deliveries {
		e.processOne(ctx, d)
	}
}

func (e *Engine) processOne(ctx context.Context, d models.Delivery) {
	newAttempts := d.Attempts + 1

	if newAttempts > e.maxAttempts {
		if err := e.store.MarkDeliveryDead(ctx, d.ID); err != nil {
			log.Printf("delivery: mark dead %d: %v", d.ID, err)
		} else {
			log.Printf("delivery: message %s → subscriber %s moved to DLQ after %d attempts",
				d.MessageID, d.SubscriberID, d.Attempts)
			// Promote the parent message to dead once every delivery for it
			// has reached a terminal state (delivered or dead). Without this,
			// messages.status stays "pending" even after all retries are gone.
			if allDone, err := e.store.AllDeliveriesTerminal(ctx, d.MessageID); err != nil {
				log.Printf("delivery: check terminal for message %s: %v", d.MessageID, err)
			} else if allDone {
				if err := e.store.UpdateMessageStatus(ctx, d.MessageID, models.MessageDead); err != nil {
					log.Printf("delivery: promote message %s to dead: %v", d.MessageID, err)
				} else {
					log.Printf("delivery: message %s promoted to dead (all deliveries exhausted)", d.MessageID)
				}
			}
		}
		return
	}

	msg, err := e.store.GetMessage(ctx, d.MessageID)
	if err != nil {
		log.Printf("delivery: fetch message %s: %v", d.MessageID, err)
		return
	}

	// Attempt to deliver. If the subscriber is offline (not connected to
	// this node), reschedule without consuming an attempt — we only count
	// attempts where the message was actually pushed to the subscriber's
	// buffer and they failed to ACK.
	sent := e.sender.SendToSubscriber(d.SubscriberID, msg)

	if !sent {
		// Zombie guard: if the subscriber has been offline for more than 24h
		// the delivery will never succeed — move it to the DLQ rather than
		// rescheduling indefinitely.
		if time.Since(d.CreatedAt) > 24*time.Hour {
			if err := e.store.MarkDeliveryDead(ctx, d.ID); err != nil {
				log.Printf("delivery: mark zombie dead %d: %v", d.ID, err)
			} else {
				log.Printf("delivery: subscriber %s offline >24h, delivery %d moved to DLQ",
					d.SubscriberID, d.ID)
			}
			return
		}
		// Subscriber offline — reschedule with a short delay but do not
		// increment the attempt counter.
		nextRetry := time.Now().Add(5 * time.Second)
		if err := e.store.UpdateDeliveryRetry(ctx, d.ID, d.Attempts, nextRetry); err != nil {
			log.Printf("delivery: reschedule %d: %v", d.ID, err)
		}
		return
	}

	nextRetry := time.Now().Add(Backoff(newAttempts))
	if err := e.store.UpdateDeliveryRetry(ctx, d.ID, newAttempts, nextRetry); err != nil {
		log.Printf("delivery: update retry %d: %v", d.ID, err)
		return
	}

	log.Printf("delivery: retried message %s → subscriber %s (attempt %d)",
		d.MessageID, d.SubscriberID, newAttempts)
}

// Backoff returns the delay before the next retry attempt.
// 1s, 2s, 4s, 8s, 16s, capped at 60s.
func Backoff(attempt int) time.Duration {
	secs := math.Pow(2, float64(attempt-1))
	if secs > 60 {
		secs = 60
	}
	return time.Duration(secs * float64(time.Second))
}

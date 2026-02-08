package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/411sst/conduit/internal/models"
	_ "github.com/lib/pq"
)

// Store provides durable message persistence backed by Postgres.
// Messages are written as an append-only WAL log; deliveries track
// per-subscriber acknowledgment state.
type Store struct {
	db *sql.DB
}

// New opens a Postgres connection and verifies it.
func New(dsn string) (*Store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("storage: open: %w", err)
	}
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("storage: ping: %w", err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	return &Store{db: db}, nil
}

// Close shuts down the connection pool.
func (s *Store) Close() error {
	return s.db.Close()
}

// Migrate creates the schema if it does not exist.
func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, schema)
	return err
}

// ---------- Message WAL operations ----------

// SaveMessage atomically appends a message to the WAL log.
// The Postgres-assigned seq_id is written back to msg.SeqID.
func (s *Store) SaveMessage(ctx context.Context, msg *models.Message) error {
	payload, err := json.Marshal(msg.Payload)
	if err != nil {
		return fmt.Errorf("storage: marshal payload: %w", err)
	}
	return s.db.QueryRowContext(ctx,
		`INSERT INTO messages (id, topic, payload, status, published_at)
		 VALUES ($1, $2, $3, $4, $5)
		 RETURNING seq_id`,
		msg.ID, msg.Topic, payload, models.MessagePending, msg.PublishedAt,
	).Scan(&msg.SeqID)
}

// GetMessage fetches a single message by ID.
func (s *Store) GetMessage(ctx context.Context, id string) (*models.Message, error) {
	var (
		msg     models.Message
		payload []byte
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT id, seq_id, topic, payload, status, published_at
		 FROM messages WHERE id = $1`, id,
	).Scan(&msg.ID, &msg.SeqID, &msg.Topic, &payload, &msg.Status, &msg.PublishedAt)
	if err != nil {
		return nil, fmt.Errorf("storage: get message: %w", err)
	}
	if err := json.Unmarshal(payload, &msg.Payload); err != nil {
		return nil, fmt.Errorf("storage: unmarshal payload: %w", err)
	}
	return &msg, nil
}

// GetMessages returns messages matching the given filter.
func (s *Store) GetMessages(ctx context.Context, f models.MessageFilter) ([]models.Message, error) {
	query := `SELECT id, seq_id, topic, payload, status, published_at FROM messages WHERE 1=1`
	args := []any{}
	n := 0

	if f.Topic != "" {
		n++
		query += fmt.Sprintf(" AND topic = $%d", n)
		args = append(args, f.Topic)
	}
	if f.Status != "" {
		n++
		query += fmt.Sprintf(" AND status = $%d", n)
		args = append(args, f.Status)
	}
	if f.AfterSeqID > 0 {
		n++
		query += fmt.Sprintf(" AND seq_id > $%d", n)
		args = append(args, f.AfterSeqID)
	}

	query += " ORDER BY seq_id DESC"

	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	n++
	query += fmt.Sprintf(" LIMIT $%d", n)
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: list messages: %w", err)
	}
	defer rows.Close()

	var out []models.Message
	for rows.Next() {
		var (
			msg     models.Message
			payload []byte
		)
		if err := rows.Scan(&msg.ID, &msg.SeqID, &msg.Topic, &payload, &msg.Status, &msg.PublishedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(payload, &msg.Payload); err != nil {
			return nil, fmt.Errorf("storage: unmarshal payload: %w", err)
		}
		out = append(out, msg)
	}
	return out, rows.Err()
}

// UpdateMessageStatus sets the overall status of a message.
func (s *Store) UpdateMessageStatus(ctx context.Context, id string, status models.MessageStatus) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE messages SET status = $1 WHERE id = $2`, status, id)
	return err
}

// ---------- Delivery operations ----------

// CreateDeliveries inserts a delivery record for each subscriber.
// next_retry_at is set to initialDelay from now so the first retry fires
// only if the optimistic fan-out did not receive an ACK in time.
func (s *Store) CreateDeliveries(ctx context.Context, messageID string, subscriberIDs []string) error {
	if len(subscriberIDs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO deliveries (message_id, subscriber_id, status, attempts, max_attempts, next_retry_at)
		 VALUES ($1, $2, $3, 0, $4, $5)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	nextRetry := time.Now().Add(5 * time.Second)
	for _, subID := range subscriberIDs {
		if _, err := stmt.ExecContext(ctx, messageID, subID, models.DeliveryPending, 5, nextRetry); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// AckDelivery marks a delivery as successfully delivered.
// If all deliveries for the message are now in a terminal state (delivered
// or dead), the message status is promoted to "delivered" as well.
//
// The UPDATE and the remaining-count check run inside a single transaction
// so that a concurrent UpdateDeliveryRetry call cannot reset the delivery
// back to "retrying" between the two operations, which would cause the
// remaining count to be non-zero and the message status to stay "pending".
func (s *Store) AckDelivery(ctx context.Context, messageID, subscriberID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("storage: ack delivery begin tx: %w", err)
	}
	defer tx.Rollback()

	now := time.Now()
	res, err := tx.ExecContext(ctx,
		`UPDATE deliveries SET status = $1, delivered_at = $2, updated_at = $2
		 WHERE message_id = $3 AND subscriber_id = $4 AND status != $5`,
		models.DeliveryDelivered, now, messageID, subscriberID, models.DeliveryDelivered)
	if err != nil {
		return fmt.Errorf("storage: ack delivery: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		// Already delivered or delivery record not found — nothing to do.
		return tx.Commit()
	}

	// Check if all deliveries for this message have reached a terminal state
	// (delivered or dead). Count only non-terminal deliveries.
	var remaining int
	err = tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM deliveries
		 WHERE message_id = $1 AND status NOT IN ($2, $3)`,
		messageID, models.DeliveryDelivered, models.DeliveryDead,
	).Scan(&remaining)
	if err != nil {
		return err
	}
	if remaining == 0 {
		if _, err := tx.ExecContext(ctx,
			`UPDATE messages SET status = $1 WHERE id = $2`,
			models.MessageDelivered, messageID,
		); err != nil {
			return fmt.Errorf("storage: promote message status: %w", err)
		}
	}
	return tx.Commit()
}

// GetPendingDeliveries returns deliveries that are due for retry.
func (s *Store) GetPendingDeliveries(ctx context.Context, limit int) ([]models.Delivery, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, message_id, subscriber_id, status, attempts, max_attempts, next_retry_at, created_at, updated_at
		 FROM deliveries
		 WHERE status IN ($1, $2) AND next_retry_at <= $3
		 ORDER BY next_retry_at ASC
		 LIMIT $4`,
		models.DeliveryPending, models.DeliveryRetrying, time.Now(), limit)
	if err != nil {
		return nil, fmt.Errorf("storage: get pending: %w", err)
	}
	defer rows.Close()

	var out []models.Delivery
	for rows.Next() {
		var d models.Delivery
		if err := rows.Scan(&d.ID, &d.MessageID, &d.SubscriberID, &d.Status,
			&d.Attempts, &d.MaxAttempts, &d.NextRetryAt, &d.CreatedAt, &d.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// UpdateDeliveryRetry increments the attempt counter and schedules the next retry.
// It will not overwrite deliveries that have already reached a terminal state
// (delivered or dead) — this prevents a race where the delivery engine resets
// a just-ACKed delivery back to "retrying" before AckDelivery's remaining-count
// check runs, causing the message status to stay "pending" indefinitely.
func (s *Store) UpdateDeliveryRetry(ctx context.Context, id int64, attempts int, nextRetry time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deliveries SET status = $1, attempts = $2, next_retry_at = $3, updated_at = $4
		 WHERE id = $5 AND status NOT IN ($6, $7)`,
		models.DeliveryRetrying, attempts, nextRetry, time.Now(), id,
		models.DeliveryDelivered, models.DeliveryDead)
	return err
}

// MarkDeliveryDead moves a delivery to the dead letter queue.
func (s *Store) MarkDeliveryDead(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deliveries SET status = $1, updated_at = $2 WHERE id = $3`,
		models.DeliveryDead, time.Now(), id)
	return err
}

// AllDeliveriesTerminal returns true when every delivery for the given message
// has reached a terminal state (delivered or dead). A count of zero non-terminal
// rows means the parent message can be promoted to its final status.
func (s *Store) AllDeliveriesTerminal(ctx context.Context, messageID string) (bool, error) {
	var remaining int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM deliveries
		 WHERE message_id = $1 AND status NOT IN ($2, $3)`,
		messageID, models.DeliveryDelivered, models.DeliveryDead,
	).Scan(&remaining)
	if err != nil {
		return false, fmt.Errorf("storage: all deliveries terminal: %w", err)
	}
	return remaining == 0, nil
}

// GetDeadLetters returns dead-lettered deliveries joined with message data.
func (s *Store) GetDeadLetters(ctx context.Context, topic string, limit int) ([]models.DeadLetter, error) {
	query := `SELECT d.id, d.message_id, d.subscriber_id, d.status, d.attempts, d.max_attempts,
	                 d.next_retry_at, d.delivered_at, d.created_at, d.updated_at,
	                 m.topic, m.payload, m.published_at
	          FROM deliveries d
	          JOIN messages m ON m.id = d.message_id
	          WHERE d.status = $1`
	args := []any{models.DeliveryDead}
	n := 1

	if topic != "" {
		n++
		query += fmt.Sprintf(" AND m.topic = $%d", n)
		args = append(args, topic)
	}

	if limit <= 0 {
		limit = 100
	}
	n++
	query += fmt.Sprintf(" ORDER BY d.updated_at DESC LIMIT $%d", n)
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: get dead letters: %w", err)
	}
	defer rows.Close()

	var out []models.DeadLetter
	for rows.Next() {
		var (
			dl      models.DeadLetter
			payload []byte
		)
		if err := rows.Scan(
			&dl.ID, &dl.MessageID, &dl.SubscriberID, &dl.Status,
			&dl.Attempts, &dl.MaxAttempts, &dl.NextRetryAt, &dl.DeliveredAt,
			&dl.CreatedAt, &dl.UpdatedAt,
			&dl.Topic, &payload, &dl.PublishedAt,
		); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(payload, &dl.Payload); err != nil {
			return nil, fmt.Errorf("storage: unmarshal payload: %w", err)
		}
		out = append(out, dl)
	}
	return out, rows.Err()
}

// RetryDeadLetter resets a dead-lettered delivery so the retry engine picks it up again.
func (s *Store) RetryDeadLetter(ctx context.Context, deliveryID int64) error {
	now := time.Now()
	res, err := s.db.ExecContext(ctx,
		`UPDATE deliveries SET status = $1, attempts = 0, next_retry_at = $2, updated_at = $2
		 WHERE id = $3 AND status = $4`,
		models.DeliveryPending, now, deliveryID, models.DeliveryDead)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("delivery %d not found or not dead", deliveryID)
	}

	// Also reset the parent message status back to pending.
	// Accept both 'dead' (normal path after Bug 1 fix) and 'pending' (edge
	// case where the message was never promoted) so the retry always works.
	_, err = s.db.ExecContext(ctx,
		`UPDATE messages SET status = $1
		 WHERE id = (SELECT message_id FROM deliveries WHERE id = $2)
		   AND status IN ($3, $4)`,
		models.MessagePending, deliveryID, models.MessageDead, models.MessagePending)
	return err
}

// DeleteMessage removes a message from the WAL. Used as compensation when
// CreateDeliveries fails so we don't leave orphaned WAL entries.
func (s *Store) DeleteMessage(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM messages WHERE id = $1`, id)
	return err
}

// DeleteOldMessages removes messages (and their deliveries via CASCADE) that
// were published before the given cutoff. Returns the number of rows deleted.
func (s *Store) DeleteOldMessages(ctx context.Context, olderThan time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM messages WHERE published_at < $1`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("storage: delete old messages: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// ---------- Topic persistence ----------

// SaveTopic persists a topic name so it survives restarts.
// Uses ON CONFLICT DO NOTHING so it is safe to call on every CreateTopic.
func (s *Store) SaveTopic(ctx context.Context, name string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO topics (name) VALUES ($1) ON CONFLICT DO NOTHING`, name)
	return err
}

// LoadTopics returns all persisted topic names ordered by creation time.
func (s *Store) LoadTopics(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name FROM topics ORDER BY created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("storage: load topics: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// DeleteTopicRecord removes a topic from the persistent store.
func (s *Store) DeleteTopicRecord(ctx context.Context, name string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM topics WHERE name = $1`, name)
	return err
}

// DeliveryStats returns aggregate counts for the stats endpoint.
func (s *Store) DeliveryStats(ctx context.Context) (delivered, dead int64, err error) {
	err = s.db.QueryRowContext(ctx,
		`SELECT
			COALESCE(SUM(CASE WHEN status = $1 THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = $2 THEN 1 ELSE 0 END), 0)
		 FROM deliveries`,
		models.DeliveryDelivered, models.DeliveryDead,
	).Scan(&delivered, &dead)
	return
}

// DB exposes the underlying sql.DB for health checks.
func (s *Store) DB() *sql.DB {
	return s.db
}

// ---------- Schema ----------

const schema = `
CREATE TABLE IF NOT EXISTS topics (
	name       VARCHAR(255) PRIMARY KEY,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS messages (
	id          UUID PRIMARY KEY,
	seq_id      BIGSERIAL,
	topic       VARCHAR(255) NOT NULL,
	payload     JSONB NOT NULL,
	status      VARCHAR(20) NOT NULL DEFAULT 'pending',
	published_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_messages_topic_seq ON messages (topic, seq_id);
CREATE INDEX IF NOT EXISTS idx_messages_status ON messages (status);

CREATE TABLE IF NOT EXISTS deliveries (
	id             BIGSERIAL PRIMARY KEY,
	message_id     UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
	subscriber_id  VARCHAR(255) NOT NULL,
	status         VARCHAR(20) NOT NULL DEFAULT 'pending',
	attempts       INT NOT NULL DEFAULT 0,
	max_attempts   INT NOT NULL DEFAULT 5,
	next_retry_at  TIMESTAMPTZ,
	delivered_at   TIMESTAMPTZ,
	created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_deliveries_pending ON deliveries (status, next_retry_at)
	WHERE status IN ('pending', 'retrying');
CREATE INDEX IF NOT EXISTS idx_deliveries_message ON deliveries (message_id);
CREATE INDEX IF NOT EXISTS idx_deliveries_subscriber ON deliveries (subscriber_id);
`

package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ DB *pgxpool.Pool }
type Message struct {
	ID          string    `json:"id"`
	Channel     string    `json:"channel"`
	Recipient   string    `json:"recipient"`
	Subject     *string   `json:"subject,omitempty"`
	Body        string    `json:"body,omitempty"`
	Status      string    `json:"status"`
	Attempts    int       `json:"attempts"`
	MaxAttempts int       `json:"max_attempts"`
	LastError   *string   `json:"last_error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
type Event struct {
	EventType string    `json:"event_type"`
	Detail    *string   `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

func New(ctx context.Context, url string) (*Store, error) {
	p, e := pgxpool.New(ctx, url)
	if e != nil {
		return nil, e
	}
	if e = p.Ping(ctx); e != nil {
		p.Close()
		return nil, e
	}
	return &Store{p}, nil
}
func (s *Store) Close() { s.DB.Close() }
func (s *Store) CreateMessage(ctx context.Context, key, channel, recipient string, subject *string, body string) (Message, bool, error) {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return Message{}, false, e
	}
	defer tx.Rollback(ctx)
	var m Message
	e = tx.QueryRow(ctx, `INSERT INTO messages(idempotency_key,channel,recipient,subject,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(idempotency_key) DO NOTHING RETURNING id,channel,recipient,subject,body,status,attempts,max_attempts,created_at,updated_at`, key, channel, recipient, subject, body).Scan(&m.ID, &m.Channel, &m.Recipient, &m.Subject, &m.Body, &m.Status, &m.Attempts, &m.MaxAttempts, &m.CreatedAt, &m.UpdatedAt)
	if errors.Is(e, pgx.ErrNoRows) {
		e = tx.QueryRow(ctx, `SELECT id,channel,recipient,subject,body,status,attempts,max_attempts,created_at,updated_at FROM messages WHERE idempotency_key=$1`, key).Scan(&m.ID, &m.Channel, &m.Recipient, &m.Subject, &m.Body, &m.Status, &m.Attempts, &m.MaxAttempts, &m.CreatedAt, &m.UpdatedAt)
		if e != nil {
			return Message{}, false, e
		}
		return m, false, nil
	}
	if e != nil {
		return Message{}, false, e
	}
	if _, e = tx.Exec(ctx, `INSERT INTO outbox(message_id) VALUES($1)`, m.ID); e != nil {
		return Message{}, false, e
	}
	if _, e = tx.Exec(ctx, `INSERT INTO delivery_events(message_id,event_type,detail) VALUES($1,'queued','Accepted by gateway')`, m.ID); e != nil {
		return Message{}, false, e
	}
	if e = tx.Commit(ctx); e != nil {
		return Message{}, false, e
	}
	return m, true, nil
}
func (s *Store) GetMessage(ctx context.Context, id string) (Message, error) {
	var m Message
	e := s.DB.QueryRow(ctx, `SELECT id,channel,recipient,subject,body,status,attempts,max_attempts,last_error,created_at,updated_at FROM messages WHERE id=$1`, id).Scan(&m.ID, &m.Channel, &m.Recipient, &m.Subject, &m.Body, &m.Status, &m.Attempts, &m.MaxAttempts, &m.LastError, &m.CreatedAt, &m.UpdatedAt)
	return m, e
}
func (s *Store) Events(ctx context.Context, id string) ([]Event, error) {
	rows, e := s.DB.Query(ctx, `SELECT event_type,detail,created_at FROM delivery_events WHERE message_id=$1 ORDER BY created_at`, id)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		var v Event
		if e = rows.Scan(&v.EventType, &v.Detail, &v.CreatedAt); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

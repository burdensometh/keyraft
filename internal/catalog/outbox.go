package catalog

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

func Enqueue(ctx context.Context, tx pgx.Tx, e domain.Envelope) error {
	body, err := domain.EncodeEvent(e)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO keyraft_outbox(first_sequence,last_sequence,body) VALUES($1,$2,$3)", e.First, e.Last, body)
	return err
}

type Pending struct {
	First int64
	Last  int64
	Body  []byte
}

func Next(ctx context.Context, q physical.Queryer) (Pending, bool, error) {
	var p Pending
	err := q.QueryRow(ctx, `SELECT first_sequence,last_sequence,body FROM keyraft_outbox WHERE published_at IS NULL ORDER BY first_sequence LIMIT 1`).
		Scan(&p.First, &p.Last, &p.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return Pending{}, false, nil
	}
	return p, err == nil, err
}

func MarkPublished(ctx context.Context, q physical.Queryer, seq int64) error {
	_, err := q.Exec(ctx, "UPDATE keyraft_outbox SET published_at=clock_timestamp() WHERE first_sequence=$1 AND published_at IS NULL", seq)
	return err
}

type Backlog struct {
	Waiting           int64      `json:"waiting"`
	First             *int64     `json:"first_waiting"`
	LatestPublished   *int64     `json:"latest_published"`
	OldestPublishedAt *time.Time `json:"oldest_published_at"`
}

func (s Store) Backlog(ctx context.Context) (Backlog, error) {
	var b Backlog
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE published_at IS NULL),
 min(first_sequence) FILTER (WHERE published_at IS NULL),
 max(last_sequence) FILTER (WHERE published_at IS NOT NULL),
 min(published_at) FROM keyraft_outbox`).Scan(&b.Waiting, &b.First, &b.LatestPublished, &b.OldestPublishedAt)
	return b, err
}

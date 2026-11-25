package catalog

import (
	"context"
	"time"
)

type TransactionRange struct {
	FirstSequence *int64 `json:"first_sequence"`
	LastSequence  *int64 `json:"last_sequence"`
	Batches       int64  `json:"batches"`
}

type PublicationSummary struct {
	Pending                   TransactionRange `json:"pending"`
	Confirmed                 TransactionRange `json:"confirmed"`
	LatestConfirmation        *time.Time       `json:"latest_confirmation"`
	ProjectionSequence        *int64           `json:"projection_sequence"`
	ConfirmedBeyondProjection *int64           `json:"confirmed_beyond_projection"`
}

func (s Store) Publication(ctx context.Context, projection *int64) (PublicationSummary, error) {
	var out PublicationSummary
	out.ProjectionSequence = projection
	err := s.Pool.QueryRow(ctx, `SELECT
 min(first_sequence) FILTER (WHERE published_at IS NULL),
 max(last_sequence) FILTER (WHERE published_at IS NULL),
 count(*) FILTER (WHERE published_at IS NULL),
 min(first_sequence) FILTER (WHERE published_at IS NOT NULL),
 max(last_sequence) FILTER (WHERE published_at IS NOT NULL),
 count(*) FILTER (WHERE published_at IS NOT NULL),
 max(published_at),
 CASE WHEN $1::bigint IS NULL THEN NULL ELSE count(*) FILTER (
  WHERE published_at IS NOT NULL AND last_sequence>$1::bigint
 ) END FROM keyraft_outbox`, projection).Scan(
		&out.Pending.FirstSequence, &out.Pending.LastSequence, &out.Pending.Batches,
		&out.Confirmed.FirstSequence, &out.Confirmed.LastSequence, &out.Confirmed.Batches,
		&out.LatestConfirmation, &out.ConfirmedBeyondProjection,
	)
	return out, err
}

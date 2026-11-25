package physical

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"keyraft/internal/domain"
)

type Progress struct {
	Sequence  int64     `json:"sequence"`
	Batches   int64     `json:"batches"`
	ChangedAt time.Time `json:"changed_at"`
}

func Checkpoint(ctx context.Context, q Queryer) (Progress, error) {
	var p Progress
	err := q.QueryRow(ctx, "SELECT applied,applied_batches,changed_at FROM keyraft_progress WHERE singleton").
		Scan(&p.Sequence, &p.Batches, &p.ChangedAt)
	return p, err
}

var ErrGap = errors.New("projection received a sequence gap")

func (s Store) Apply(ctx context.Context, env domain.Envelope, body []byte) (bool, error) {
	digest := sha256.Sum256(body)
	tx, err := s.B.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var applied int64
	if err := tx.QueryRow(ctx, "SELECT applied FROM keyraft_progress WHERE singleton FOR UPDATE").Scan(&applied); err != nil {
		return false, err
	}
	if env.Last <= applied {
		var actual []byte
		if err := tx.QueryRow(ctx, "SELECT fingerprint FROM keyraft_inbox WHERE first_sequence=$1 AND last_sequence=$2", env.First, env.Last).Scan(&actual); err != nil {
			return false, fmt.Errorf("missing projection receipt: %w", err)
		}
		if !bytes.Equal(actual, digest[:]) {
			return false, errors.New("projection replay changed committed envelope")
		}
		return false, tx.Commit(ctx)
	}
	if env.First != applied+1 {
		return false, fmt.Errorf("%w: next %d, envelope starts %d", ErrGap, applied+1, env.First)
	}
	for _, evt := range env.Events {
		for _, placement := range evt.Targets {
			if err := putVersion(ctx, tx, placement, evt.Version); err != nil {
				return false, fmt.Errorf("write projected key %d to placement %d: %w", evt.Version.Key, placement.ID, err)
			}
		}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO keyraft_inbox(first_sequence,last_sequence,fingerprint) VALUES($1,$2,$3)", env.First, env.Last, digest[:]); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, "UPDATE keyraft_progress SET applied=$1,applied_batches=applied_batches+1,changed_at=clock_timestamp() WHERE singleton", env.Last); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

package registry

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

// MirrorDrainer replays versions owed to the original home of a cut-over
// migration from the catalog backlog onto the physical placement, in commit
// sequence order. While the old home refuses writes the backlog simply grows;
// rollback stays blocked until the backlog is empty again.
type MirrorDrainer struct {
	Service  Service
	Interval time.Duration
	Batch    int
	Log      *slog.Logger
}

func (d MirrorDrainer) Run(ctx context.Context) error {
	if d.Interval <= 0 || d.Batch < 1 || d.Batch > domain.MaxPage {
		return fmt.Errorf("invalid mirror drainer limits")
	}
	delay := d.Interval
	for ctx.Err() == nil {
		applied, err := d.Drain(ctx, d.Batch)
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return nil
			}
			d.Log.Warn("old home mirror replay waiting", "error", err, "delay", delay)
			if !pause(ctx, delay) {
				return nil
			}
			delay = min(delay*2, 3*time.Second)
		case applied == d.Batch:
			delay = d.Interval
		default:
			delay = d.Interval
			if !pause(ctx, d.Interval) {
				return nil
			}
		}
	}
	return nil
}

// Drain applies up to limit pending mirror versions to their placements in
// commit order and removes them from the backlog in the same transaction.
func (d MirrorDrainer) Drain(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > domain.MaxPage {
		return 0, fmt.Errorf("invalid mirror drain batch size")
	}
	tx, err := d.Service.Catalog.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := catalog.NextMirror(ctx, tx, limit)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	months := make(map[string]bool)
	sequences := make([]int64, 0, len(rows))
	for _, row := range rows {
		if row.Placement.Legacy {
			month := row.Version.Recorded.UTC().Format("200601")
			if !months[month] {
				if err := physical.PrepareBucket(ctx, tx, row.Version.Recorded); err != nil {
					return 0, err
				}
				months[month] = true
			}
		}
		if err := physical.Put(ctx, tx, row.Placement, []domain.Version{row.Version}); err != nil {
			return 0, fmt.Errorf("replay mirrored key %d to placement %d: %w", row.Version.Key, row.Placement.ID, err)
		}
		sequences = append(sequences, row.Version.Sequence)
	}
	if err := catalog.DeleteMirror(ctx, tx, sequences); err != nil {
		return 0, err
	}
	return len(rows), tx.Commit(ctx)
}

func pause(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

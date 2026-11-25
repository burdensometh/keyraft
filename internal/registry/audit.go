package registry

import (
	"context"
	"sort"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

type Difference struct {
	Key      int64           `json:"key"`
	Owner    int64           `json:"placement"`
	Expected *domain.Version `json:"catalog,omitempty"`
	Observed *domain.Version `json:"physical,omitempty"`
}

type Audit struct {
	View        domain.View  `json:"view"`
	Compared    int          `json:"compared"`
	Differences []Difference `json:"differences"`
	After       *int64       `json:"after"`
}

func (s Service) Audit(ctx context.Context, id string, after int64, limit int) (Audit, error) {
	if !validViewID(id) || after < domain.BeforeFirst || limit < 1 || limit > domain.MaxPage {
		return Audit{}, domain.NewFault("invalid", "invalid audit cursor, view or page size")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return Audit{}, err
	}
	defer tx.Rollback(ctx)
	if _, err := catalog.GetState(ctx, tx, false); err != nil {
		return Audit{}, err
	}
	view, err := catalog.LoadView(ctx, tx, id, false)
	if err != nil {
		return Audit{}, err
	}
	if after != domain.BeforeFirst && !view.Span.Contains(after) {
		return Audit{}, domain.NewFault("invalid", "audit cursor outside pinned view")
	}
	report := Audit{View: view, Differences: make([]Difference, 0)}
	var last int64
	for _, part := range view.Parts {
		if part.Span.End <= after+1 {
			continue
		}
		cap := limit + 1 - report.Compared
		expected, err := catalog.Visible(ctx, tx, part.Span, after, view.AsOf, cap)
		if err != nil {
			return Audit{}, err
		}
		rows, err := physical.Select(ctx, s.reader(tx, part.Owner), physical.Selection{
			Part: part, After: after, AsOf: view.AsOf, Limit: cap, IncludeDeleted: true,
		})
		if err != nil {
			return Audit{}, err
		}
		for _, entry := range compare(part.Owner.ID, expected, rows) {
			if report.Compared == limit {
				report.After = &last
				return report, tx.Commit(ctx)
			}
			if entry.Expected == nil || entry.Observed == nil || !entry.Expected.Same(*entry.Observed) {
				report.Differences = append(report.Differences, entry)
			}
			last = entry.Key
			report.Compared++
		}
	}
	return report, tx.Commit(ctx)
}

func compare(owner int64, expected, observed []domain.Version) []Difference {
	values := make(map[int64]Difference, len(expected)+len(observed))
	for i := range expected {
		v := &expected[i]
		values[v.Key] = Difference{Key: v.Key, Owner: owner, Expected: v}
	}
	for i := range observed {
		v := &observed[i]
		entry := values[v.Key]
		entry.Key = v.Key
		entry.Owner = owner
		entry.Observed = v
		values[v.Key] = entry
	}
	out := make([]Difference, 0, len(values))
	for _, v := range values {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

type Statistics struct {
	Committed     int64              `json:"committed"`
	Route         domain.Route       `json:"route"`
	Move          *domain.Move       `json:"active_move,omitempty"`
	Projection    *physical.Progress `json:"projection,omitempty"`
	ProjectionLag *int64             `json:"projection_lag,omitempty"`
	Backlog       catalog.Backlog    `json:"outbox"`
}

func (s Service) Status(ctx context.Context) (Statistics, error) {
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return Statistics{}, err
	}
	defer tx.Rollback(ctx)
	state, err := catalog.GetState(ctx, tx, false)
	if err != nil {
		return Statistics{}, err
	}
	move, err := catalog.ActiveMove(ctx, tx)
	if err != nil {
		return Statistics{}, err
	}
	stats := Statistics{Committed: state.Committed, Route: state.Route, Move: move}
	if progress, err := physical.Checkpoint(ctx, s.Physical.B); err == nil {
		lag := max(state.Committed-progress.Sequence, 0)
		stats.Projection = &progress
		stats.ProjectionLag = &lag
	} else if ctx.Err() != nil {
		return Statistics{}, ctx.Err()
	}
	if err := tx.Commit(ctx); err != nil {
		return Statistics{}, err
	}
	stats.Backlog, err = s.Catalog.Backlog(ctx)
	return stats, err
}

type PhysicalPiece struct {
	Part    domain.Slice      `json:"part"`
	Buckets []physical.Bucket `json:"buckets"`
}

func (s Service) Location(ctx context.Context, span domain.Span) ([]PhysicalPiece, error) {
	if !span.Valid() {
		return nil, domain.NewFault("invalid", "invalid range")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	state, err := catalog.GetState(ctx, tx, false)
	if err != nil {
		return nil, err
	}
	parts := state.Route.Within(span)
	pieces := make([]PhysicalPiece, 0, len(parts))
	for _, p := range parts {
		buckets, err := physical.Inspect(ctx, s.reader(tx, p.Owner), p.Owner, p.Span)
		if err != nil {
			return nil, err
		}
		pieces = append(pieces, PhysicalPiece{Part: p, Buckets: buckets})
	}
	return pieces, tx.Commit(ctx)
}

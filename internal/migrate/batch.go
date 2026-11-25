package migrate

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

func (s Service) q(a pgx.Tx, p domain.Placement) physical.Queryer {
	if p.Site == domain.SiteA {
		return a
	}
	return s.Physical.B
}

func validLimit(limit int) error {
	if limit < 1 || limit > domain.MaxPage {
		return domain.NewFault("invalid", "batch size outside allowed bounds")
	}
	return nil
}

func (s Service) Copy(ctx context.Context, id int64, limit int) (domain.Move, error) {
	if err := validLimit(limit); err != nil {
		return domain.Move{}, err
	}
	p, err := s.lock(ctx, id)
	if err != nil {
		return domain.Move{}, err
	}
	defer p.tx.Rollback(ctx)
	m := &p.move
	if m.Phase == domain.Copied || m.Phase == domain.Verified || m.Phase == domain.Cutover {
		return *m, p.tx.Commit(ctx)
	}
	if m.Phase != domain.Copying {
		return domain.Move{}, domain.NewFault("phase_conflict", "migration no longer accepts copy batches")
	}
	if m.Source.Site == domain.SiteB {
		if err := s.needProjection(ctx, m.Fence); err != nil {
			return domain.Move{}, err
		}
	}
	rows, err := physical.Select(ctx, s.q(p.tx, m.Source), physical.Selection{
		Part: domain.Slice{Span: m.Span, Owner: m.Source}, After: m.Cursor, AsOf: m.Fence, Limit: limit, IncludeDeleted: true,
	})
	if err != nil {
		return domain.Move{}, fmt.Errorf("read copy source: %w", err)
	}
	if len(rows) > 0 {
		if err := s.applyCopy(ctx, p.tx, m.Target, rows); err != nil {
			return domain.Move{}, err
		}
		m.Cursor = rows[len(rows)-1].Key
		m.CopiedRows += int64(len(rows))
	}
	if len(rows) < limit {
		m.Phase = domain.Copied
	}
	return p.commit(ctx)
}

func (s Service) applyCopy(ctx context.Context, a pgx.Tx, target domain.Placement, rows []domain.Version) error {
	if target.Site == domain.SiteA {
		return physical.Put(ctx, a, target, rows)
	}
	tx, err := s.Physical.B.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := physical.Put(ctx, tx, target, rows); err != nil {
		return fmt.Errorf("copy destination: %w", err)
	}
	return tx.Commit(ctx)
}

type Verification struct {
	Move     domain.Move `json:"move"`
	Compared int         `json:"compared"`
}

func (s Service) Verify(ctx context.Context, id int64, limit int) (Verification, error) {
	if err := validLimit(limit); err != nil {
		return Verification{}, err
	}
	p, err := s.lock(ctx, id)
	if err != nil {
		return Verification{}, err
	}
	defer p.tx.Rollback(ctx)
	m := &p.move
	if m.Phase == domain.Verified || m.Phase == domain.Cutover {
		return Verification{Move: *m}, p.tx.Commit(ctx)
	}
	if m.Phase != domain.Copied {
		return Verification{}, domain.NewFault("phase_conflict", "finish copying before verifying")
	}
	expected, err := catalog.Visible(ctx, p.tx, m.Span, m.CheckCursor, m.Fence, limit)
	if err != nil {
		return Verification{}, err
	}
	for _, placement := range []domain.Placement{m.Source, m.Target} {
		rows, err := physical.Select(ctx, s.q(p.tx, placement), physical.Selection{
			Part: domain.Slice{Span: m.Span, Owner: placement}, After: m.CheckCursor, AsOf: m.Fence, Limit: limit, IncludeDeleted: true,
		})
		if err != nil {
			return Verification{}, err
		}
		if err := match(expected, rows, placement.ID); err != nil {
			return Verification{}, err
		}
	}
	if len(expected) > 0 {
		m.CheckCursor = expected[len(expected)-1].Key
		m.CheckedRows += int64(len(expected))
	}
	if len(expected) < limit {
		m.Phase = domain.Verified
	}
	result, err := p.commit(ctx)
	return Verification{Move: result, Compared: len(expected)}, err
}

func match(expected, observed []domain.Version, placement int64) error {
	size := min(len(expected), len(observed))
	for i := 0; i < size; i++ {
		if !expected[i].Same(observed[i]) {
			return domain.NewFault("copy_mismatch", fmt.Sprintf("placement %d expected key %d at sequence %d, saw key %d at sequence %d",
				placement, expected[i].Key, expected[i].Sequence, observed[i].Key, observed[i].Sequence))
		}
	}
	if len(expected) > size {
		return domain.NewFault("copy_mismatch", fmt.Sprintf("placement %d missing key %d", placement, expected[size].Key))
	}
	if len(observed) > size {
		return domain.NewFault("copy_mismatch", fmt.Sprintf("placement %d contains unexpected key %d", placement, observed[size].Key))
	}
	return nil
}

type Cleanup struct {
	Move    domain.Move      `json:"move"`
	Retired domain.Placement `json:"retired"`
	Pins    int64            `json:"pinned_views"`
}

func (s Service) Cleanup(ctx context.Context, id int64, limit int) (Cleanup, error) {
	if err := validLimit(limit); err != nil {
		return Cleanup{}, err
	}
	p, err := s.lock(ctx, id)
	if err != nil {
		return Cleanup{}, err
	}
	defer p.tx.Rollback(ctx)
	m := &p.move
	retired, ok := m.RetiredPlacement()
	if !ok {
		return Cleanup{}, domain.NewFault("phase_conflict", "placement is still serving current traffic")
	}
	if m.Cleaned {
		return Cleanup{Move: *m, Retired: retired}, p.tx.Commit(ctx)
	}
	for _, part := range p.state.Route.Within(m.Span) {
		if part.Owner.ID == retired.ID {
			return Cleanup{}, domain.NewFault("route_conflict", "retired placement still owns part of the migration range")
		}
	}
	pins, err := catalog.CountViews(ctx, p.tx, m.Span, retired.ID)
	if err != nil {
		return Cleanup{}, err
	}
	if pins != 0 {
		return Cleanup{Move: *m, Retired: retired, Pins: pins}, p.tx.Commit(ctx)
	}
	if retired.Site == domain.SiteB {
		if err := s.needProjection(ctx, m.RetireFence); err != nil {
			return Cleanup{}, err
		}
	}
	if err := s.remove(ctx, p.tx, m, retired, limit); err != nil {
		return Cleanup{}, err
	}
	updated, err := p.commit(ctx)
	return Cleanup{Move: updated, Retired: retired}, err
}

func (s Service) remove(ctx context.Context, a pgx.Tx, m *domain.Move, p domain.Placement, limit int) error {
	tx := a
	if p.Site == domain.SiteB {
		remote, err := s.Physical.B.Begin(ctx)
		if err != nil {
			return err
		}
		defer remote.Rollback(ctx)
		tx = remote
	}
	var result physical.Removal
	var found bool
	var err error
	if p.Site == domain.SiteB {
		result, found, err = physical.ReplayRemoval(ctx, tx, m.ID, m.CleanupCursor)
		if err != nil {
			return err
		}
	}
	if !found {
		result, err = physical.Remove(ctx, tx, p, m.Span, m.CleanupCursor, limit)
	}
	if err != nil {
		return err
	}
	if result.Done && !p.Legacy && p.Span == m.Span {
		if err := physical.DropEmptyRange(ctx, tx, p); err != nil {
			return err
		}
		m.PlacementDropped = true
	}
	if p.Site == domain.SiteB {
		if !found {
			if err := physical.RecordRemoval(ctx, tx, m.ID, m.CleanupCursor, result); err != nil {
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	m.Cleaned = result.Done
	m.CleanupCursor = result.LastKey
	m.RemovedRows += result.Rows
	return nil
}

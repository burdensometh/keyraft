package migrate

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

type Service struct {
	Catalog  catalog.Store
	Physical physical.Store
}

type Plan struct {
	Span          domain.Span `json:"span"`
	Destination   domain.Site `json:"destination"`
	ExpectedRoute int64       `json:"expected_route,omitempty"`
}

func (s Service) Start(ctx context.Context, req Plan) (domain.Move, error) {
	if !req.Span.Valid() || !req.Destination.Valid() || req.ExpectedRoute < 0 {
		return domain.Move{}, domain.NewFault("invalid", "invalid migration range or destination")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return domain.Move{}, err
	}
	defer tx.Rollback(ctx)
	state, err := catalog.GetState(ctx, tx, true)
	if err != nil {
		return domain.Move{}, err
	}
	if req.ExpectedRoute != 0 && req.ExpectedRoute != state.Route.Revision {
		return domain.Move{}, domain.NewFault("route_conflict", "route changed before migration was started")
	}
	active, err := catalog.ActiveMove(ctx, tx)
	if err != nil {
		return domain.Move{}, err
	}
	if active != nil {
		return domain.Move{}, domain.NewFault("migration_active", "finish or revert the active migration first")
	}
	source, ok := state.Route.OwnerOf(req.Span)
	if !ok {
		return domain.Move{}, domain.NewFault("route_conflict", "migration must fit one current owner")
	}
	if source.Site == req.Destination {
		return domain.Move{}, domain.NewFault("invalid", "destination must be across the database boundary")
	}
	id, err := catalog.Allocate(ctx, tx)
	if err != nil {
		return domain.Move{}, err
	}
	target := domain.Placement{ID: id, Site: req.Destination, Span: req.Span}
	if _, err := state.Route.Replace(req.Span, source, target); err != nil {
		return domain.Move{}, err
	}
	now, err := catalog.Now(ctx, tx)
	if err != nil {
		return domain.Move{}, err
	}
	start := time.UnixMicro(now).UTC()
	move := domain.Move{ID: id, Span: req.Span, Source: source, Target: target, Phase: domain.Copying, Fence: state.Committed,
		Cursor: req.Span.Start - 1, CheckCursor: req.Span.Start - 1, CleanupCursor: req.Span.Start - 1, CreatedAt: start, ChangedAt: start}
	if err := s.Physical.PreparePlacement(ctx, tx, target); err != nil {
		return domain.Move{}, fmt.Errorf("prepare destination: %w", err)
	}
	if err := catalog.InsertMove(ctx, tx, move); err != nil {
		return domain.Move{}, err
	}
	return move, tx.Commit(ctx)
}

type lockedMove struct {
	tx    pgx.Tx
	state catalog.State
	move  domain.Move
}

func (s Service) lock(ctx context.Context, id int64) (lockedMove, error) {
	if id <= 1 {
		return lockedMove{}, domain.NewFault("invalid", "invalid migration identity")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return lockedMove{}, err
	}
	state, err := catalog.GetState(ctx, tx, true)
	if err != nil {
		tx.Rollback(ctx)
		return lockedMove{}, err
	}
	m, err := catalog.FindMove(ctx, tx, id)
	if err != nil {
		tx.Rollback(ctx)
		return lockedMove{}, err
	}
	return lockedMove{tx: tx, state: state, move: m}, nil
}

func (l lockedMove) commit(ctx context.Context) (domain.Move, error) {
	now, err := catalog.Now(ctx, l.tx)
	if err != nil {
		return domain.Move{}, err
	}
	l.move.ChangedAt = time.UnixMicro(now).UTC()
	if err := catalog.UpdateMove(ctx, l.tx, l.move); err != nil {
		return domain.Move{}, err
	}
	return l.move, l.tx.Commit(ctx)
}

func (s Service) needProjection(ctx context.Context, fence int64) error {
	p, err := physical.Checkpoint(ctx, s.Physical.B)
	if err != nil {
		return domain.WrapFault("projection_unavailable", "target projection is unavailable", err)
	}
	if p.Sequence < fence {
		return domain.NewFault("sequence_pending", fmt.Sprintf("projection is at %d, needs %d", p.Sequence, fence))
	}
	return nil
}

// needMirror blocks a rollback until every version mirrored to the original
// home after cutover has been replayed from the catalog backlog, so the
// reverted placement serves the same committed batches as the target did.
func needMirror(ctx context.Context, q physical.Queryer, placementID int64) error {
	pending, err := catalog.MirrorPending(ctx, q, placementID)
	if err != nil {
		return domain.WrapFault("projection_unavailable", "mirror backlog is unavailable", err)
	}
	if pending > 0 {
		return domain.NewFault("sequence_pending",
			fmt.Sprintf("original placement is catching up: %d mirrored versions pending", pending))
	}
	return nil
}

func (s Service) UpdateRoute(ctx context.Context, id int64, action string) (domain.Move, error) {
	p, err := s.lock(ctx, id)
	if err != nil {
		return domain.Move{}, err
	}
	defer p.tx.Rollback(ctx)
	switch action {
	case "cutover":
		if p.move.Phase == domain.Cutover {
			return p.move, p.tx.Commit(ctx)
		}
		if p.move.Phase != domain.Verified {
			return domain.Move{}, domain.NewFault("phase_conflict", "verify migration before publishing")
		}
		if err := s.needProjection(ctx, p.state.Committed); err != nil {
			return domain.Move{}, err
		}
		if err := replace(ctx, &p, p.move.Source, p.move.Target, domain.Cutover); err != nil {
			return domain.Move{}, err
		}
	case "finish":
		if p.move.Phase == domain.Finalized {
			return p.move, p.tx.Commit(ctx)
		}
		if p.move.Phase != domain.Cutover {
			return domain.Move{}, domain.NewFault("phase_conflict", "publish the migration before finishing")
		}
		if p.move.Source.Site == domain.SiteA {
			// Closing the rollback window retires the original home; pending
			// mirror versions would replay into a placement being cleaned up.
			if err := catalog.DiscardMirror(ctx, p.tx, p.move.Source.ID); err != nil {
				return domain.Move{}, err
			}
		}
		p.move.Phase = domain.Finalized
		p.move.RetireFence = p.state.Committed
	case "revert":
		if p.move.Phase == domain.Reverted {
			return p.move, p.tx.Commit(ctx)
		}
		if !p.move.Active() {
			return domain.Move{}, domain.NewFault("phase_conflict", "finished migrations cannot be reverted")
		}
		if p.move.Phase == domain.Cutover {
			if p.move.Source.Site == domain.SiteB {
				if err := s.needProjection(ctx, p.state.Committed); err != nil {
					return domain.Move{}, err
				}
			} else if err := needMirror(ctx, p.tx, p.move.Source.ID); err != nil {
				return domain.Move{}, err
			}
			if err := replace(ctx, &p, p.move.Target, p.move.Source, domain.Reverted); err != nil {
				return domain.Move{}, err
			}
		}
		p.move.Phase = domain.Reverted
		p.move.RetireFence = p.state.Committed
	default:
		return domain.Move{}, domain.NewFault("invalid", "unknown route transition")
	}
	return p.commit(ctx)
}

func replace(ctx context.Context, l *lockedMove, from, to domain.Placement, phase domain.Phase) error {
	route, err := l.state.Route.Replace(l.move.Span, from, to)
	if err != nil {
		return err
	}
	if err := catalog.PublishRoute(ctx, l.tx, route); err != nil {
		return err
	}
	l.move.PublishedRoute = route.Revision
	l.move.Phase = phase
	return nil
}

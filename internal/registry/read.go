package registry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

const (
	DefaultTTL = 30
	MaxTTL     = 180
)

type OpenRequest struct {
	Span       domain.Span `json:"span"`
	Minimum    int64       `json:"minimum_sequence,omitempty"`
	TTLSeconds int         `json:"ttl_seconds,omitempty"`
}

func validateTTL(seconds int) (time.Duration, error) {
	if seconds == 0 {
		seconds = DefaultTTL
	}
	if seconds < 1 || seconds > MaxTTL {
		return 0, domain.NewFault("invalid", "view duration outside 1–180 seconds")
	}
	return time.Duration(seconds) * time.Second, nil
}

func (s Service) Open(ctx context.Context, req OpenRequest) (domain.View, error) {
	if !req.Span.Valid() || req.Minimum < 0 {
		return domain.View{}, domain.NewFault("invalid", "invalid view range or revision floor")
	}
	ttl, err := validateTTL(req.TTLSeconds)
	if err != nil {
		return domain.View{}, err
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return domain.View{}, err
	}
	defer tx.Rollback(ctx)
	view, err := s.capture(ctx, tx, req)
	if err != nil {
		return domain.View{}, err
	}
	if err := addViewIdentity(ctx, tx, &view, ttl); err != nil {
		return domain.View{}, err
	}
	if err := catalog.SaveView(ctx, tx, view); err != nil {
		return domain.View{}, err
	}
	return view, tx.Commit(ctx)
}

func (s Service) capture(ctx context.Context, tx pgx.Tx, req OpenRequest) (domain.View, error) {
	state, err := catalog.GetState(ctx, tx, false)
	if err != nil {
		return domain.View{}, err
	}
	parts := state.Route.Within(req.Span)
	seq := state.Committed
	if domain.UsesSite(parts, domain.SiteB) {
		progress, err := physical.Checkpoint(ctx, s.Physical.B)
		if err != nil {
			return domain.View{}, domain.WrapFault("projection_unavailable", "range owner unavailable", err)
		}
		seq = min(seq, progress.Sequence)
	}
	if seq < req.Minimum {
		return domain.View{}, domain.NewFault("sequence_pending", fmt.Sprintf("view can see sequence %d, minimum requested %d", seq, req.Minimum))
	}
	return domain.View{Span: req.Span, AsOf: seq, Revision: state.Route.Revision, Parts: parts}, nil
}

func addViewIdentity(ctx context.Context, tx pgx.Tx, view *domain.View, ttl time.Duration) error {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	stamp, err := catalog.Now(ctx, tx)
	if err != nil {
		return err
	}
	view.ID = hex.EncodeToString(nonce[:])
	view.ExpiresAt = time.UnixMicro(stamp).UTC().Add(ttl)
	return nil
}

func (s Service) Current(ctx context.Context, req OpenRequest, limit int) (domain.Page, error) {
	if !req.Span.Valid() || req.Minimum < 0 || limit < 1 || limit > domain.MaxPage {
		return domain.Page{}, domain.NewFault("invalid", "invalid range, sequence floor or page size")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return domain.Page{}, err
	}
	defer tx.Rollback(ctx)
	view, err := s.capture(ctx, tx, req)
	if err != nil {
		return domain.Page{}, err
	}
	page, err := s.query(ctx, tx, view, domain.BeforeFirst, limit)
	if err != nil {
		return domain.Page{}, err
	}
	if page.After != nil {
		ttl, err := validateTTL(req.TTLSeconds)
		if err != nil {
			return domain.Page{}, err
		}
		if err := addViewIdentity(ctx, tx, &page.View, ttl); err != nil {
			return domain.Page{}, err
		}
		if err := catalog.SaveView(ctx, tx, page.View); err != nil {
			return domain.Page{}, err
		}
	}
	return page, tx.Commit(ctx)
}

func (s Service) Page(ctx context.Context, id string, after int64, limit int) (domain.Page, error) {
	if !validViewID(id) || limit < 1 || limit > domain.MaxPage || after < domain.BeforeFirst {
		return domain.Page{}, domain.NewFault("invalid", "invalid page view, cursor or size")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return domain.Page{}, err
	}
	defer tx.Rollback(ctx)
	if _, err := catalog.GetState(ctx, tx, false); err != nil {
		return domain.Page{}, err
	}
	view, err := catalog.LoadView(ctx, tx, id, false)
	if err != nil {
		return domain.Page{}, err
	}
	if after != domain.BeforeFirst && !view.Span.Contains(after) {
		return domain.Page{}, domain.NewFault("invalid", "cursor outside pinned view")
	}
	page, err := s.query(ctx, tx, view, after, limit)
	if err != nil {
		return domain.Page{}, err
	}
	return page, tx.Commit(ctx)
}

func (s Service) query(ctx context.Context, tx pgx.Tx, view domain.View, after int64, limit int) (domain.Page, error) {
	rows := make([]domain.Version, 0, limit+1)
	for _, part := range view.Parts {
		if part.Span.End <= after+1 {
			continue
		}
		result, err := physical.Select(ctx, s.reader(tx, part.Owner), physical.Selection{
			Part: part, After: after, AsOf: view.AsOf, Limit: limit + 1 - len(rows),
		})
		if err != nil {
			return domain.Page{}, domain.WrapFault("projection_unavailable", "physical query failed", err)
		}
		rows = append(rows, result...)
		if len(rows) > limit {
			next := rows[limit-1].Key
			return domain.Page{View: view, Rows: rows[:limit], After: &next}, nil
		}
	}
	return domain.Page{View: view, Rows: rows}, nil
}

func (s Service) reader(a pgx.Tx, owner domain.Placement) physical.Queryer {
	if owner.Site == domain.SiteA {
		return a
	}
	return s.Physical.B
}

func validViewID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func (s Service) Renew(ctx context.Context, id string, seconds int) (domain.View, error) {
	if !validViewID(id) {
		return domain.View{}, domain.NewFault("invalid", "invalid view identity")
	}
	ttl, err := validateTTL(seconds)
	if err != nil {
		return domain.View{}, err
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return domain.View{}, err
	}
	defer tx.Rollback(ctx)
	if _, err := catalog.GetState(ctx, tx, false); err != nil {
		return domain.View{}, err
	}
	view, err := catalog.LoadView(ctx, tx, id, true)
	if err != nil {
		return domain.View{}, err
	}
	stamp, err := catalog.Now(ctx, tx)
	if err != nil {
		return domain.View{}, err
	}
	view.ExpiresAt = time.UnixMicro(stamp).UTC().Add(ttl)
	if err := catalog.ExtendView(ctx, tx, view); err != nil {
		return domain.View{}, err
	}
	return view, tx.Commit(ctx)
}

func (s Service) Release(ctx context.Context, id string) error {
	if !validViewID(id) {
		return domain.NewFault("invalid", "invalid view identity")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := catalog.GetState(ctx, tx, false); err != nil {
		return err
	}
	if err := catalog.ReleaseView(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s Service) Sweep(ctx context.Context, limit int) (int64, error) {
	if limit < 1 || limit > domain.MaxPage {
		return 0, domain.NewFault("invalid", "invalid sweep size")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	if _, err := catalog.GetState(ctx, tx, false); err != nil {
		return 0, err
	}
	n, err := catalog.SweepViews(ctx, tx, limit)
	if err != nil {
		return 0, err
	}
	return n, tx.Commit(ctx)
}

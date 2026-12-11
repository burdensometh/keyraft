package registry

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

func (s Service) Write(ctx context.Context, req domain.WriteRequest) (domain.Receipt, error) {
	if err := req.Validate(); err != nil {
		return domain.Receipt{}, err
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return domain.Receipt{}, err
	}
	defer tx.Rollback(ctx)
	state, err := catalog.GetState(ctx, tx, true)
	if err != nil {
		return domain.Receipt{}, err
	}
	previous, found, err := catalog.Recall(ctx, tx, req)
	if err != nil {
		return domain.Receipt{}, err
	}
	if found {
		return previous, tx.Commit(ctx)
	}
	move, err := catalog.ActiveMove(ctx, tx)
	if err != nil {
		return domain.Receipt{}, err
	}
	stamp, err := catalog.Now(ctx, tx)
	if err != nil {
		return domain.Receipt{}, err
	}
	changes := make([]domain.Version, 0, len(req.Changes))
	env := domain.Envelope{First: state.Committed + 1, Last: state.Committed + int64(len(req.Changes))}
	writer := batchWriter{tx: tx, route: state.Route, move: move, time: time.UnixMicro(stamp).UTC()}
	for i, change := range req.Changes {
		evt, err := writer.apply(ctx, change, env.First+int64(i))
		if err != nil {
			return domain.Receipt{}, err
		}
		changes = append(changes, evt.Version)
		env.Events = append(env.Events, evt)
	}
	if err := catalog.Enqueue(ctx, tx, env); err != nil {
		return domain.Receipt{}, err
	}
	result := domain.Receipt{Client: req.Client, Request: req.Request, First: env.First, Last: env.Last, Route: state.Route.Revision, Versions: changes}
	if err := catalog.Remember(ctx, tx, result, req.Digest()); err != nil {
		return domain.Receipt{}, err
	}
	if err := catalog.SetCommitted(ctx, tx, env.Last); err != nil {
		return domain.Receipt{}, err
	}
	return result, tx.Commit(ctx)
}

type batchWriter struct {
	tx          pgx.Tx
	route       domain.Route
	move        *domain.Move
	time        time.Time
	bucketReady bool
}

func (w *batchWriter) apply(ctx context.Context, change domain.Change, seq int64) (domain.Event, error) {
	latest, err := catalog.Head(ctx, w.tx, change.Key)
	if err != nil {
		return domain.Event{}, err
	}
	if change.IfRevision != nil && *change.IfRevision != latest {
		return domain.Event{}, domain.NewFault("revision_conflict",
			fmt.Sprintf("key %d revision is %d, expected %d", change.Key, latest, *change.IfRevision))
	}
	version := domain.Version{
		Key: change.Key, Sequence: seq, Revision: latest + 1,
		Value: change.Value, Deleted: change.Delete, Recorded: w.time,
	}
	owner, ok := w.route.At(change.Key)
	if !ok {
		return domain.Event{}, fmt.Errorf("no owner for key %d", change.Key)
	}
	dests := []domain.Placement{owner}
	if w.move != nil {
		if mirror, active := w.move.Mirror(change.Key); active && mirror.ID != owner.ID {
			dests = append(dests, mirror)
		}
	}
	if err := catalog.Append(ctx, w.tx, version); err != nil {
		return domain.Event{}, err
	}
	evt := domain.Event{Version: version}
	for _, placement := range dests {
		if placement.Site == domain.SiteB {
			evt.Targets = append(evt.Targets, placement)
			continue
		}
		if w.deferred(placement) {
			if err := catalog.EnqueueMirror(ctx, w.tx, placement, version); err != nil {
				return domain.Event{}, fmt.Errorf("defer old home mirror %d: %w", placement.ID, err)
			}
			continue
		}
		if placement.Legacy && !w.bucketReady {
			if err := physical.PrepareBucket(ctx, w.tx, w.time); err != nil {
				return domain.Event{}, err
			}
			w.bucketReady = true
		}
		if err := physical.Put(ctx, w.tx, placement, []domain.Version{version}); err != nil {
			return domain.Event{}, fmt.Errorf("write local placement %d: %w", placement.ID, err)
		}
	}
	return evt, nil
}

// deferred reports whether the placement is the original home of a cut-over
// migration. Those mirror versions are replayed from the catalog backlog in
// commit order, so a temporarily refusing old home cannot block commits on
// the new owner. Site B placements have already been routed to the
// projection stream by the time this is consulted.
func (w *batchWriter) deferred(p domain.Placement) bool {
	return w.move != nil && w.move.Phase == domain.Cutover && p.ID == w.move.Source.ID
}

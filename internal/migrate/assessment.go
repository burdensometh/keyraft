package migrate

import (
	"context"
	"fmt"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

type Readiness struct {
	Move            domain.Move                `json:"move"`
	RouteRevision   int64                      `json:"route_revision"`
	CurrentSequence int64                      `json:"current_sequence"`
	Projection      *physical.Progress         `json:"projection,omitempty"`
	SourceFootprint *physical.VersionFootprint `json:"source_footprint,omitempty"`
	TargetFootprint *physical.VersionFootprint `json:"target_footprint,omitempty"`
	MirrorPending   int64                      `json:"mirror_pending"`
	OriginalPins    int64                      `json:"original_pins"`
	TargetPins      int64                      `json:"target_pins"`
	Actions         []ActionState              `json:"actions"`
	Warnings        []string                   `json:"warnings"`
}

type ActionState struct {
	Name     string   `json:"name"`
	Ready    bool     `json:"ready"`
	Blockers []string `json:"blockers,omitempty"`
}

func (r *Readiness) add(name string, blockers ...string) {
	r.Actions = append(r.Actions, ActionState{Name: name, Ready: len(blockers) == 0, Blockers: blockers})
}

func (r Readiness) lag(fence int64) []string {
	if r.Projection == nil {
		return []string{"target projection unavailable"}
	}
	if r.Projection.Sequence < fence {
		return []string{fmt.Sprintf("target projection needs sequence %d; has %d", fence, r.Projection.Sequence)}
	}
	return nil
}

func (s Service) Assess(ctx context.Context, id int64) (Readiness, error) {
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return Readiness{}, err
	}
	defer tx.Rollback(ctx)
	state, err := catalog.GetState(ctx, tx, false)
	if err != nil {
		return Readiness{}, err
	}
	move, err := catalog.FindMove(ctx, tx, id)
	if err != nil {
		return Readiness{}, err
	}
	r := Readiness{Move: move, RouteRevision: state.Route.Revision, CurrentSequence: state.Committed,
		Actions: make([]ActionState, 0), Warnings: make([]string, 0)}
	r.OriginalPins, err = catalog.CountViews(ctx, tx, move.Span, move.Source.ID)
	if err != nil {
		return Readiness{}, err
	}
	r.TargetPins, err = catalog.CountViews(ctx, tx, move.Span, move.Target.ID)
	if err != nil {
		return Readiness{}, err
	}
	if move.Source.Site == domain.SiteA {
		r.MirrorPending, err = catalog.MirrorPending(ctx, tx, move.Source.ID)
		if err != nil {
			return Readiness{}, err
		}
	}
	projection, err := physical.Checkpoint(ctx, s.Physical.B)
	if err == nil {
		r.Projection = &projection
	} else {
		r.Warnings = append(r.Warnings, "target projection state unavailable")
	}
	source, err := physical.Footprint(ctx, s.q(tx, move.Source), move.Source, move.Span)
	if err == nil {
		r.SourceFootprint = &source
	} else {
		r.Warnings = append(r.Warnings, "original placement footprint unavailable")
	}
	target, err := physical.Footprint(ctx, s.q(tx, move.Target), move.Target, move.Span)
	if err == nil {
		r.TargetFootprint = &target
	} else {
		r.Warnings = append(r.Warnings, "target placement footprint unavailable")
	}
	if err := ctx.Err(); err != nil {
		return Readiness{}, err
	}
	r.possibleActions()
	return r, tx.Commit(ctx)
}

func (r *Readiness) possibleActions() {
	m := r.Move
	switch m.Phase {
	case domain.Copying:
		var blockers []string
		if m.Source.Site == domain.SiteB {
			blockers = r.lag(m.Fence)
		}
		r.add("copy", blockers...)
		r.add("revert")
	case domain.Copied:
		r.add("verify")
		r.add("revert")
	case domain.Verified:
		r.add("cutover", r.lag(r.CurrentSequence)...)
		r.add("revert")
	case domain.Cutover:
		r.add("finish")
		var blockers []string
		if m.Source.Site == domain.SiteB {
			blockers = r.lag(r.CurrentSequence)
		} else if r.MirrorPending > 0 {
			blockers = append(blockers,
				fmt.Sprintf("original placement is catching up: %d mirrored versions pending", r.MirrorPending))
		}
		r.add("revert", blockers...)
	case domain.Finalized, domain.Reverted:
		if m.Cleaned {
			return
		}
		retired, _ := m.RetiredPlacement()
		pins := r.OriginalPins
		if retired == m.Target {
			pins = r.TargetPins
		}
		var blockers []string
		if pins > 0 {
			blockers = append(blockers, fmt.Sprintf("%d pinned view(s) intersect the retired placement", pins))
		}
		if retired.Site == domain.SiteB {
			blockers = append(blockers, r.lag(m.RetireFence)...)
		}
		r.add("cleanup", blockers...)
	}
}

type Preview struct {
	Span            domain.Span                `json:"span"`
	Destination     domain.Site                `json:"destination"`
	RouteRevision   int64                      `json:"route_revision"`
	Current         []domain.Slice             `json:"current"`
	Projected       []domain.Slice             `json:"projected,omitempty"`
	ActiveMove      *int64                     `json:"active_move,omitempty"`
	SourceFootprint *physical.VersionFootprint `json:"source_footprint,omitempty"`
	Eligible        bool                       `json:"eligible"`
	Blockers        []string                   `json:"blockers"`
}

func (s Service) Preview(ctx context.Context, plan Plan) (Preview, error) {
	if !plan.Destination.Valid() || !plan.Span.Valid() || plan.ExpectedRoute < 0 {
		return Preview{}, domain.NewFault("invalid", "invalid preview interval or destination")
	}
	tx, err := s.Catalog.Pool.Begin(ctx)
	if err != nil {
		return Preview{}, err
	}
	defer tx.Rollback(ctx)
	snapshot, err := catalog.GetState(ctx, tx, false)
	if err != nil {
		return Preview{}, err
	}
	out := Preview{Span: plan.Span, Destination: plan.Destination, RouteRevision: snapshot.Route.Revision,
		Current: snapshot.Route.Within(plan.Span), Blockers: make([]string, 0)}
	active, err := catalog.ActiveMove(ctx, tx)
	if err != nil {
		return Preview{}, err
	}
	if active != nil {
		out.ActiveMove = &active.ID
		out.Blockers = append(out.Blockers, "active migration owns the control slot")
	}
	if plan.ExpectedRoute > 0 && plan.ExpectedRoute != snapshot.Route.Revision {
		out.Blockers = append(out.Blockers, "requested route differs from current revision")
	}
	source, ok := snapshot.Route.OwnerOf(plan.Span)
	switch {
	case !ok:
		out.Blockers = append(out.Blockers, "interval crosses more than one current placement")
	case source.Site == plan.Destination:
		out.Blockers = append(out.Blockers, "interval is already on the requested site")
	default:
		simulated := domain.Placement{ID: 1 << 62, Site: plan.Destination, Span: plan.Span}
		next, err := snapshot.Route.Replace(plan.Span, source, simulated)
		if err != nil {
			out.Blockers = append(out.Blockers, err.Error())
		} else {
			out.Projected = next.Slices
		}
		footprint, err := physical.Footprint(ctx, s.q(tx, source), source, plan.Span)
		if err == nil {
			out.SourceFootprint = &footprint
		} else {
			out.Blockers = append(out.Blockers, "source footprint unavailable")
		}
	}
	out.Eligible = len(out.Blockers) == 0
	return out, tx.Commit(ctx)
}

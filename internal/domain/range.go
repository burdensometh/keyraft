package domain

import (
	"errors"
	"fmt"
	"sort"
)

const (
	MinKey      int64 = 0
	MaxKey      int64 = 1_000_000_000
	BeforeFirst int64 = -1
	MaxPieces         = 512
)

type Span struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

func Whole() Span {
	return Span{Start: MinKey, End: MaxKey}
}

func (s Span) Valid() bool {
	return s.Start >= MinKey && s.End <= MaxKey && s.Start < s.End
}

func (s Span) Contains(key int64) bool {
	return s.Start <= key && key < s.End
}

func (s Span) Includes(other Span) bool {
	return s.Start <= other.Start && other.End <= s.End
}

func (s Span) Intersection(other Span) (Span, bool) {
	out := Span{Start: max(s.Start, other.Start), End: min(s.End, other.End)}
	return out, out.Start < out.End
}

type Site string

const (
	SiteA Site = "a"
	SiteB Site = "b"
)

func (s Site) Valid() bool {
	return s == SiteA || s == SiteB
}

type Placement struct {
	ID     int64 `json:"id"`
	Site   Site  `json:"site"`
	Span   Span  `json:"span"`
	Legacy bool  `json:"legacy"`
}

func Legacy() Placement {
	return Placement{ID: 1, Site: SiteA, Span: Whole(), Legacy: true}
}

func (p Placement) Valid() bool {
	if !p.Span.Valid() || !p.Site.Valid() || p.ID <= 0 {
		return false
	}
	if p.Legacy || p.ID == 1 {
		return p == Legacy()
	}
	return true
}

type Slice struct {
	Span  Span      `json:"span"`
	Owner Placement `json:"owner"`
}

type Route struct {
	Revision int64   `json:"revision"`
	Slices   []Slice `json:"slices"`
}

func (r Route) Validate() error {
	if r.Revision < 1 || len(r.Slices) == 0 || len(r.Slices) > MaxPieces {
		return errors.New("invalid route revision or size")
	}
	next := MinKey
	for _, part := range r.Slices {
		if !part.Owner.Valid() || !part.Span.Valid() || !part.Owner.Span.Includes(part.Span) || part.Span.Start != next {
			return fmt.Errorf("route does not cover expected key %d", next)
		}
		next = part.Span.End
	}
	if next != MaxKey {
		return errors.New("route ends before registry boundary")
	}
	return nil
}

func (r Route) At(key int64) (Placement, bool) {
	index := sort.Search(len(r.Slices), func(i int) bool { return r.Slices[i].Span.End > key })
	if index == len(r.Slices) || !r.Slices[index].Span.Contains(key) {
		return Placement{}, false
	}
	return r.Slices[index].Owner, true
}

func (r Route) Within(span Span) []Slice {
	parts := make([]Slice, 0, len(r.Slices))
	for _, part := range r.Slices {
		if clipped, ok := part.Span.Intersection(span); ok {
			parts = append(parts, Slice{Span: clipped, Owner: part.Owner})
		}
	}
	return parts
}

func (r Route) OwnerOf(span Span) (Placement, bool) {
	parts := r.Within(span)
	if len(parts) != 1 || parts[0].Span != span {
		return Placement{}, false
	}
	return parts[0].Owner, true
}

func (r Route) Replace(span Span, from, to Placement) (Route, error) {
	owner, ok := r.OwnerOf(span)
	if !ok || owner != from || !span.Valid() || !to.Valid() || !to.Span.Includes(span) {
		return Route{}, NewFault("route_conflict", "route ownership changed or interval crosses current ownership")
	}
	next := Route{Revision: r.Revision + 1, Slices: make([]Slice, 0, len(r.Slices)+2)}
	appendPart := func(part Slice) {
		count := len(next.Slices)
		if count != 0 && next.Slices[count-1].Owner == part.Owner {
			next.Slices[count-1].Span.End = part.Span.End
			return
		}
		next.Slices = append(next.Slices, part)
	}
	for _, part := range r.Slices {
		clipped, ok := part.Span.Intersection(span)
		if !ok {
			appendPart(part)
			continue
		}
		if part.Span.Start < clipped.Start {
			appendPart(Slice{Span: Span{part.Span.Start, clipped.Start}, Owner: part.Owner})
		}
		appendPart(Slice{Span: clipped, Owner: to})
		if clipped.End < part.Span.End {
			appendPart(Slice{Span: Span{clipped.End, part.Span.End}, Owner: part.Owner})
		}
	}
	if err := next.Validate(); err != nil {
		return Route{}, WrapFault("route_conflict", "replacement exceeds route bounds", err)
	}
	return next, nil
}

func UsesSite(parts []Slice, site Site) bool {
	for _, part := range parts {
		if part.Owner.Site == site {
			return true
		}
	}
	return false
}

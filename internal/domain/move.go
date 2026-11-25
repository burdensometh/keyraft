package domain

import (
	"errors"
	"fmt"
	"time"
)

type Phase string

const (
	Copying   Phase = "copying"
	Copied    Phase = "copied"
	Verified  Phase = "verified"
	Cutover   Phase = "cutover"
	Finalized Phase = "finalized"
	Reverted  Phase = "reverted"
)

type Move struct {
	ID               int64     `json:"id"`
	Span             Span      `json:"span"`
	Source           Placement `json:"source"`
	Target           Placement `json:"target"`
	Phase            Phase     `json:"phase"`
	Fence            int64     `json:"fence"`
	Cursor           int64     `json:"cursor"`
	CheckCursor      int64     `json:"check_cursor"`
	CopiedRows       int64     `json:"copied_rows"`
	CheckedRows      int64     `json:"checked_rows"`
	ChangedAt        time.Time `json:"changed_at"`
	CreatedAt        time.Time `json:"created_at"`
	PublishedRoute   int64     `json:"published_route,omitempty"`
	RetireFence      int64     `json:"retire_fence,omitempty"`
	CleanupCursor    int64     `json:"cleanup_cursor"`
	RemovedRows      int64     `json:"removed_rows"`
	Cleaned          bool      `json:"cleaned"`
	PlacementDropped bool      `json:"placement_dropped,omitempty"`
}

func (m Move) Active() bool {
	switch m.Phase {
	case Copying, Copied, Verified, Cutover:
		return true
	}
	return false
}

func (m Move) Mirror(key int64) (Placement, bool) {
	if !m.Active() || !m.Span.Contains(key) {
		return Placement{}, false
	}
	if m.Phase == Cutover {
		return m.Source, true
	}
	return m.Target, true
}

func (m Move) RetiredPlacement() (Placement, bool) {
	switch m.Phase {
	case Finalized:
		return m.Source, true
	case Reverted:
		return m.Target, true
	default:
		return Placement{}, false
	}
}

type View struct {
	ID        string    `json:"view"`
	Span      Span      `json:"span"`
	AsOf      int64     `json:"as_of"`
	Revision  int64     `json:"route_revision"`
	Parts     []Slice   `json:"parts"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (v View) Validate() error {
	if v.Revision < 1 || v.AsOf < 0 || !v.Span.Valid() || len(v.Parts) == 0 || len(v.Parts) > MaxPieces {
		return errors.New("invalid view footprint")
	}
	next := v.Span.Start
	for _, part := range v.Parts {
		if !part.Owner.Valid() || !part.Span.Valid() || part.Span.Start != next ||
			!v.Span.Includes(part.Span) || !part.Owner.Span.Includes(part.Span) {
			return fmt.Errorf("corrupt view at key %d", next)
		}
		next = part.Span.End
	}
	if next != v.Span.End {
		return errors.New("incomplete view footprint")
	}
	return nil
}

type Page struct {
	View  View      `json:"view"`
	Rows  []Version `json:"rows"`
	After *int64    `json:"after"`
}

type Fault struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Cause   error  `json:"-"`
}

func (f *Fault) Error() string {
	if f.Cause == nil {
		return f.Message
	}
	return f.Message + ": " + f.Cause.Error()
}

func (f *Fault) Unwrap() error {
	return f.Cause
}

func NewFault(code, message string) *Fault {
	return &Fault{Code: code, Message: message}
}

func WrapFault(code, message string, cause error) *Fault {
	return &Fault{Code: code, Message: message, Cause: cause}
}

package registry

import (
	"testing"

	"keyraft/internal/domain"
)

func TestDeferredOldHomeMirror(t *testing.T) {
	span := domain.Span{Start: 10, End: 20}
	source := domain.Legacy()
	target := domain.Placement{ID: 7, Site: domain.SiteB, Span: span}
	move := &domain.Move{ID: 7, Span: span, Source: source, Target: target, Phase: domain.Cutover}
	w := &batchWriter{move: move}
	if !w.deferred(source) {
		t.Fatal("cut-over original home must defer to the mirror backlog")
	}
	if w.deferred(target) {
		t.Fatal("the new owner must not defer")
	}
	move.Phase = domain.Verified
	if w.deferred(source) {
		t.Fatal("before cutover the original home is the owner and stays synchronous")
	}
	returned := domain.Placement{ID: 9, Site: domain.SiteA, Span: span}
	w.move = &domain.Move{ID: 9, Span: span, Source: target, Target: returned, Phase: domain.Verified}
	if w.deferred(returned) {
		t.Fatal("a pre-cutover destination on site A stays synchronous")
	}
	w.move = nil
	if w.deferred(source) {
		t.Fatal("no active move defers nothing")
	}
}

package domain

import "testing"

func TestReplacePreservesHalfOpenBoundaries(t *testing.T) {
	original := Legacy()
	route := Route{Revision: 1, Slices: []Slice{{Span: Whole(), Owner: original}}}
	span := Span{Start: 20, End: 50}
	target := Placement{ID: 2, Site: SiteB, Span: span}
	next, err := route.Replace(span, original, target)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []struct {
		key   int64
		owner Placement
	}{
		{0, original}, {19, original}, {20, target}, {49, target}, {50, original}, {MaxKey - 1, original},
	} {
		got, ok := next.At(v.key)
		if !ok || got != v.owner {
			t.Errorf("key %d mapped to %v, want %v", v.key, got, v.owner)
		}
	}
	restored, err := next.Replace(span, target, original)
	if err != nil || len(restored.Slices) != 1 || restored.Revision != 3 {
		t.Fatalf("restore: %+v, %v", restored, err)
	}
}

func TestViewRejectsGap(t *testing.T) {
	v := View{Span: Span{Start: 0, End: 5}, Revision: 1, Parts: []Slice{
		{Span: Span{Start: 0, End: 2}, Owner: Legacy()},
		{Span: Span{Start: 3, End: 5}, Owner: Legacy()},
	}}
	if v.Validate() == nil {
		t.Fatal("view with gap accepted")
	}
}

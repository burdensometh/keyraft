package domain

import (
	"testing"
	"time"
)

func TestEnvelopeContiguityAndTargets(t *testing.T) {
	first := Version{Key: 3, Sequence: 20, Revision: 1, Recorded: time.Now().UTC()}
	second := Version{Key: 3, Sequence: 21, Revision: 2, Deleted: true, Recorded: first.Recorded}
	owner := Placement{ID: 2, Site: SiteB, Span: Span{Start: 3, End: 4}}
	e := Envelope{First: 20, Last: 21, Events: []Event{{Version: first}, {Version: second, Targets: []Placement{owner}}}}
	raw, err := EncodeEvent(e)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeEvent(raw)
	if err != nil || !got.Events[1].Version.Same(second) {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := DecodeEvent(append(raw, []byte(" true")...)); err == nil {
		t.Fatal("accepted extra message")
	}
	e.Events[1].Version.Sequence = 22
	if e.Valid() {
		t.Fatal("accepted sequence gap")
	}
}

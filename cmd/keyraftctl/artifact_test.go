package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"testing"
	"time"

	"keyraft/internal/domain"
)

func TestArtifactSeesChangedRow(t *testing.T) {
	var out bytes.Buffer
	view := domain.View{ID: "0123456789abcdef0123456789abcdef", Span: domain.Whole(), Revision: 1, AsOf: 1,
		ExpiresAt: time.Now(), Parts: []domain.Slice{{Span: domain.Whole(), Owner: domain.Legacy()}}}
	json.NewEncoder(&out).Encode(streamHeader{Kind: "snapshot", View: view, After: domain.BeforeFirst})
	stream := newOutputStream(&out, domain.BeforeFirst)
	page := domain.Page{View: view, Rows: []domain.Version{{Key: 20, Sequence: 1, Revision: 1, Value: "kept", Recorded: time.Now().UTC()}}}
	if err := stream.versionPage(view, page); err != nil {
		t.Fatal(err)
	}
	json.NewEncoder(&out).Encode(streamTrailer{Kind: "complete", LastKey: 20, Rows: 1, Hash: hex.EncodeToString(stream.digest.Sum(nil))})
	for _, tc := range []struct {
		raw  []byte
		want error
	}{
		{out.Bytes(), io.EOF}, {bytes.Replace(out.Bytes(), []byte("kept"), []byte("lost"), 1), nil},
	} {
		reader, err := openArtifact(bytes.NewReader(tc.raw))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reader.next(); err != nil {
			t.Fatal(err)
		}
		if _, err := reader.next(); err != tc.want && tc.want != nil || tc.want == nil && (err == nil || err == io.EOF) {
			t.Fatalf("unexpected trailer result %v", err)
		}
	}
}

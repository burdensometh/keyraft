package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"time"

	"keyraft/internal/domain"
	"keyraft/internal/registry"
)

const maxExportLine = 256 << 10

type artifactEntry struct {
	Row        *domain.Version
	Difference *registry.Difference
}

type artifact struct {
	reader   *bufio.Reader
	digest   hash.Hash
	Header   streamHeader
	Trailer  streamTrailer
	last     int64
	count    int
	line     int
	complete bool
}

func openArtifact(input io.Reader) (*artifact, error) {
	a := &artifact{reader: bufio.NewReaderSize(input, 32<<10), digest: sha256.New()}
	line, err := a.read()
	if err != nil {
		return nil, fmt.Errorf("read snapshot header: %w", err)
	}
	if err := strictJSON(line, &a.Header); err != nil {
		return nil, fmt.Errorf("snapshot header: %w", err)
	}
	if a.Header.Kind != "snapshot" || a.Header.After < domain.BeforeFirst ||
		(a.Header.After != domain.BeforeFirst && !a.Header.View.Span.Contains(a.Header.After)) {
		return nil, errors.New("invalid snapshot header")
	}
	if err := withViewID(a.Header.View); err != nil {
		return nil, err
	}
	a.last = a.Header.After
	return a, nil
}

func strictJSON(line []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(line))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := d.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected extra JSON after object")
	}
	return nil
}

func (a *artifact) read() ([]byte, error) {
	var line []byte
	for {
		fragment, err := a.reader.ReadSlice('\n')
		if len(fragment)+len(line) > maxExportLine {
			return nil, fmt.Errorf("line %d exceeds %d bytes", a.line+1, maxExportLine)
		}
		line = append(line, fragment...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, fmt.Errorf("line %d has no final newline", a.line+1)
		}
		if err != nil {
			return nil, err
		}
		a.line++
		return line, nil
	}
}

func (a *artifact) next() (artifactEntry, error) {
	if a.complete {
		return artifactEntry{}, io.EOF
	}
	line, err := a.read()
	if errors.Is(err, io.EOF) {
		return artifactEntry{}, errors.New("missing snapshot trailer")
	}
	if err != nil {
		return artifactEntry{}, err
	}
	var tag struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(line, &tag); err != nil {
		return artifactEntry{}, fmt.Errorf("line %d: %w", a.line, err)
	}
	switch tag.Kind {
	case "segment", "complete":
		if err := a.close(line); err != nil {
			return artifactEntry{}, err
		}
		return artifactEntry{}, io.EOF
	case "row":
		if a.Header.Audit {
			return artifactEntry{}, errors.New("found data row in audit artifact")
		}
		var v struct {
			Kind string         `json:"kind"`
			Row  domain.Version `json:"row"`
		}
		if err := strictJSON(line, &v); err != nil {
			return artifactEntry{}, err
		}
		if !v.Row.Valid() || v.Row.Deleted || v.Row.Sequence > a.Header.View.AsOf {
			return artifactEntry{}, fmt.Errorf("invalid data row for key %d", v.Row.Key)
		}
		if err := a.observe(line, v.Row.Key); err != nil {
			return artifactEntry{}, err
		}
		return artifactEntry{Row: &v.Row}, nil
	case "difference":
		if !a.Header.Audit {
			return artifactEntry{}, errors.New("found audit difference in data artifact")
		}
		var diff struct {
			Kind  string              `json:"kind"`
			Value registry.Difference `json:"difference"`
		}
		if err := strictJSON(line, &diff); err != nil {
			return artifactEntry{}, err
		}
		if err := a.validateDifference(diff.Value); err != nil {
			return artifactEntry{}, err
		}
		if err := a.observe(line, diff.Value.Key); err != nil {
			return artifactEntry{}, err
		}
		return artifactEntry{Difference: &diff.Value}, nil
	default:
		return artifactEntry{}, fmt.Errorf("line %d has invalid artifact kind %q", a.line, tag.Kind)
	}
}

func (a *artifact) validateDifference(d registry.Difference) error {
	if d.Expected == nil && d.Observed == nil {
		return errors.New("audit difference has no physical or catalog side")
	}
	if d.Expected != nil && d.Observed != nil && d.Expected.Same(*d.Observed) {
		return fmt.Errorf("audit difference at key %d has identical sides", d.Key)
	}
	for _, v := range []*domain.Version{d.Expected, d.Observed} {
		if v != nil && (!v.Valid() || v.Key != d.Key || v.Sequence > a.Header.View.AsOf) {
			return fmt.Errorf("audit difference contains an out-of-scope version for key %d", d.Key)
		}
	}
	for _, part := range a.Header.View.Parts {
		if part.Span.Contains(d.Key) && part.Owner.ID == d.Owner {
			return nil
		}
	}
	return fmt.Errorf("audit difference has unknown owner for key %d", d.Key)
}

func (a *artifact) observe(line []byte, key int64) error {
	if key <= a.last || !a.Header.View.Span.Contains(key) {
		return fmt.Errorf("line %d key %d is out of order or range", a.line, key)
	}
	a.last = key
	a.count++
	a.digest.Write(line)
	return nil
}

func (a *artifact) close(line []byte) error {
	if err := strictJSON(line, &a.Trailer); err != nil {
		return err
	}
	t := a.Trailer
	if t.Rows != a.count || t.LastKey < a.last ||
		(t.LastKey != domain.BeforeFirst && !a.Header.View.Span.Contains(t.LastKey)) {
		return errors.New("snapshot trailer does not match row count or cursor")
	}
	if a.Header.Audit {
		if t.Compared < t.Rows {
			return errors.New("snapshot trailer compares fewer keys than differences")
		}
	} else if t.Compared != 0 || t.LastKey != a.last {
		return errors.New("data trailer contains invalid audit count or cursor")
	}
	if t.Kind == "segment" && t.LastKey <= a.Header.After {
		return errors.New("segment trailer did not advance cursor")
	}
	if t.Hash != hex.EncodeToString(a.digest.Sum(nil)) {
		return errors.New("snapshot trailer hash differs from row content")
	}
	_, err := a.read()
	if !errors.Is(err, io.EOF) {
		return errors.New("unexpected bytes after snapshot trailer")
	}
	a.complete = true
	return nil
}

type artifactReport struct {
	View      string      `json:"view"`
	At        int64       `json:"as_of"`
	Range     domain.Span `json:"range"`
	Start     int64       `json:"after"`
	Last      int64       `json:"last_key"`
	Rows      int         `json:"rows"`
	Compared  int         `json:"compared"`
	Complete  bool        `json:"complete"`
	Audit     bool        `json:"audit"`
	Hash      string      `json:"sha256"`
	ExpiresAt time.Time   `json:"expires_at"`
}

func (a *artifact) report() artifactReport {
	return artifactReport{
		View: a.Header.View.ID, At: a.Header.View.AsOf, Range: a.Header.View.Span, Start: a.Header.After,
		Last: a.Trailer.LastKey, Rows: a.Trailer.Rows, Compared: a.Trailer.Compared,
		Complete: a.Trailer.Kind == "complete", Audit: a.Header.Audit, Hash: a.Trailer.Hash, ExpiresAt: a.Header.View.ExpiresAt,
	}
}

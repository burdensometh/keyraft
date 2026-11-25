package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	MaxValueBytes = 4096
	MaxBatch      = 48
	MaxPage       = 500
)

type Change struct {
	Key        int64  `json:"key"`
	Value      string `json:"value,omitempty"`
	Delete     bool   `json:"delete,omitempty"`
	IfRevision *int64 `json:"if_revision,omitempty"`
}

type WriteRequest struct {
	Client  string   `json:"client"`
	Request string   `json:"request"`
	Changes []Change `json:"changes"`
}

func Identifier(s string, maxLength int) bool {
	if len(s) < 1 || len(s) > maxLength {
		return false
	}
	for _, c := range s {
		if c < 'a' || c > 'z' {
			if c < 'A' || c > 'Z' {
				if (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
					return false
				}
			}
		}
	}
	return true
}

func (r WriteRequest) Validate() error {
	if !Identifier(r.Client, 48) || !Identifier(r.Request, 96) {
		return NewFault("invalid", "invalid client or request identity")
	}
	if len(r.Changes) == 0 || len(r.Changes) > MaxBatch {
		return NewFault("invalid", fmt.Sprintf("write requires 1–%d changes", MaxBatch))
	}
	for _, c := range r.Changes {
		if err := c.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (r WriteRequest) Digest() string {
	// The request has already been validated. Marshal normalizes the wire encoding.
	b, _ := json.Marshal(r)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (c Change) Validate() error {
	if !Whole().Contains(c.Key) {
		return NewFault("invalid", fmt.Sprintf("key %d outside registry", c.Key))
	}
	if c.IfRevision != nil && *c.IfRevision < 0 {
		return NewFault("invalid", "negative revision")
	}
	if len(c.Value) > MaxValueBytes || !utf8.ValidString(c.Value) || strings.ContainsRune(c.Value, 0) {
		return NewFault("invalid", "invalid value size or encoding")
	}
	if c.Delete && c.Value != "" {
		return NewFault("invalid", "tombstone must have an empty value")
	}
	return nil
}

type Version struct {
	Key      int64     `json:"key"`
	Sequence int64     `json:"sequence"`
	Revision int64     `json:"revision"`
	Value    string    `json:"value,omitempty"`
	Deleted  bool      `json:"deleted,omitempty"`
	Recorded time.Time `json:"recorded"`
}

func (v Version) Same(other Version) bool {
	return v.Key == other.Key && v.Sequence == other.Sequence && v.Revision == other.Revision &&
		v.Value == other.Value && v.Deleted == other.Deleted && v.Recorded.Equal(other.Recorded)
}

func (v Version) Valid() bool {
	return v.Sequence > 0 && v.Revision > 0 && !v.Recorded.IsZero() &&
		(Change{Key: v.Key, Value: v.Value, Delete: v.Deleted}).Validate() == nil
}

type Receipt struct {
	Client   string    `json:"client"`
	Request  string    `json:"request"`
	First    int64     `json:"first"`
	Last     int64     `json:"last"`
	Route    int64     `json:"route_revision"`
	Versions []Version `json:"versions"`
	Replayed bool      `json:"replayed,omitempty"`
}

type Event struct {
	Version Version     `json:"version"`
	Targets []Placement `json:"targets,omitempty"`
}

type Envelope struct {
	First  int64   `json:"first"`
	Last   int64   `json:"last"`
	Events []Event `json:"events"`
}

func (e Envelope) Valid() bool {
	if e.First <= 0 || len(e.Events) == 0 || len(e.Events) > MaxBatch || e.Last < e.First || e.Last-e.First != int64(len(e.Events))-1 {
		return false
	}
	for idx, item := range e.Events {
		if !item.Version.Valid() || item.Version.Sequence != e.First+int64(idx) || len(item.Targets) > 2 {
			return false
		}
		for i, placement := range item.Targets {
			if !placement.Valid() || placement.Site != SiteB || !placement.Span.Contains(item.Version.Key) {
				return false
			}
			if i > 0 && item.Targets[0].ID == placement.ID {
				return false
			}
		}
	}
	return true
}

func EncodeEvent(e Envelope) ([]byte, error) {
	if !e.Valid() {
		return nil, fmt.Errorf("invalid projection envelope")
	}
	return json.Marshal(e)
}

func DecodeEvent(body []byte) (Envelope, error) {
	var envelope Envelope
	if len(body) > 1<<20 {
		return envelope, fmt.Errorf("projection envelope exceeds limit")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&envelope); err != nil {
		return Envelope{}, err
	}
	if dec.More() || !envelope.Valid() {
		return Envelope{}, fmt.Errorf("invalid projection envelope")
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); err == nil {
		return Envelope{}, fmt.Errorf("trailing projection payload")
	}
	if !json.Valid(body) {
		return Envelope{}, fmt.Errorf("malformed projection document")
	}
	return envelope, nil
}

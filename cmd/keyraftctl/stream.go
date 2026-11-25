package main

import (
	"context"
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

type streamOptions struct {
	resume   string
	span     domain.Span
	after    int64
	floor    int64
	ttl      int
	page     int
	keep     bool
	maxPages int
}

type streamHeader struct {
	Kind  string      `json:"kind"`
	View  domain.View `json:"snapshot"`
	After int64       `json:"after"`
	Audit bool        `json:"audit"`
}

type streamTrailer struct {
	Kind     string `json:"kind"`
	Rows     int    `json:"rows"`
	Compared int    `json:"compared,omitempty"`
	LastKey  int64  `json:"last_key"`
	Hash     string `json:"sha256"`
}

type outputStream struct {
	writer io.Writer
	digest hash.Hash
	count  int
	cursor int64
}

func newOutputStream(out io.Writer, after int64) *outputStream {
	return &outputStream{writer: out, digest: sha256.New(), cursor: after}
}

func (s *outputStream) row(v any, key int64) error {
	if key <= s.cursor {
		return fmt.Errorf("out-of-order stream row for key %d", key)
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	line := append(body, '\n')
	n, err := s.writer.Write(line)
	if err != nil {
		return err
	}
	if n != len(line) {
		return io.ErrShortWrite
	}
	s.digest.Write(line)
	s.cursor = key
	s.count++
	return nil
}

func (a cli) stream(ctx context.Context, kind string, args []string) error {
	f := a.flags(kind)
	bounds := withSpan(f)
	resume := f.String("view", "", "resume a pinned view")
	after := f.Int64("after", domain.BeforeFirst, "exclusive cursor in the pinned view")
	floor := f.Int64("minimum", 0, "minimum sequence for a new view")
	ttl := f.Int("ttl", 60, "view lifetime in seconds")
	page := f.Int("page", 100, "rows per HTTP page")
	maxPages := f.Int("pages", 0, "limit this segment to N pages")
	keep := f.Bool("keep", false, "retain view after a complete segment")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *page < 1 || *page > domain.MaxPage || *ttl < 1 || *ttl > registry.MaxTTL ||
		*after < domain.BeforeFirst || *floor < 0 || *maxPages < 0 {
		return errors.New("invalid stream parameters")
	}
	span, err := bounds.span()
	if err != nil {
		return err
	}
	if *resume == "" && *after != domain.BeforeFirst {
		return errors.New("resume cursor requires a pinned view")
	}
	opts := streamOptions{resume: *resume, span: span, after: *after, floor: *floor, ttl: *ttl, page: *page, keep: *keep, maxPages: *maxPages}
	return a.export(ctx, opts, kind == "audit")
}

func (a cli) streamView(ctx context.Context, opts streamOptions) (domain.View, error) {
	if opts.resume != "" {
		return a.client.Renew(ctx, opts.resume, opts.ttl)
	}
	return a.client.Open(ctx, newViewBounds(opts.span, opts.floor, opts.ttl))
}

func (a cli) export(ctx context.Context, opts streamOptions, audit bool) error {
	view, err := a.streamView(ctx, opts)
	if err != nil {
		return err
	}
	if err := withViewID(view); err != nil {
		return err
	}
	header := streamHeader{Kind: "snapshot", View: view, After: opts.after, Audit: audit}
	enc := json.NewEncoder(a.out)
	if err := enc.Encode(header); err != nil {
		return err
	}
	stream := newOutputStream(a.out, opts.after)
	cursor, compared := opts.after, 0
	for i := 0; opts.maxPages == 0 || i < opts.maxPages; i++ {
		if time.Until(view.ExpiresAt) < time.Duration(opts.ttl)*time.Second/3 {
			renewed, err := a.client.Renew(ctx, view.ID, opts.ttl)
			if err != nil {
				return fmt.Errorf("renew view %s after %d: %w", view.ID, cursor, err)
			}
			if !sameView(view, renewed) {
				return errors.New("view changed during renewal")
			}
			view = renewed
		}
		var next *int64
		if audit {
			page, err := a.client.Audit(ctx, view.ID, cursor, opts.page)
			if err != nil {
				return fmt.Errorf("audit view %s after %d: %w", view.ID, cursor, err)
			}
			if err := stream.auditPage(view, page); err != nil {
				return err
			}
			next = page.After
			compared += page.Compared
		} else {
			page, err := a.client.Page(ctx, view.ID, cursor, opts.page)
			if err != nil {
				return fmt.Errorf("read view %s after %d: %w", view.ID, cursor, err)
			}
			if err := stream.versionPage(view, page); err != nil {
				return err
			}
			next = page.After
		}
		if next == nil {
			if !opts.keep {
				if err := a.client.Release(ctx, view.ID); err != nil {
					return err
				}
			}
			return enc.Encode(streamTrailer{Kind: "complete", Rows: stream.count, Compared: compared, LastKey: stream.cursor, Hash: hex.EncodeToString(stream.digest.Sum(nil))})
		}
		if *next <= cursor || !view.Span.Contains(*next) {
			return errors.New("gateway returned a non-advancing cursor")
		}
		cursor = *next
	}
	return enc.Encode(streamTrailer{Kind: "segment", Rows: stream.count, Compared: compared, LastKey: cursor, Hash: hex.EncodeToString(stream.digest.Sum(nil))})
}

func (s *outputStream) versionPage(view domain.View, page domain.Page) error {
	if !sameView(view, page.View) {
		return errors.New("page belongs to another view")
	}
	for _, row := range page.Rows {
		if !view.Span.Contains(row.Key) || row.Sequence > view.AsOf || row.Deleted {
			return fmt.Errorf("row %d falls outside captured view", row.Key)
		}
		entry := struct {
			Kind string         `json:"kind"`
			Row  domain.Version `json:"row"`
		}{"row", row}
		if err := s.row(entry, row.Key); err != nil {
			return err
		}
	}
	if page.After != nil && (len(page.Rows) == 0 || *page.After != s.cursor) {
		return errors.New("page cursor differs from last emitted row")
	}
	return nil
}

func (s *outputStream) auditPage(view domain.View, page registry.Audit) error {
	if !sameView(view, page.View) || page.Compared < len(page.Differences) {
		return errors.New("audit page does not match captured view")
	}
	for _, row := range page.Differences {
		if !view.Span.Contains(row.Key) {
			return fmt.Errorf("audit difference for out-of-view key %d", row.Key)
		}
		entry := struct {
			Kind       string              `json:"kind"`
			Difference registry.Difference `json:"difference"`
		}{"difference", row}
		if err := s.row(entry, row.Key); err != nil {
			return err
		}
	}
	if page.After != nil && *page.After < s.cursor {
		return errors.New("audit cursor precedes emitted differences")
	}
	return nil
}

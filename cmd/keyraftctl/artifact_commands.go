package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"keyraft/internal/domain"
)

func (a cli) checkExport(ctx context.Context, args []string) error {
	f := a.flags("check-export")
	allowSegments := f.Bool("segment", false, "accept a valid incomplete range segment")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 1 {
		return errors.New("usage: check-export [-segment] [export.ndjson]")
	}
	input, close, err := a.file(f.Arg(0))
	if err != nil {
		return err
	}
	defer close()
	source, err := openArtifact(input)
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		_, err := source.next()
		if errors.Is(err, io.EOF) {
			if !*allowSegments && (source.Trailer.Kind != "complete" || source.Header.After != domain.BeforeFirst) {
				return errors.New("artifact covers only a segment of the pinned range")
			}
			return a.print(source.report())
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (a cli) file(name string) (io.Reader, func() error, error) {
	if name == "" || name == "-" {
		return a.input, func() error { return nil }, nil
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, nil, err
	}
	return f, f.Close, nil
}

type snapshotSide struct {
	artifact *artifact
	row      *domain.Version
	label    string
}

func (s *snapshotSide) advance() error {
	entry, err := s.artifact.next()
	if errors.Is(err, io.EOF) {
		if s.artifact.Trailer.Kind != "complete" {
			return fmt.Errorf("%s snapshot is missing trailing pages", s.label)
		}
		s.row = nil
		return nil
	}
	if err != nil {
		return fmt.Errorf("%s snapshot: %w", s.label, err)
	}
	s.row = entry.Row
	return nil
}

type delta struct {
	Kind   string          `json:"kind"`
	Key    int64           `json:"key"`
	Before *domain.Version `json:"before,omitempty"`
	After  *domain.Version `json:"after,omitempty"`
}

type deltaTotal struct {
	Kind          string `json:"kind"`
	Added         int64  `json:"added"`
	Removed       int64  `json:"removed"`
	Revised       int64  `json:"revised"`
	Equal         int64  `json:"equal"`
	LeftSequence  int64  `json:"left_sequence"`
	RightSequence int64  `json:"right_sequence"`
}

func (a cli) diffExports(ctx context.Context, args []string) error {
	if len(args) != 2 || args[0] == "" || args[1] == "" || (args[0] == "-" && args[1] == "-") {
		return errors.New("usage: diff-exports <left.ndjson> <right.ndjson>")
	}
	leftIn, leftClose, err := a.file(args[0])
	if err != nil {
		return err
	}
	defer leftClose()
	rightIn, rightClose, err := a.file(args[1])
	if err != nil {
		return err
	}
	defer rightClose()
	l, err := openArtifact(leftIn)
	if err != nil {
		return fmt.Errorf("left snapshot: %w", err)
	}
	r, err := openArtifact(rightIn)
	if err != nil {
		return fmt.Errorf("right snapshot: %w", err)
	}
	if l.Header.Audit || r.Header.Audit || l.Header.View.Span != r.Header.View.Span ||
		l.Header.After != domain.BeforeFirst || r.Header.After != domain.BeforeFirst {
		return errors.New("diff requires full data exports for the same logical interval")
	}
	before := snapshotSide{artifact: l, label: "left"}
	after := snapshotSide{artifact: r, label: "right"}
	return a.diff(ctx, &before, &after)
}

func (a cli) diff(ctx context.Context, left, right *snapshotSide) error {
	if err := left.advance(); err != nil {
		return err
	}
	if err := right.advance(); err != nil {
		return err
	}
	total := deltaTotal{Kind: "complete", LeftSequence: left.artifact.Header.View.AsOf, RightSequence: right.artifact.Header.View.AsOf}
	output := json.NewEncoder(a.out)
	for left.row != nil || right.row != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		l, r := left.row, right.row
		var difference delta
		switch {
		case r == nil || (l != nil && l.Key < r.Key):
			difference = delta{Kind: "removed", Key: l.Key, Before: l}
			total.Removed++
			if err := left.advance(); err != nil {
				return err
			}
		case l == nil || r.Key < l.Key:
			difference = delta{Kind: "added", Key: r.Key, After: r}
			total.Added++
			if err := right.advance(); err != nil {
				return err
			}
		default:
			if !l.Same(*r) {
				difference = delta{Kind: "revised", Key: l.Key, Before: l, After: r}
				total.Revised++
			} else {
				total.Equal++
			}
			if err := left.advance(); err != nil {
				return err
			}
			if err := right.advance(); err != nil {
				return err
			}
		}
		if difference.Kind != "" {
			if err := output.Encode(difference); err != nil {
				return err
			}
		}
	}
	return output.Encode(total)
}

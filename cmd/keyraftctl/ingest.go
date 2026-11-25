package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"keyraft/internal/domain"
)

const ingestLineLimit = 32 << 10

type inputChunk struct {
	first   int
	last    int
	changes []domain.Change
}

type chunkReader struct {
	scanner *bufio.Scanner
	line    int
}

func newChunkReader(input io.Reader) *chunkReader {
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 4096), ingestLineLimit)
	return &chunkReader{scanner: scan}
}

func (r *chunkReader) next(maximum int) (inputChunk, error) {
	chunk := inputChunk{changes: make([]domain.Change, 0, maximum)}
	for len(chunk.changes) < maximum && r.scanner.Scan() {
		r.line++
		raw := bytes.TrimSpace(r.scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		change, err := parseChange(raw)
		if err != nil {
			return inputChunk{}, fmt.Errorf("line %d: %w", r.line, err)
		}
		if chunk.first == 0 {
			chunk.first = r.line
		}
		chunk.last = r.line
		chunk.changes = append(chunk.changes, change)
	}
	if err := r.scanner.Err(); err != nil {
		return inputChunk{}, fmt.Errorf("read input near line %d: %w", r.line+1, err)
	}
	if len(chunk.changes) == 0 {
		return inputChunk{}, io.EOF
	}
	return chunk, nil
}

func parseChange(raw []byte) (domain.Change, error) {
	var record struct {
		Key        *int64 `json:"key"`
		Value      string `json:"value"`
		Delete     bool   `json:"delete"`
		IfRevision *int64 `json:"if_revision"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&record); err != nil {
		return domain.Change{}, err
	}
	if record.Key == nil {
		return domain.Change{}, errors.New("change is missing a key")
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return domain.Change{}, errors.New("expected one change per line")
	}
	change := domain.Change{Key: *record.Key, Value: record.Value, Delete: record.Delete, IfRevision: record.IfRevision}
	return change, change.Validate()
}

type importOptions struct {
	client  string
	prefix  string
	batch   int
	resume  int
	retries int
}

func (a cli) ingest(ctx context.Context, args []string) error {
	f := a.flags("ingest")
	name := f.String("client", "operator", "client identity")
	prefix := f.String("job", "", "stable import job identity")
	batch := f.Int("batch", 24, "changes per atomic transaction")
	resume := f.Int("resume", 0, "number of already acknowledged batches to verify and skip")
	retries := f.Int("retries", 2, "extra attempts when an acknowledgement is uncertain")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || !domain.Identifier(*name, 48) || !domain.Identifier(*prefix, 64) ||
		*batch < 1 || *batch > domain.MaxBatch || *resume < 0 || *retries < 0 || *retries > 10 {
		return errors.New("usage: ingest -job ID [-client ID] [-batch N] [-resume N] < changes.ndjson")
	}
	opts := importOptions{client: *name, prefix: *prefix, batch: *batch, resume: *resume, retries: *retries}
	return a.importStream(ctx, opts)
}

type importAck struct {
	Kind      string         `json:"kind"`
	Batch     int            `json:"batch"`
	FirstLine int            `json:"first_line"`
	LastLine  int            `json:"last_line"`
	Receipt   domain.Receipt `json:"receipt"`
}

type importSummary struct {
	Kind         string `json:"kind"`
	Batches      int    `json:"batches"`
	Changes      int    `json:"changes"`
	LastSequence int64  `json:"last_sequence"`
}

func (a cli) importStream(ctx context.Context, opts importOptions) error {
	r := newChunkReader(a.input)
	emit := json.NewEncoder(a.out)
	summary := importSummary{Kind: "complete"}
	for ctx.Err() == nil {
		chunk, err := r.next(opts.batch)
		if errors.Is(err, io.EOF) {
			if summary.Batches < opts.resume {
				return fmt.Errorf("input ended at batch %d before resume checkpoint %d", summary.Batches, opts.resume)
			}
			return emit.Encode(summary)
		}
		if err != nil {
			return err
		}
		n := summary.Batches + 1
		req := domain.WriteRequest{Client: opts.client, Request: fmt.Sprintf("%s.%d", opts.prefix, n), Changes: chunk.changes}
		var receipt domain.Receipt
		if n <= opts.resume {
			receipt, err = a.completedBatch(ctx, req)
		} else {
			receipt, err = a.retryWrite(ctx, req, opts.retries)
		}
		if err != nil {
			return fmt.Errorf("import batch %d at lines %d–%d: %w", n, chunk.first, chunk.last, err)
		}
		if n > opts.resume {
			if err := emit.Encode(importAck{Kind: "batch", Batch: n, FirstLine: chunk.first, LastLine: chunk.last, Receipt: receipt}); err != nil {
				return err
			}
		}
		summary.Batches = n
		summary.Changes += len(chunk.changes)
		summary.LastSequence = receipt.Last
	}
	return ctx.Err()
}

func (a cli) retryWrite(ctx context.Context, req domain.WriteRequest, retries int) (domain.Receipt, error) {
	var last error
	for attempt := 0; attempt <= retries; attempt++ {
		result, err := a.client.Write(ctx, req)
		if err == nil {
			return result, nil
		}
		last = err
		var fault *domain.Fault
		if errors.As(err, &fault) && fault.Code != "timeout" && fault.Code != "internal" && fault.Code != "projection_unavailable" {
			return domain.Receipt{}, err
		}
		if attempt == retries {
			break
		}
		if err := sleep(ctx, time.Duration(attempt+1)*120*time.Millisecond); err != nil {
			return domain.Receipt{}, err
		}
	}
	return domain.Receipt{}, last
}

func (a cli) completedBatch(ctx context.Context, req domain.WriteRequest) (domain.Receipt, error) {
	result, err := a.client.Receipt(ctx, req.Client, req.Request)
	if err != nil {
		return domain.Receipt{}, err
	}
	// Compare the original body identity, including CAS conditions, via a safe re-submission.
	replay, err := a.client.Write(ctx, req)
	if err != nil {
		return domain.Receipt{}, err
	}
	if !replay.Replayed || replay.First != result.First || replay.Last != result.Last {
		return domain.Receipt{}, errors.New("import checkpoint no longer identifies the original transaction")
	}
	return replay, nil
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

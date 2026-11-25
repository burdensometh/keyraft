package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

func Recall(ctx context.Context, tx pgx.Tx, req domain.WriteRequest) (domain.Receipt, bool, error) {
	var body []byte
	var fingerprint string
	err := tx.QueryRow(ctx, "SELECT fingerprint,result FROM keyraft_receipts WHERE client=$1 AND request=$2", req.Client, req.Request).
		Scan(&fingerprint, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Receipt{}, false, nil
	}
	if err != nil {
		return domain.Receipt{}, false, err
	}
	if fingerprint != req.Digest() {
		return domain.Receipt{}, false, domain.NewFault("request_conflict", "request identity already has another payload")
	}
	var result domain.Receipt
	if err := json.Unmarshal(body, &result); err != nil {
		return domain.Receipt{}, false, err
	}
	result.Replayed = true
	return result, true, nil
}

func Remember(ctx context.Context, tx pgx.Tx, receipt domain.Receipt, fingerprint string) error {
	body, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO keyraft_receipts(client,request,fingerprint,result) VALUES($1,$2,$3,$4)", receipt.Client, receipt.Request, fingerprint, body)
	return err
}

func Head(ctx context.Context, tx pgx.Tx, key int64) (int64, error) {
	var revision int64
	err := tx.QueryRow(ctx, "SELECT revision FROM keyraft_heads WHERE record_key=$1", key).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return revision, err
}

func Append(ctx context.Context, tx pgx.Tx, v domain.Version) error {
	_, err := tx.Exec(ctx, `INSERT INTO keyraft_versions(record_key,sequence,revision,value,deleted,recorded_at)
 VALUES($1,$2,$3,$4,$5,$6)`, v.Key, v.Sequence, v.Revision, v.Value, v.Deleted, v.Recorded)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO keyraft_heads(record_key,sequence,revision) VALUES($1,$2,$3)
 ON CONFLICT(record_key) DO UPDATE SET sequence=excluded.sequence,revision=excluded.revision`, v.Key, v.Sequence, v.Revision)
	return err
}

func Visible(ctx context.Context, q physical.Queryer, span domain.Span, after, asOf int64, limit int) ([]domain.Version, error) {
	rows, err := q.Query(ctx, `SELECT DISTINCT ON (record_key) record_key,sequence,revision,value,deleted,recorded_at
 FROM keyraft_versions WHERE record_key >= $1 AND record_key < $2 AND record_key > $3 AND sequence <= $4
 ORDER BY record_key,sequence DESC LIMIT $5`, span.Start, span.End, after, asOf, limit)
	if err != nil {
		return nil, err
	}
	return physical.ScanVersions(rows)
}

func (s Store) History(ctx context.Context, key, before int64, limit int) ([]domain.Version, error) {
	rows, err := s.Pool.Query(ctx, `SELECT record_key,sequence,revision,value,deleted,recorded_at FROM keyraft_versions
 WHERE record_key=$1 AND ($2::bigint=0 OR sequence < $2) ORDER BY sequence DESC LIMIT $3`, key, before, limit)
	if err != nil {
		return nil, fmt.Errorf("read catalog history: %w", err)
	}
	return physical.ScanVersions(rows)
}

func (s Store) LookupReceipt(ctx context.Context, client, request string) (domain.Receipt, error) {
	var body []byte
	if err := s.Pool.QueryRow(ctx, "SELECT result FROM keyraft_receipts WHERE client=$1 AND request=$2", client, request).Scan(&body); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Receipt{}, domain.NewFault("not_found", "unknown write receipt")
		}
		return domain.Receipt{}, err
	}
	var r domain.Receipt
	err := json.Unmarshal(body, &r)
	return r, err
}

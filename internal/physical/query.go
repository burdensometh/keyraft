package physical

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
)

const columns = "record_key,sequence,revision,value,deleted,recorded_at"

func argsFor(p domain.Placement, span domain.Span, after int64, asOf int64) []any {
	base := []any{span.Start, span.End, after, asOf}
	if !p.Legacy {
		base = append(base, p.ID)
	}
	return base
}

func visibleQuery(p domain.Placement) string {
	table, placement := "keyraft_range", " AND placement_id=$5"
	if p.Legacy {
		table, placement = "keyraft_legacy", ""
	}
	return fmt.Sprintf(`SELECT DISTINCT ON (record_key) %s FROM %s
 WHERE record_key >= $1 AND record_key < $2 AND record_key > $3 AND sequence <= $4%s
 ORDER BY record_key,sequence DESC`, columns, table, placement)
}

type Selection struct {
	Part           domain.Slice
	After          int64
	AsOf           int64
	Limit          int
	IncludeDeleted bool
}

func Select(ctx context.Context, q Queryer, sel Selection) ([]domain.Version, error) {
	args := argsFor(sel.Part.Owner, sel.Part.Span, sel.After, sel.AsOf)
	args = append(args, sel.Limit)
	deleted := " WHERE NOT deleted"
	if sel.IncludeDeleted {
		deleted = ""
	}
	query := fmt.Sprintf("SELECT %s FROM (%s) visible%s ORDER BY record_key LIMIT $%d",
		columns, visibleQuery(sel.Part.Owner), deleted, len(args))
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return ScanVersions(rows)
}

type Bucket struct {
	Table    string `json:"table"`
	Rows     int64  `json:"rows"`
	Keys     int64  `json:"keys"`
	Bytes    int64  `json:"bytes"`
	FirstKey *int64 `json:"first_key"`
	LastKey  *int64 `json:"last_key"`
}

func Inspect(ctx context.Context, q Queryer, p domain.Placement, span domain.Span) ([]Bucket, error) {
	table, filter, args := "keyraft_legacy", "", []any{span.Start, span.End}
	if !p.Legacy {
		table = "keyraft_range"
		filter = " AND placement_id=$3"
		args = append(args, p.ID)
	}
	query := fmt.Sprintf(`SELECT tableoid::regclass::text,count(*),count(DISTINCT record_key),pg_total_relation_size(tableoid),
 min(record_key),max(record_key) FROM %s WHERE record_key >= $1 AND record_key < $2%s
 GROUP BY tableoid ORDER BY tableoid::regclass::text`, table, filter)
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Bucket, 0)
	for rows.Next() {
		var b Bucket
		if err := rows.Scan(&b.Table, &b.Rows, &b.Keys, &b.Bytes, &b.FirstKey, &b.LastKey); err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

type Removal struct {
	LastKey int64
	Keys    int
	Rows    int64
	Done    bool
}

func Remove(ctx context.Context, tx pgx.Tx, p domain.Placement, span domain.Span, after int64, limit int) (Removal, error) {
	args := []any{span.Start, span.End, after, limit}
	table, scope, pinned := "keyraft_legacy", "", ""
	if !p.Legacy {
		table = "keyraft_range"
		scope = " AND placement_id=$5"
		pinned = " AND dst.placement_id=$5"
		args = append(args, p.ID)
	}
	query := fmt.Sprintf(`WITH keys AS MATERIALIZED (
  SELECT DISTINCT record_key FROM %s WHERE record_key >= $1 AND record_key < $2 AND record_key > $3%s
  ORDER BY record_key LIMIT $4
 ), deleted AS (
  DELETE FROM %s dst USING keys WHERE dst.record_key=keys.record_key%s RETURNING 1
 )
 SELECT COALESCE((SELECT max(record_key) FROM keys),$3),(SELECT count(*) FROM keys),(SELECT count(*) FROM deleted)`,
		table, scope, table, pinned)
	var r Removal
	err := tx.QueryRow(ctx, query, args...).Scan(&r.LastKey, &r.Keys, &r.Rows)
	r.Done = r.Keys < limit
	return r, err
}

func DropEmptyRange(ctx context.Context, tx pgx.Tx, p domain.Placement) error {
	if p.Legacy || p.ID <= 1 {
		return fmt.Errorf("cannot drop time partition through range retirement")
	}
	var hasRows bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM keyraft_range WHERE placement_id=$1)", p.ID).Scan(&hasRows); err != nil {
		return err
	}
	if hasRows {
		return fmt.Errorf("retired range partition %d still contains rows", p.ID)
	}
	_, err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+pgx.Identifier{SanitizeRangeName(p.ID)}.Sanitize())
	return err
}

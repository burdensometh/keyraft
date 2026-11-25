package physical

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
)

type Relation struct {
	Placement      int64      `json:"placement"`
	Name           string     `json:"table"`
	PartitionBound string     `json:"partition_bound"`
	HeapBytes      int64      `json:"heap_bytes"`
	TotalBytes     int64      `json:"total_bytes"`
	EstimatedLive  int64      `json:"estimated_live"`
	EstimatedDead  int64      `json:"estimated_dead"`
	LastAnalyze    *time.Time `json:"last_analyze,omitempty"`
}

type Inventory struct {
	Site          domain.Site `json:"site"`
	Database      string      `json:"database"`
	DatabaseBytes int64       `json:"database_bytes"`
	RelationCount int64       `json:"relation_count"`
	Relations     []Relation  `json:"relations"`
	Next          string      `json:"next,omitempty"`
}

func (s Store) Inventory(ctx context.Context, site domain.Site, after string, limit int) (Inventory, error) {
	if !site.Valid() || limit < 1 || limit > domain.MaxPage || len(after) > 64 {
		return Inventory{}, domain.NewFault("invalid", "invalid inventory site or bounds")
	}
	tx, err := s.Pool(site).BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Inventory{}, err
	}
	defer tx.Rollback(ctx)
	out := Inventory{Site: site, Relations: make([]Relation, 0, limit)}
	err = tx.QueryRow(ctx, `SELECT current_database(),pg_database_size(current_database()),(
  SELECT count(*) FROM pg_inherits WHERE inhparent IN ('keyraft_legacy'::regclass,'keyraft_range'::regclass)
 )`).Scan(&out.Database, &out.DatabaseBytes, &out.RelationCount)
	if err != nil {
		return Inventory{}, err
	}
	rows, err := tx.Query(ctx, `SELECT CASE WHEN i.inhparent='keyraft_legacy'::regclass THEN 1::bigint ELSE p.id END,
 c.relname::text, pg_get_expr(c.relpartbound,c.oid),
 pg_relation_size(c.oid),pg_total_relation_size(c.oid),
 COALESCE(s.n_live_tup,0),COALESCE(s.n_dead_tup,0),
 greatest(s.last_analyze,s.last_autoanalyze)
 FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid
 LEFT JOIN pg_stat_all_tables s ON s.relid=c.oid
 LEFT JOIN keyraft_placements p ON c.relname::text='keyraft_range_'||p.id::text
 WHERE i.inhparent IN ('keyraft_legacy'::regclass,'keyraft_range'::regclass) AND c.relname::text COLLATE "C" > $1
 ORDER BY c.relname::text COLLATE "C" LIMIT $2`, after, limit+1)
	if err != nil {
		return Inventory{}, err
	}
	for rows.Next() {
		if len(out.Relations) == limit {
			out.Next = out.Relations[limit-1].Name
			break
		}
		var r Relation
		if err := rows.Scan(&r.Placement, &r.Name, &r.PartitionBound, &r.HeapBytes, &r.TotalBytes, &r.EstimatedLive, &r.EstimatedDead, &r.LastAnalyze); err != nil {
			rows.Close()
			return Inventory{}, err
		}
		out.Relations = append(out.Relations, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return Inventory{}, err
	}
	return out, tx.Commit(ctx)
}

func (s Store) Bind(ctx context.Context, site domain.Site) error {
	if !site.Valid() {
		return errors.New("invalid physical identity")
	}
	pool := s.Pool(site)
	if _, err := pool.Exec(ctx, "INSERT INTO keyraft_site(singleton,site) VALUES(true,$1) ON CONFLICT DO NOTHING", site); err != nil {
		return err
	}
	var stored domain.Site
	if err := pool.QueryRow(ctx, "SELECT site FROM keyraft_site WHERE singleton").Scan(&stored); err != nil {
		return err
	}
	if stored != site {
		return fmt.Errorf("database already bound to site %s; expected %s", stored, site)
	}
	return nil
}

func ReplayRemoval(ctx context.Context, tx pgx.Tx, move int64, after int64) (Removal, bool, error) {
	var result Removal
	err := tx.QueryRow(ctx, `SELECT last_key,deleted_keys,deleted_rows,done FROM keyraft_retirement_steps
 WHERE move_id=$1 AND after_key=$2`, move, after).Scan(&result.LastKey, &result.Keys, &result.Rows, &result.Done)
	if errors.Is(err, pgx.ErrNoRows) {
		return Removal{}, false, nil
	}
	return result, err == nil, err
}

func RecordRemoval(ctx context.Context, tx pgx.Tx, move int64, after int64, r Removal) error {
	_, err := tx.Exec(ctx, `INSERT INTO keyraft_retirement_steps(move_id,after_key,last_key,deleted_keys,deleted_rows,done)
 VALUES($1,$2,$3,$4,$5,$6)`, move, after, r.LastKey, r.Keys, r.Rows, r.Done)
	return err
}

type VersionFootprint struct {
	Rows             int64  `json:"rows"`
	DistinctKeys     int64  `json:"distinct_keys"`
	Tombstones       int64  `json:"tombstones"`
	EarliestSequence *int64 `json:"earliest_sequence"`
	LatestSequence   *int64 `json:"latest_sequence"`
}

func Footprint(ctx context.Context, q Queryer, p domain.Placement, span domain.Span) (VersionFootprint, error) {
	args := []any{span.Start, span.End}
	table, part := "keyraft_legacy", ""
	if !p.Legacy {
		table, part = "keyraft_range", " AND placement_id=$3"
		args = append(args, p.ID)
	}
	query := fmt.Sprintf(`SELECT count(*),count(DISTINCT record_key),count(*) FILTER(WHERE deleted),min(sequence),max(sequence)
 FROM %s WHERE record_key >= $1 AND record_key < $2%s`, table, part)
	var v VersionFootprint
	err := q.QueryRow(ctx, query, args...).Scan(&v.Rows, &v.DistinctKeys, &v.Tombstones, &v.EarliestSequence, &v.LatestSequence)
	return v, err
}

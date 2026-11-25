package physical

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"keyraft/internal/domain"
)

//go:embed schema.sql
var schema string

type Queryer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Store struct {
	A *pgxpool.Pool
	B *pgxpool.Pool
}

func (s Store) Pool(site domain.Site) *pgxpool.Pool {
	if site == domain.SiteA {
		return s.A
	}
	return s.B
}

func (s Store) Init(ctx context.Context) error {
	for _, site := range []domain.Site{domain.SiteA, domain.SiteB} {
		pool := s.Pool(site)
		if _, err := pool.Exec(ctx, schema); err != nil {
			return fmt.Errorf("initialize physical site %s: %w", site, err)
		}
		if err := s.Bind(ctx, site); err != nil {
			return err
		}
	}
	return nil
}

func SanitizeRangeName(id int64) string {
	return "keyraft_range_" + strconv.FormatInt(id, 10)
}

func PrepareBucket(ctx context.Context, tx pgx.Tx, recorded time.Time) error {
	date := recorded.UTC()
	start := time.Date(date.Year(), date.Month(), 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 1, 0)
	name := "keyraft_legacy_" + start.Format("200601")
	var exists bool
	err := tx.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists)
	if err != nil || exists {
		return err
	}
	_, err = tx.Exec(ctx, fmt.Sprintf("CREATE TABLE %s PARTITION OF keyraft_legacy FOR VALUES FROM ('%s') TO ('%s')",
		pgx.Identifier{name}.Sanitize(), start.Format(time.RFC3339), end.Format(time.RFC3339)))
	return err
}

func (s Store) PreparePlacement(ctx context.Context, a pgx.Tx, p domain.Placement) error {
	if !p.Valid() || p.Legacy {
		return errors.New("invalid destination placement")
	}
	if p.Site == domain.SiteA {
		return preparePlacement(ctx, a, p)
	}
	tx, err := s.B.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := preparePlacement(ctx, tx, p); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func preparePlacement(ctx context.Context, tx pgx.Tx, p domain.Placement) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", -p.ID); err != nil {
		return err
	}
	var stored domain.Span
	err := tx.QueryRow(ctx, "SELECT low_key,high_key FROM keyraft_placements WHERE id=$1", p.ID).Scan(&stored.Start, &stored.End)
	if err == nil {
		if stored != p.Span {
			return errors.New("placement allocation conflicts with the physical partition")
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO keyraft_placements VALUES($1,$2,$3)", p.ID, p.Span.Start, p.Span.End); err != nil {
		return err
	}
	name := pgx.Identifier{SanitizeRangeName(p.ID)}.Sanitize()
	_, err = tx.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s PARTITION OF keyraft_range
 FOR VALUES IN (%d); ALTER TABLE %s ADD CHECK (record_key >= %d AND record_key < %d)`,
		name, p.ID, name, p.Span.Start, p.Span.End))
	return err
}

func Put(ctx context.Context, tx pgx.Tx, p domain.Placement, rows []domain.Version) error {
	for _, row := range rows {
		if err := putVersion(ctx, tx, p, row); err != nil {
			return err
		}
	}
	return nil
}

func putVersion(ctx context.Context, tx pgx.Tx, p domain.Placement, row domain.Version) error {
	if !p.Span.Contains(row.Key) {
		return fmt.Errorf("placement %d cannot contain key %d", p.ID, row.Key)
	}
	if p.Legacy {
		_, err := tx.Exec(ctx, `INSERT INTO keyraft_legacy(record_key,sequence,revision,value,deleted,recorded_at)
   VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, row.Key, row.Sequence, row.Revision, row.Value, row.Deleted, row.Recorded)
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO keyraft_range(placement_id,record_key,sequence,revision,value,deleted,recorded_at)
  VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, p.ID, row.Key, row.Sequence, row.Revision, row.Value, row.Deleted, row.Recorded)
	return err
}

type Scanner interface {
	Scan(...any) error
}

func ScanVersion(row Scanner) (domain.Version, error) {
	var v domain.Version
	err := row.Scan(&v.Key, &v.Sequence, &v.Revision, &v.Value, &v.Deleted, &v.Recorded)
	if err == nil {
		v.Recorded = v.Recorded.UTC()
	}
	return v, err
}

func ScanVersions(rows pgx.Rows) ([]domain.Version, error) {
	defer rows.Close()
	out := make([]domain.Version, 0)
	for rows.Next() {
		row, err := ScanVersion(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

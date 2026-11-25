package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
)

func SaveView(ctx context.Context, tx pgx.Tx, v domain.View) error {
	if err := v.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO keyraft_views(id,as_of,expires_at,document) VALUES($1,$2,$3,$4)", v.ID, v.AsOf, v.ExpiresAt, raw); err != nil {
		return err
	}
	for _, part := range v.Parts {
		_, err := tx.Exec(ctx, "INSERT INTO keyraft_view_parts(view_id,low_key,high_key,placement_id) VALUES($1,$2,$3,$4)",
			v.ID, part.Span.Start, part.Span.End, part.Owner.ID)
		if err != nil {
			return err
		}
	}
	return nil
}

func LoadView(ctx context.Context, tx pgx.Tx, id string, forUpdate bool) (domain.View, error) {
	query := "SELECT document,expires_at FROM keyraft_views WHERE id=$1 AND expires_at > clock_timestamp() FOR SHARE"
	if forUpdate {
		query = "SELECT document,expires_at FROM keyraft_views WHERE id=$1 AND expires_at > clock_timestamp() FOR UPDATE"
	}
	var body []byte
	var expires time.Time
	err := tx.QueryRow(ctx, query, id).Scan(&body, &expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.View{}, domain.NewFault("view_gone", "read view released or expired")
	}
	if err != nil {
		return domain.View{}, err
	}
	var view domain.View
	if err := json.Unmarshal(body, &view); err != nil {
		return domain.View{}, err
	}
	view.ExpiresAt = expires.UTC()
	return view, view.Validate()
}

func ExtendView(ctx context.Context, tx pgx.Tx, view domain.View) error {
	_, err := tx.Exec(ctx, "UPDATE keyraft_views SET expires_at=$1 WHERE id=$2", view.ExpiresAt, view.ID)
	return err
}

func ReleaseView(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, "DELETE FROM keyraft_views WHERE id=$1", id)
	return err
}

func CountViews(ctx context.Context, tx pgx.Tx, span domain.Span, placement int64) (int64, error) {
	var count int64
	err := tx.QueryRow(ctx, `SELECT count(DISTINCT v.id) FROM keyraft_views v JOIN keyraft_view_parts p ON p.view_id=v.id
 WHERE expires_at > clock_timestamp() AND placement_id=$1 AND low_key < $2 AND high_key > $3`,
		placement, span.End, span.Start).Scan(&count)
	return count, err
}

func SweepViews(ctx context.Context, tx pgx.Tx, limit int) (int64, error) {
	tag, err := tx.Exec(ctx, `DELETE FROM keyraft_views WHERE id IN (
 SELECT id FROM keyraft_views WHERE expires_at<=clock_timestamp() ORDER BY expires_at,id LIMIT $1 FOR UPDATE SKIP LOCKED
 )`, limit)
	return tag.RowsAffected(), err
}

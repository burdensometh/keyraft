package catalog

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

func Allocate(ctx context.Context, tx pgx.Tx) (int64, error) {
	var seed int64
	err := tx.QueryRow(ctx, "SELECT nextval('keyraft_placement_ids')").Scan(&seed)
	return seed, err
}

func InsertMove(ctx context.Context, tx pgx.Tx, m domain.Move) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO keyraft_moves(id,phase,document) VALUES($1,$2,$3)", m.ID, m.Phase, body)
	return err
}

func UpdateMove(ctx context.Context, tx pgx.Tx, m domain.Move) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, "UPDATE keyraft_moves SET phase=$2,document=$3 WHERE id=$1", m.ID, m.Phase, body)
	if err == nil && tag.RowsAffected() != 1 {
		return domain.NewFault("not_found", "unknown migration")
	}
	return err
}

func ActiveMove(ctx context.Context, q physical.Queryer) (*domain.Move, error) {
	m, err := readMove(q.QueryRow(ctx, `SELECT document FROM keyraft_moves
 WHERE phase IN ('copying','copied','verified','cutover')`))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

func FindMove(ctx context.Context, q physical.Queryer, id int64) (domain.Move, error) {
	m, err := readMove(q.QueryRow(ctx, "SELECT document FROM keyraft_moves WHERE id=$1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Move{}, domain.NewFault("not_found", "unknown migration")
	}
	return m, err
}

func readMove(row physical.Scanner) (domain.Move, error) {
	var raw []byte
	if err := row.Scan(&raw); err != nil {
		return domain.Move{}, err
	}
	var m domain.Move
	err := json.Unmarshal(raw, &m)
	return m, err
}

func (s Store) MoveHistory(ctx context.Context, before int64, limit int) ([]domain.Move, error) {
	rows, err := s.Pool.Query(ctx, "SELECT document FROM keyraft_moves WHERE ($1::bigint=0 OR id<$1) ORDER BY id DESC LIMIT $2", before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]domain.Move, 0)
	for rows.Next() {
		move, err := readMove(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, move)
	}
	return result, rows.Err()
}

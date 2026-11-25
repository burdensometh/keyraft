package catalog

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"keyraft/internal/domain"
)

//go:embed schema.sql
var schema string

type Store struct {
	Pool *pgxpool.Pool
}

func (s Store) Init(ctx context.Context) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, schema); err != nil {
		return fmt.Errorf("initialize catalog schema: %w", err)
	}
	route := domain.Route{Revision: 1, Slices: []domain.Slice{{Span: domain.Whole(), Owner: domain.Legacy()}}}
	body, err := json.Marshal(route)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO keyraft_state(singleton,route_revision,route) VALUES(true,1,$1) ON CONFLICT DO NOTHING", body); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO keyraft_route_history(revision,document) VALUES(1,$1) ON CONFLICT DO NOTHING", body); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type State struct {
	Committed int64        `json:"committed"`
	Route     domain.Route `json:"route"`
}

func GetState(ctx context.Context, tx pgx.Tx, exclusive bool) (State, error) {
	var state State
	var body []byte
	var revision int64
	query := "SELECT committed,route_revision,route FROM keyraft_state WHERE singleton FOR SHARE"
	if exclusive {
		query = "SELECT committed,route_revision,route FROM keyraft_state WHERE singleton FOR UPDATE"
	}
	if err := tx.QueryRow(ctx, query).Scan(&state.Committed, &revision, &body); err != nil {
		return State{}, err
	}
	if err := json.Unmarshal(body, &state.Route); err != nil {
		return State{}, err
	}
	if state.Route.Revision != revision {
		return State{}, fmt.Errorf("route version mismatch")
	}
	return state, state.Route.Validate()
}

func PublishRoute(ctx context.Context, tx pgx.Tx, route domain.Route) error {
	if err := route.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(route)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE keyraft_state SET route_revision=$1,route=$2 WHERE singleton", route.Revision, body); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO keyraft_route_history(revision,document) VALUES($1,$2)", route.Revision, body)
	return err
}

func (s Store) RouteHistory(ctx context.Context, before int64, limit int) ([]domain.Route, error) {
	rows, err := s.Pool.Query(ctx, `SELECT document FROM keyraft_route_history WHERE ($1::bigint=0 OR revision<$1)
 ORDER BY revision DESC LIMIT $2`, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]domain.Route, 0)
	for rows.Next() {
		var body []byte
		var r domain.Route
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		if err := r.Validate(); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func SetCommitted(ctx context.Context, tx pgx.Tx, seq int64) error {
	_, err := tx.Exec(ctx, "UPDATE keyraft_state SET committed=$1 WHERE singleton", seq)
	return err
}

func Now(ctx context.Context, tx pgx.Tx) (int64, error) {
	var microseconds int64
	err := tx.QueryRow(ctx, "SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint").Scan(&microseconds)
	return microseconds, err
}

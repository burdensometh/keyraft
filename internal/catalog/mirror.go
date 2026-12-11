package catalog

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

// MirrorRow is one committed version still owed to a placement on the
// original home of a cut-over migration.
type MirrorRow struct {
	Placement domain.Placement
	Version   domain.Version
}

// EnqueueMirror defers a version destined for the original home inside the
// commit transaction, so a refusing old home cannot block the new owner.
func EnqueueMirror(ctx context.Context, tx pgx.Tx, p domain.Placement, v domain.Version) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO keyraft_mirror_backlog(sequence,placement_id,placement,record_key,revision,value,deleted,recorded_at)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, v.Sequence, p.ID, body, v.Key, v.Revision, v.Value, v.Deleted, v.Recorded)
	return err
}

// MirrorPending counts the committed versions not yet replayed to a placement.
func MirrorPending(ctx context.Context, q physical.Queryer, placementID int64) (int64, error) {
	var pending int64
	err := q.QueryRow(ctx, "SELECT count(*) FROM keyraft_mirror_backlog WHERE placement_id=$1", placementID).Scan(&pending)
	return pending, err
}

// DiscardMirror drops every deferred version for a placement. Finishing a
// migration closes the rollback window, so the original home no longer needs
// them and its placement is about to be cleaned up.
func DiscardMirror(ctx context.Context, tx pgx.Tx, placementID int64) error {
	_, err := tx.Exec(ctx, "DELETE FROM keyraft_mirror_backlog WHERE placement_id=$1", placementID)
	return err
}

// NextMirror locks the oldest pending batch in commit sequence order.
func NextMirror(ctx context.Context, tx pgx.Tx, limit int) ([]MirrorRow, error) {
	rows, err := tx.Query(ctx, `SELECT placement,record_key,sequence,revision,value,deleted,recorded_at
 FROM keyraft_mirror_backlog ORDER BY sequence LIMIT $1 FOR UPDATE`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]MirrorRow, 0)
	for rows.Next() {
		var row MirrorRow
		var body []byte
		if err := rows.Scan(&body, &row.Version.Key, &row.Version.Sequence, &row.Version.Revision,
			&row.Version.Value, &row.Version.Deleted, &row.Version.Recorded); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(body, &row.Placement); err != nil {
			return nil, fmt.Errorf("decode mirrored placement: %w", err)
		}
		row.Version.Recorded = row.Version.Recorded.UTC()
		out = append(out, row)
	}
	return out, rows.Err()
}

// DeleteMirror removes replayed versions from the backlog.
func DeleteMirror(ctx context.Context, tx pgx.Tx, sequences []int64) error {
	_, err := tx.Exec(ctx, "DELETE FROM keyraft_mirror_backlog WHERE sequence = ANY($1)", sequences)
	return err
}

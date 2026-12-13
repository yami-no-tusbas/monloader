package ptr

import "context"

type BulkAddState struct {
	Tag, State string
}

// BulkAddStates reads queue and ledger in the same SQLite statement.
func (s *ContribStore) BulkAddStates(ctx context.Context, hash []byte, covered int64) ([]BulkAddState, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT tag, CASE WHEN status='uncertain' THEN 'unknown' ELSE 'queued' END
		FROM contrib_items WHERE kind = ? AND hash = ?
		UNION ALL
		SELECT tag, CASE
			WHEN outcome IN (?, ?) THEN 'ineligible'
			WHEN committed_at > ? AND outcome IN (?,?) THEN 'sent'
			ELSE 'unknown'
		END
		FROM contrib_log WHERE kind = ? AND hash = ?
		UNION ALL
		SELECT spelling, 'unknown' FROM contrib_batch_attempts WHERE hash=? AND state=?`,
		ContribMappingAdd, hash, OutcomeNotTaken, OutcomeRescinded, covered, OutcomeApplied, OutcomeAcknowledged, ContribMappingAdd, hash,
		hash, BatchAccepted)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var states []BulkAddState
	for rows.Next() {
		var row BulkAddState
		if err := rows.Scan(&row.Tag, &row.State); err != nil {
			return nil, err
		}
		states = append(states, row)
	}
	return states, rows.Err()
}

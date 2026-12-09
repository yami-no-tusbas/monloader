package ptr

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

const batchAttemptSchema = `
CREATE TABLE IF NOT EXISTS contrib_batch_attempts (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, destination TEXT NOT NULL, account TEXT NOT NULL,
 hash BLOB NOT NULL, md5 TEXT NOT NULL, spelling TEXT NOT NULL, ideal TEXT NOT NULL,
 source TEXT NOT NULL, post_id TEXT NOT NULL, verified_at INTEGER NOT NULL,
 state TEXT NOT NULL, item_id INTEGER, started_at INTEGER NOT NULL, diagnostic TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS contrib_batch_attempt_items ON contrib_batch_attempts(item_id) WHERE item_id IS NOT NULL;
`

type BatchMappingAttempt struct {
	ID, Scope, SHA256, MD5        string
	Spelling, Ideal, Site, PostID string
	Target                        contract.PTRBatchTarget
	VerifiedAt                    time.Time
}

const (
	BatchUnknown  = "indeterminate"
	BatchAccepted = "accepted"
	BatchRejected = "rejected"
)

func (s *ContribStore) BatchMappingState(ctx context.Context, attemptID string) (string, error) {
	var state string
	err := s.db.QueryRowContext(ctx, "SELECT state FROM contrib_batch_attempts WHERE id=?", attemptID).Scan(&state)
	return state, err
}

// BeginBatchMapping hands the mapping to the sender and persists its
// indeterminate state in one transaction. No manual queue can claim that row.
// The caller must verify the PTR state and provenance against revision first.
func (s *ContribStore) BeginBatchMapping(ctx context.Context, revision int64, a BatchMappingAttempt) error {
	hash, err := hex.DecodeString(a.SHA256)
	md5, md5Err := hex.DecodeString(a.MD5)
	if err != nil || len(hash) != 32 || md5Err != nil || len(md5) != 16 || a.ID == "" || a.Scope == "" ||
		a.Target.Repository == "" || a.Target.Account == "" || a.Spelling == "" ||
		a.Ideal == "" || a.Site == "" || a.PostID == "" || a.VerifiedAt.IsZero() {
		return errors.New("invalid PTR batch mapping intent")
	}
	return s.withRevision(ctx, revision, func(tx *sql.Tx) error {
		now := time.Now()
		if a.VerifiedAt.Before(now.Add(-5*time.Minute)) || a.VerifiedAt.After(now.Add(time.Minute)) {
			return errors.New("mapping attestation expired before recording the send intent")
		}
		var reserved bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM contrib_reservations
			WHERE hash=? AND ideal=? AND expires>?)`, hash, a.Ideal, now.Unix()).Scan(&reserved); err != nil {
			return err
		}
		if reserved {
			return ErrContribReserved
		}
		item, err := tx.ExecContext(ctx, `INSERT INTO contrib_items(kind,tag,hash,origin,status,error,created_at)
			VALUES(?,?,?,'confirmed PTR batch','uncertain','Remote acceptance is unknown; reconcile before retrying',?)`,
			ContribMappingAdd, a.Spelling, hash, now.Unix())
		if err != nil {
			return err
		}
		id, err := item.LastInsertId()
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO contrib_canonical(hash,ideal,item_id) VALUES(?,?,?)`, hash, a.Ideal, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO contrib_emission(item_id,destination,started_at,attempt)
			VALUES(?,?,?,?)`, id, a.Target.Repository, now.Unix(), a.ID); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO contrib_batch_attempts
			(id,scope,destination,account,hash,md5,spelling,ideal,source,post_id,verified_at,state,item_id,started_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, a.ID, a.Scope, a.Target.Repository, a.Target.Account,
			hash, a.MD5, a.Spelling, a.Ideal, a.Site, a.PostID, a.VerifiedAt.Unix(), BatchUnknown, id, now.Unix())
		return err
	})
}

// ResolveBatchMapping stores an observed result. The indeterminate state is
// retained if any write fails, so a restart cannot authorize another POST.
// A present mapping from an index snapshot cannot resolve an earlier attempt.
func (s *ContribStore) ResolveBatchMapping(ctx context.Context, attemptID, state, diagnostic string) error {
	if state != BatchAccepted && state != BatchRejected {
		return errors.New("a definite send outcome is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var item ContribItem
	err = tx.QueryRowContext(ctx, `SELECT i.id,i.kind,i.tag,i.hash,i.reason FROM contrib_batch_attempts b
		JOIN contrib_items i ON i.id=b.item_id JOIN contrib_emission e ON e.item_id=i.id AND e.attempt=b.id
		WHERE b.id=? AND b.state=? AND i.status='uncertain'`, attemptID, BatchUnknown).
		Scan(&item.ID, &item.Kind, &item.Tag, &item.Hash, &item.Reason)
	if err != nil {
		return err
	}
	switch state {
	case BatchAccepted:
		if _, err := completeContribution(tx, item); err != nil {
			return err
		}
	case BatchRejected:
		if _, err := tx.ExecContext(ctx, "DELETE FROM contrib_items WHERE id=?", item.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM contrib_emission WHERE item_id=?", item.ID); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE contrib_batch_attempts SET state=?, diagnostic=?, item_id=NULL
		WHERE id=?`, state, diagnostic, attemptID); err != nil {
		return err
	}
	return tx.Commit()
}

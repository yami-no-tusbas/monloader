package ptr

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
)

const batchAttemptSchema = `
CREATE TABLE IF NOT EXISTS contrib_batch_attempts (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, destination TEXT NOT NULL, account TEXT NOT NULL,
 hash BLOB NOT NULL, md5 TEXT NOT NULL, spelling TEXT NOT NULL, ideal TEXT NOT NULL,
 source TEXT NOT NULL, post_id TEXT NOT NULL, verified_at INTEGER NOT NULL,
 state TEXT NOT NULL, item_id INTEGER, started_at INTEGER NOT NULL, diagnostic TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS contrib_batch_attempt_items ON contrib_batch_attempts(item_id) WHERE item_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS contrib_batch_attempt_hash ON contrib_batch_attempts(hash,state);
CREATE TABLE IF NOT EXISTS contrib_batch_authorizations (
 operation TEXT PRIMARY KEY, scope TEXT NOT NULL, mapping TEXT NOT NULL, authorized_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS contrib_repository_pacing (
 destination TEXT PRIMARY KEY, ready_at INTEGER NOT NULL
);
`

type BatchMappingAttempt struct {
	ID, Scope, SHA256, MD5        string
	Spelling, Ideal, Site, PostID string
	Target                        contract.PTRBatchTarget
	VerifiedAt                    time.Time
}

const (
	BatchUnknown  = "indeterminate"
	BatchAccepted = OutcomeAcknowledged
	BatchRejected = "rejected"
	BatchPresent  = "present"
)

func (s *ContribStore) BatchMappingState(ctx context.Context, attemptID string) (string, error) {
	var state string
	err := s.db.QueryRowContext(ctx, "SELECT state FROM contrib_batch_attempts WHERE id=?", attemptID).Scan(&state)
	return state, err
}

func (s *ContribStore) MatchBatchMapping(ctx context.Context, req contract.PTRBatchMappingRequest) (string, error) {
	var state string
	var match bool
	err := s.db.QueryRowContext(ctx, `SELECT state,(scope=? AND destination=? AND account=? AND lower(hex(hash))=?
		AND md5=? AND spelling=? AND ideal=? AND source=? AND post_id=?)
		FROM contrib_batch_attempts WHERE id=?`, req.Scope, req.Target.Repository, req.Target.Account,
		req.SHA256, req.MD5, req.Spelling, req.Ideal, req.Site, req.PostID, req.Operation).Scan(&state, &match)
	if err == nil && !match {
		return "", errors.New("operation does not identify the original confirmed mapping")
	}
	return state, err
}

func (s *ContribStore) RecordedBatchMapping(ctx context.Context, operation, scope string, target contract.PTRBatchTarget) (string, error) {
	var state string
	err := s.db.QueryRowContext(ctx, `SELECT state FROM contrib_batch_attempts WHERE id=? AND scope=? AND destination=? AND account=?`,
		operation, scope, target.Repository, target.Account).Scan(&state)
	return state, err
}

func (s *ContribStore) RecordBatchPresence(ctx context.Context, revision int64, req contract.PTRBatchMappingRequest) error {
	hash, err := hex.DecodeString(req.SHA256)
	if err != nil || len(hash) != 32 {
		return errors.New("invalid mapping hash")
	}
	return s.withRevision(ctx, revision, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO contrib_batch_attempts
			(id,scope,destination,account,hash,md5,spelling,ideal,source,post_id,verified_at,state,started_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`, req.Operation, req.Scope, req.Target.Repository, req.Target.Account,
			hash, req.MD5, req.Spelling, req.Ideal, req.Site, req.PostID, req.VerifiedAt.Unix(), BatchPresent, time.Now().Unix())
		return err
	})
}

// TakeContributionSlot is shared by manual and confirmed-batch senders.
// The repository-wide limit also applies across accounts and restarts.
func (s *ContribStore) TakeContributionSlot(ctx context.Context, destination string, interval time.Duration) (time.Duration, error) {
	now := time.Now()
	var taken int64
	err := s.db.QueryRowContext(ctx, `INSERT INTO contrib_repository_pacing(destination,ready_at)
		VALUES(?,?) ON CONFLICT(destination) DO UPDATE SET ready_at=excluded.ready_at
		WHERE contrib_repository_pacing.ready_at<=? RETURNING ready_at`,
		destination, now.Add(interval).UnixMilli(), now.UnixMilli()).Scan(&taken)
	if err == nil {
		return 0, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	var next int64
	if err := s.db.QueryRowContext(ctx, "SELECT ready_at FROM contrib_repository_pacing WHERE destination=?", destination).Scan(&next); err != nil {
		return 0, err
	}
	return max(time.Until(time.UnixMilli(next)), time.Millisecond), nil
}

func (s *ContribStore) PostponeContributionSlot(ctx context.Context, destination string, until time.Time) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO contrib_repository_pacing(destination,ready_at) VALUES(?,?)
		ON CONFLICT(destination) DO UPDATE SET ready_at=max(ready_at,excluded.ready_at)`, destination, until.UnixMilli())
	return err
}

func (s *ContribStore) ContributionDelay(ctx context.Context, scope string) (time.Duration, error) {
	var ready int64
	err := s.db.QueryRowContext(ctx, "SELECT ready_at FROM contrib_repository_pacing WHERE destination=?", scope).Scan(&ready)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return max(time.Until(time.UnixMilli(ready)), 0), nil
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
		return beginBatchMapping(ctx, tx, a, hash)
	})
}

func beginBatchMapping(ctx context.Context, tx *sql.Tx, a BatchMappingAttempt, hash []byte) error {
	if err := checkDelegatedBatchControl(ctx, tx, a.ID); err != nil {
		return err
	}
	now := time.Now()
	if a.VerifiedAt.Before(now.Add(-contract.PTRSourceLifetime)) || a.VerifiedAt.After(now.Add(time.Minute)) {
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
	if err = resolveMapping(ctx, tx, attemptID, state, diagnostic, time.Now().Unix()); err != nil {
		return err
	}
	return tx.Commit()
}

// ResolveNativeBlock persists one definitive reply. The retry boundary contains
// only local SQL. Unknown replies must never enter this path.
func (s *ContribStore) ResolveNativeBlock(parent context.Context, ids []string, state, note string) error {
	at := time.Now().Unix()
	if len(ids) == 0 || (state != BatchAccepted && state != BatchRejected) {
		return ErrBatchAuthorization
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	// Three SQLite busy waits (10s each) plus room for the bounded fragment.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 35*time.Second)
	defer cancel()
	for attempt := 1; ; attempt++ {
		err = s.commitNativeReply(ctx, ids, string(raw), state, note, at)
		if err == nil {
			return nil
		}
		if !retryablePersistence(err) || attempt >= 3 {
			return fmt.Errorf("saving native reply (attempt %d): %w", attempt, err)
		}
		logx.Warnf("contrib: transient local SQLite contention saving %d results, retry %d", len(ids), attempt)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

func retryablePersistence(err error) bool {
	var driverErr interface{ Code() int }
	if !errors.As(err, &driverErr) {
		return false
	}
	switch driverErr.Code() & 255 {
	case 5, 6:
		return true // SQLITE_BUSY, SQLITE_LOCKED and extended codes
	}
	return false
}

func (s *ContribStore) commitNativeReply(ctx context.Context, ids []string, raw, state, note string, at int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Start as a writer without changing any row. A deferred read-to-write
	// upgrade can return SQLITE_BUSY immediately even with a busy timeout.
	if _, err = tx.ExecContext(ctx, "UPDATE contrib_batch_attempts SET state=state WHERE 0"); err != nil {
		return err
	}
	var exact bool
	err = tx.QueryRowContext(ctx, `SELECT count(*)=? AND count(DISTINCT m.operation)=? AND count(DISTINCT m.block_id)=1
 AND count(*)=(SELECT count(*) FROM ptr_native_block_members WHERE block_id=(SELECT block_id FROM ptr_native_block_members WHERE operation=?))
 FROM json_each(?) r JOIN ptr_native_block_members m ON m.operation=r.value
 JOIN ptr_native_blocks b ON b.id=m.block_id
 JOIN contrib_batch_attempts a ON a.id=m.operation AND a.scope=b.scope AND a.account=b.account AND a.destination=b.destination
 JOIN ptr_delegated_items i ON i.operation=m.operation AND i.scope=b.scope
 WHERE a.state=?`, len(ids), len(ids), ids[0], raw, BatchUnknown).Scan(&exact)
	if err != nil {
		return err
	}
	if !exact {
		return ErrBatchAuthorization
	}
	for _, id := range ids {
		if err = resolveMapping(ctx, tx, id, state, note, at); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func resolveMapping(ctx context.Context, tx *sql.Tx, attemptID, state, diagnostic string, at int64) error {
	var err error
	var item ContribItem
	var destination string
	err = tx.QueryRowContext(ctx, `SELECT i.id,i.kind,i.tag,i.hash,i.reason,b.destination FROM contrib_batch_attempts b
		JOIN contrib_items i ON i.id=b.item_id JOIN contrib_emission e ON e.item_id=i.id AND e.attempt=b.id
		WHERE b.id=? AND b.state=? AND i.status='uncertain'`, attemptID, BatchUnknown).
		Scan(&item.ID, &item.Kind, &item.Tag, &item.Hash, &item.Reason, &destination)
	if err != nil {
		return err
	}
	switch state {
	case BatchAccepted:
		logID, err := completeContributionAt(tx, item, OutcomeAcknowledged, destination, at)
		if err != nil {
			return err
		}
		if err := rememberContributionDestination(tx, logID, destination); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO ptr_delegated_receipts(operation,log_id) SELECT operation,? FROM ptr_delegated_items WHERE operation=?", logID, attemptID); err != nil {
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
	updated, err := tx.ExecContext(ctx, `UPDATE contrib_batch_attempts SET state=?, diagnostic=?, item_id=NULL
		WHERE id=? AND state=?`, state, diagnostic, attemptID, BatchUnknown)
	if err != nil {
		return err
	}
	if n, err := updated.RowsAffected(); err != nil || n != 1 {
		return ErrBatchAuthorization
	}
	return nil
}

package ptr

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

const nativeBatchSchema = `
CREATE TABLE IF NOT EXISTS ptr_native_batches (
 scope TEXT PRIMARY KEY REFERENCES ptr_delegated_batches(scope), accepted_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS ptr_native_checks (
 operation TEXT PRIMARY KEY REFERENCES ptr_delegated_items(operation),
 code TEXT NOT NULL, event_at INTEGER NOT NULL, retries INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS ptr_native_blocks (
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, destination TEXT NOT NULL,
 account TEXT NOT NULL, started_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ptr_native_block_members (
 operation TEXT PRIMARY KEY, block_id TEXT NOT NULL REFERENCES ptr_native_blocks(id),
 position INTEGER NOT NULL, UNIQUE(block_id,position)
);
CREATE TABLE IF NOT EXISTS contrib_log_destinations (log_id INTEGER PRIMARY KEY, destination TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS contrib_prune_destination AFTER DELETE ON contrib_log
 BEGIN DELETE FROM contrib_log_destinations WHERE log_id=OLD.id; END;
`

func (s *ContribStore) StampNativeAcceptance(ctx context.Context, scope string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE ptr_native_batches SET accepted_at=? WHERE scope=? AND accepted_at=0", time.Now().UnixMilli(), scope)
	return err
}

func (s *ContribStore) NativeReadyScopes(ctx context.Context) ([]string, error) {
	return queryAll(ctx, s.db, func(scope *string) []any { return []any{scope} }, `SELECT b.scope
		FROM ptr_delegated_batches b JOIN ptr_native_batches n USING(scope)
		WHERE b.control='active' AND n.accepted_at>0 AND EXISTS(
		 SELECT 1 FROM ptr_delegated_items i WHERE i.scope=b.scope AND i.state='pending' AND i.ready_at<=?
		 AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=i.operation))
		ORDER BY b.confirmed_at,b.scope`, time.Now().Unix())
}

type NativeBatchWork struct {
	Scope, Peer string
	Target      contract.PTRBatchTarget
	AcceptedAt  int64
	Version     int
	Members     []contract.PTRBatchMember
}

func (s *ContribStore) NativeBatchWork(ctx context.Context, scope string) (NativeBatchWork, error) {
	w := NativeBatchWork{Scope: scope}
	var target string
	err := s.db.QueryRowContext(ctx, `SELECT b.peer,json_extract(b.manifest,'$.target'),n.accepted_at,coalesce(json_extract(b.manifest,'$.version'),0)
		FROM ptr_delegated_batches b JOIN ptr_native_batches n USING(scope)
		WHERE scope=? AND b.control='active' AND n.accepted_at>0`, scope).Scan(&w.Peer, &target, &w.AcceptedAt, &w.Version)
	if err != nil {
		return w, err
	}
	if err := json.Unmarshal([]byte(target), &w.Target); err != nil {
		return w, err
	}
	raw, err := queryAll(ctx, s.db, func(v *string) []any { return []any{v} }, `SELECT i.member FROM ptr_delegated_items i
		WHERE scope=? AND state='pending' AND ready_at<=? AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=i.operation)
		ORDER BY i.position LIMIT 300`, scope, time.Now().Unix())
	if err != nil {
		return w, err
	}
	for _, data := range raw {
		var m contract.PTRBatchMember
		if err := json.Unmarshal([]byte(data), &m); err != nil {
			return w, err
		}
		w.Members = append(w.Members, m)
	}
	return w, nil
}

// BeginNativeBlock records the exact membership and each canonical intent
// in one transaction. A competing processor or a control change rolls all back.
func (s *ContribStore) BeginNativeBlock(ctx context.Context, revision int64, block string, reqs []contract.PTRBatchMappingRequest) error {
	if len(reqs) == 0 {
		return errors.New("empty PTR contribution block")
	}
	first := reqs[0]
	return s.withRevision(ctx, revision, func(tx *sql.Tx) error {
		// Resolve the immutable destination once, under the same writer lock.
		// Re-parsing the complete manifest for each operation scales quadratically.
		var repository, account string
		var version int
		err := tx.QueryRowContext(ctx, `SELECT json_extract(b.manifest,'$.target.repository'),
			json_extract(b.manifest,'$.target.account'),coalesce(json_extract(b.manifest,'$.version'),0)
			FROM ptr_delegated_batches b JOIN ptr_native_batches n USING(scope)
			WHERE b.scope=? AND b.control='active' AND n.accepted_at>0`, first.Scope).Scan(&repository, &account, &version)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrDelegatedBatchStopped
		}
		if err != nil {
			return err
		}
		if first.Target.Repository != repository || first.Target.Account != account {
			return ErrBatchAuthorization
		}

		if _, err := tx.ExecContext(ctx, `INSERT INTO ptr_native_blocks(id,scope,destination,account,started_at)
			VALUES(?,?,?,?,?)`, block, first.Scope, first.Target.Repository, first.Target.Account, time.Now().UnixMilli()); err != nil {
			return err
		}
		for pos, req := range reqs {
			if req.Scope != first.Scope || req.Target != first.Target {
				return ErrBatchAuthorization
			}
			var raw string
			err := tx.QueryRowContext(ctx, `SELECT member FROM ptr_delegated_items
				WHERE operation=? AND scope=? AND state='pending'`,
				req.Operation, req.Scope).Scan(&raw)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrDelegatedBatchStopped
			}
			if err != nil {
				return err
			}
			var member contract.PTRBatchMember
			if err := json.Unmarshal([]byte(raw), &member); err != nil {
				return err
			}
			now := time.Now()
			issue := member.Evidence.Issue(now)
			if !member.Matches(req) ||
				(issue != "" && !(version == contract.PTRRenewableManifest && issue == contract.PTRProofExpired)) ||
				!strings.EqualFold(req.MD5, member.Evidence.MD5) {
				return ErrBatchAuthorization
			}
			if version == contract.PTRRenewableManifest {
				fresh := *member.Evidence
				fresh.VerifiedAt = req.VerifiedAt
				if req.VerifiedAt.Before(member.Evidence.VerifiedAt) || !fresh.Fresh(now) {
					return ErrBatchAuthorization
				}
			} else if !req.VerifiedAt.Equal(member.Evidence.VerifiedAt) {
				return ErrBatchAuthorization
			}
			hash, err := hex.DecodeString(req.SHA256)
			if err != nil || len(hash) != 32 {
				return ErrBatchAuthorization
			}
			a := BatchMappingAttempt{ID: req.Operation, Scope: req.Scope, Target: req.Target, SHA256: req.SHA256, MD5: req.MD5,
				Spelling: req.Spelling, Ideal: req.Ideal, Site: req.Site, PostID: req.PostID, VerifiedAt: req.VerifiedAt}
			if err := beginBatchMapping(ctx, tx, a, hash); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO ptr_native_checks(operation,code,event_at) VALUES(?,?,?)
				ON CONFLICT(operation) DO UPDATE SET code=excluded.code,event_at=excluded.event_at`,
				req.Operation, contract.PTRProofValid, now.Unix()); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO ptr_native_block_members(operation,block_id,position) VALUES(?,?,?)", req.Operation, block, pos); err != nil {
				return err
			}
		}
		return nil
	})
}

// Only process-local activity is labelled sending. After a restart the
// persisted remote uncertainty is shown without recovering a live claim.
func (s *ContribStore) MarkNativeSending(operation string, sending bool) {
	if sending {
		s.sendingNative.Store(operation, true)
	} else {
		s.sendingNative.Delete(operation)
	}
}

func (s *ContribStore) NativeScopeReady(ctx context.Context, scope string) (bool, error) {
	var ready bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ptr_delegated_items i
 JOIN ptr_delegated_batches b USING(scope) JOIN ptr_native_batches n USING(scope)
 WHERE i.scope=? AND b.control='active' AND n.accepted_at>0 AND i.state='pending' AND i.ready_at<=?
 AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=i.operation))`, scope, time.Now().Unix()).Scan(&ready)
	return ready, err
}

// RecordNativeCheck only acts on operations with no send intent. Temporary
// failures have a durable three-attempt budget. A resume never resets it.
func (s *ContribStore) RecordNativeCheck(ctx context.Context, operation, code, note string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now()
	temporary := code == contract.PTRProofUnavailable
	var retries int
	err = tx.QueryRowContext(ctx, `INSERT INTO ptr_native_checks(operation,code,event_at,retries)
 SELECT operation,?,?,? FROM ptr_delegated_items i WHERE operation=? AND i.state='pending'
 AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=i.operation)
 ON CONFLICT(operation) DO UPDATE SET code=excluded.code,event_at=excluded.event_at,
 retries=ptr_native_checks.retries+excluded.retries RETURNING retries`,
		code, now.Unix(), temporary, operation).Scan(&retries)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	state, readyAt := contract.PTRProofBlocked, int64(0)
	if temporary && retries < 3 {
		state, readyAt = "pending", now.Add(time.Duration(retries)*10*time.Second).Unix()
	} else if temporary {
		note += " Automatic verification attempts exhausted. Run a new simulation and review it."
	}
	if _, err = tx.ExecContext(ctx, "UPDATE ptr_delegated_items SET state=?,diagnostic=?,ready_at=? WHERE operation=?", state, note, readyAt, operation); err != nil {
		return err
	}
	return tx.Commit()
}

func migrateBlockedNativeChecks(tx *sql.Tx) error {
	// NATIVE-06 used this diagnostic for a proof it never replaced. Retain
	// the original text, knowledge of acceptance and every control state.
	if _, err := tx.Exec(`INSERT INTO ptr_native_checks(operation,code,event_at)
 SELECT i.operation,
 CASE WHEN json_extract(i.member,'$.preparation')='missing_or_expired_proof' THEN ?
 WHEN coalesce(json_type(i.member,'$.evidence'),'null')='null' THEN ? ELSE ? END,
 0
 FROM ptr_delegated_items i JOIN ptr_delegated_batches b USING(scope) JOIN ptr_native_batches n USING(scope)
 WHERE json_extract(b.manifest,'$.version')=2 AND i.state='pending'
 AND (i.diagnostic IN ('Waiting for fresh durable provenance','Fresh proof missing at transfer')
 OR coalesce(json_type(i.member,'$.evidence'),'null')='null')
 AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=i.operation)
 ON CONFLICT DO NOTHING`, contract.PTRProofMissing, contract.PTRProofMissing, contract.PTRProofExpired); err != nil {
		return err
	}
	_, err := tx.Exec(`UPDATE ptr_delegated_items SET state=? WHERE state='pending'
 AND operation IN (SELECT operation FROM ptr_native_checks WHERE code IN (?,?,?))
 AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=operation)`,
		contract.PTRProofBlocked, contract.PTRProofExpired, contract.PTRProofMissing, contract.PTRProofInvalid)
	return err
}

func (s *ContribStore) MarkNativeChecking(operations []string, checking bool) {
	for _, operation := range operations {
		if checking {
			s.checkingNative.Store(operation, time.Now().Unix())
		} else {
			s.checkingNative.Delete(operation)
		}
	}
}

func (s *ContribStore) NativeBlockedCount(ctx context.Context, scope string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM ptr_delegated_items i
  JOIN ptr_delegated_batches b USING(scope) WHERE i.scope=? AND i.state=? AND b.control!='cancelled'
  AND NOT EXISTS(SELECT 1 FROM contrib_batch_attempts a WHERE a.id=i.operation)`,
		scope, contract.PTRProofBlocked).Scan(&n)
	return n, err
}

// NativeRemoteOutcomes derives the job's report from durable attempts, so a
// known refusal and an acknowledgement lost after sending remain distinct.
func (s *ContribStore) NativeRemoteOutcomes(ctx context.Context, operations []string) (rejected, indeterminate int, err error) {
	raw, err := json.Marshal(operations)
	if err != nil {
		return 0, 0, err
	}
	err = s.db.QueryRowContext(ctx, `SELECT
		coalesce(sum(a.state=?),0), coalesce(sum(a.state=?),0)
		FROM json_each(?) op JOIN contrib_batch_attempts a ON a.id=op.value`,
		BatchRejected, BatchUnknown, string(raw)).Scan(&rejected, &indeterminate)
	return
}

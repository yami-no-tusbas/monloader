package ptr

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

const delegatedBatchSchema = `
CREATE TABLE IF NOT EXISTS ptr_delegated_batches (
 scope TEXT PRIMARY KEY, peer TEXT NOT NULL, job_id INTEGER NOT NULL, confirmed_at INTEGER NOT NULL,
 manifest TEXT NOT NULL, control TEXT NOT NULL DEFAULT 'active', UNIQUE(peer,job_id)
);
CREATE TABLE IF NOT EXISTS ptr_delegated_items (
 operation TEXT PRIMARY KEY, scope TEXT NOT NULL REFERENCES ptr_delegated_batches(scope), position INTEGER NOT NULL,
 member TEXT NOT NULL, spelling TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
 diagnostic TEXT NOT NULL DEFAULT '', ready_at INTEGER NOT NULL DEFAULT 0,
 UNIQUE(scope,position)
);
CREATE TABLE IF NOT EXISTS ptr_delegated_receipts (operation TEXT PRIMARY KEY, log_id INTEGER NOT NULL);
CREATE TRIGGER IF NOT EXISTS ptr_delegated_prune_receipt AFTER DELETE ON contrib_log
 BEGIN DELETE FROM ptr_delegated_receipts WHERE log_id=OLD.id; END;
CREATE INDEX IF NOT EXISTS ptr_delegated_ready ON ptr_delegated_items(state,ready_at,scope,position);
`

func (s *ContribStore) AcceptDelegatedBatch(ctx context.Context, peer string, m contract.PTRBatchManifest) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO ptr_delegated_batches(scope,peer,job_id,confirmed_at,manifest)
		VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING`, m.Scope, peer, m.JobID, m.ConfirmedAt, string(raw))
	if err != nil {
		return err
	}
	created, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if created == 0 {
		var same bool
		err := tx.QueryRowContext(ctx, "SELECT peer=? AND manifest=? FROM ptr_delegated_batches WHERE scope=?", peer, string(raw), m.Scope).Scan(&same)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && !same) {
			return ErrBatchAuthorization
		}
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	if m.Version == 2 || m.Version == contract.PTRRenewableManifest {
		if _, err := tx.ExecContext(ctx, "INSERT INTO ptr_native_batches(scope) VALUES(?)", m.Scope); err != nil {
			return err
		}
	}
	for position, member := range m.Members {
		body, err := json.Marshal(member)
		if err != nil {
			return err
		}
		state, diagnostic := "pending", ""
		switch member.Preparation {
		case "changed":
			state, diagnostic = "excluded", "Local file changed before durable acceptance"
		case "revoked":
			state, diagnostic = "excluded", "Source association revoked before durable acceptance"
		case "missing":
			diagnostic = "File missing before durable acceptance"
		case "missing_or_expired_proof":
			diagnostic = "Fresh proof missing at transfer"
		}
		proofCode := ""
		if m.Version == 2 || m.Version == contract.PTRRenewableManifest {
			proofCode = member.Evidence.Issue(time.Now())
			if proofCode == contract.PTRProofExpired && m.Version == contract.PTRRenewableManifest {
				proofCode = "" // renewal happens with the exact member just before intent
			}
			if state == "pending" && proofCode != "" {
				state, diagnostic = contract.PTRProofBlocked, contract.PTRProofMessage(proofCode)
			}
		}

		if _, err := tx.ExecContext(ctx, `INSERT INTO ptr_delegated_items(operation,scope,position,member,spelling,state,diagnostic)
			VALUES(?,?,?,?,?,?,?)`, member.Operation, m.Scope, position, string(body), member.Spelling, state, diagnostic); err != nil {
			return err
		}
		if state == contract.PTRProofBlocked {
			if _, err := tx.ExecContext(ctx, "INSERT INTO ptr_native_checks(operation,code,event_at) VALUES(?,?,?)",
				member.Operation, proofCode, time.Now().Unix()); err != nil {
				return err
			}
		}

	}
	return tx.Commit()
}

type DelegatedBatchWork struct {
	Scope, Peer string
	Target      contract.PTRBatchTarget
	Member      contract.PTRBatchMember
}

func (s *ContribStore) NextDelegatedBatchItem(ctx context.Context) (DelegatedBatchWork, error) {
	var work DelegatedBatchWork
	var target, member string
	err := s.db.QueryRowContext(ctx, `SELECT j.scope,j.peer,json_extract(j.manifest,'$.target'),i.member
		FROM ptr_delegated_items i JOIN ptr_delegated_batches j USING(scope)
		WHERE i.state='pending' AND i.ready_at<=? AND j.control='active'
		ORDER BY i.ready_at,j.confirmed_at,i.position LIMIT 1`, time.Now().Unix()).
		Scan(&work.Scope, &work.Peer, &target, &member)
	if err != nil {
		return work, err
	}
	if err := json.Unmarshal([]byte(target), &work.Target); err != nil {
		return work, err
	}
	return work, json.Unmarshal([]byte(member), &work.Member)
}

func (s *ContribStore) FinishDelegatedBatchItem(ctx context.Context, operation, state, diagnostic string, delay time.Duration) error {
	_, err := s.db.ExecContext(ctx, `UPDATE ptr_delegated_items SET state=?,diagnostic=?,ready_at=?
		WHERE operation=? AND state='pending'`, state, diagnostic, time.Now().Add(delay).Unix(), operation)
	return err
}

func (s *ContribStore) DelegatedBatch(ctx context.Context, scope, peer string) (contract.PTRBatchTask, error) {
	return s.readBatch(ctx, scope, peer, nil)
}

// VisitBatch projects the same effective states as the paired API, adding only
// the immutable display identity. It does not materialize a second item list.
func (s *ContribStore) VisitBatch(ctx context.Context, scope string, visit func(contract.PTRBatchTaskItem, string, int64)) (contract.PTRBatchTask, error) {
	return s.readBatch(ctx, scope, "", visit)
}

func (s *ContribStore) BatchScopes(ctx context.Context, offset, limit int) ([]string, error) {
	return queryAll(ctx, s.db, func(v *string) []any { return []any{v} },
		"SELECT scope FROM ptr_delegated_batches ORDER BY confirmed_at DESC,scope LIMIT ? OFFSET ?", limit, offset)
}

func (s *ContribStore) readBatch(ctx context.Context, scope, peer string, visit func(contract.PTRBatchTaskItem, string, int64)) (contract.PTRBatchTask, error) {
	task := contract.PTRBatchTask{Scope: scope, ProjectedAt: time.Now().Unix(), Items: []contract.PTRBatchTaskItem{}}
	err := s.db.QueryRowContext(ctx, `SELECT job_id,confirmed_at,control
		FROM ptr_delegated_batches WHERE scope=? AND (?='' OR peer=?)`, scope, peer, peer).
		Scan(&task.JobID, &task.ConfirmedAt, &task.Control)
	if err != nil {
		return task, err
	}
	identity := ""
	if visit != nil {
		identity = ",coalesce(json_extract(i.member,'$.ideal'),''),coalesce(json_extract(i.member,'$.image_id'),0)"
	}
	rows, err := s.db.QueryContext(ctx, `SELECT i.operation,i.spelling,
		CASE WHEN a.state='acknowledged' THEN CASE
 WHEN h.operation IS NULL OR (h.flags & 12)<>0 THEN 'history_unavailable'
 ELSE coalesce(h.last_outcome,'acknowledged') END
 WHEN a.id IS NOT NULL THEN a.state
		WHEN j.control='cancelled' AND i.state IN ('pending','proof_blocked') THEN 'cancelled' ELSE i.state END,
		CASE WHEN a.id IS NOT NULL THEN COALESCE(a.diagnostic,'') ELSE COALESCE(NULLIF(i.diagnostic,''),CASE WHEN n.scope IS NULL AND a.id IS NULL AND i.state='pending' THEN 'Waiting for new proof after migration' ELSE '' END) END,i.ready_at,coalesce(v.code,''),coalesce(v.event_at,0),
 coalesce(h.receipt_at,0),coalesce(h.outcome_at,0),coalesce(h.observed_present_at,0),coalesce(h.covered_through,0),
 coalesce(h.flags&1,0),coalesce((h.flags&2)!=0,0),coalesce((h.flags&8)!=0,0)`+identity+`
		FROM ptr_delegated_items i JOIN ptr_delegated_batches j USING(scope)
		LEFT JOIN contrib_batch_attempts a ON a.id=i.operation
		LEFT JOIN ptr_native_batches n ON n.scope=i.scope
		LEFT JOIN ptr_observation_summary h ON h.operation=i.operation AND a.scope=i.scope AND a.state='acknowledged'
		LEFT JOIN ptr_native_checks v ON v.operation=i.operation
		WHERE i.scope=? ORDER BY i.position`, scope)
	if err != nil {
		return task, err
	}
	defer rows.Close()
	for rows.Next() {
		var item contract.PTRBatchTaskItem
		var ideal string
		var image int64
		fields := []any{&item.Operation, &item.Spelling, &item.State, &item.Diagnostic, &item.ReadyAt, &item.ProofCode, &item.EventAt, &item.ReceiptAt, &item.OutcomeAt, &item.ObservedAt, &item.CoveredThrough, &item.DetailPurged, &item.Incomplete, &item.Conflict}
		if visit != nil {
			fields = append(fields, &ideal, &image)
		}
		if err := rows.Scan(fields...); err != nil {
			return task, err
		}
		if _, active := s.sendingNative.Load(item.Operation); active && item.State == BatchUnknown {
			item.State = "sending"
		}
		if when, checking := s.checkingNative.Load(item.Operation); checking && item.State == "pending" && task.Control == "active" {
			item.ProofCode, item.EventAt = contract.PTRProofChecking, when.(int64)
		}
		if visit != nil {
			visit(item, ideal, image)
		} else {
			task.Items = append(task.Items, item)
		}
	}
	return task, rows.Err()
}

func (s *ContribStore) DelegatedBatches(ctx context.Context) ([]contract.PTRBatchTask, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT scope FROM ptr_delegated_batches ORDER BY confirmed_at DESC,scope")
	if err != nil {
		return nil, err
	}
	var scopes []string
	for rows.Next() {
		var scope string
		if err := rows.Scan(&scope); err != nil {
			rows.Close()
			return nil, err
		}
		scopes = append(scopes, scope)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	var tasks []contract.PTRBatchTask
	for _, scope := range scopes {
		task, err := s.DelegatedBatch(ctx, scope, "")
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, nil
}

func (s *ContribStore) ControlDelegatedBatch(ctx context.Context, scope, peer, action string) error {
	var control string
	switch action {
	case "pause":
		control = "paused"
	case "resume":
		control = "active"
	case "cancel":
		control = "cancelled"
	default:
		return ErrBatchAuthorization
	}
	r, err := s.db.ExecContext(ctx, `UPDATE ptr_delegated_batches SET control=?
		WHERE scope=? AND (?='' OR peer=?) AND (control!='cancelled' OR ?='cancelled')`, control, scope, peer, peer, control)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if n == 0 && err == nil {
		return sql.ErrNoRows
	}
	return err
}

// The control check shares the transaction that makes the remote send
// indeterminate. A later pause or cancel cannot undo a committed intent.
func checkDelegatedBatchControl(ctx context.Context, tx *sql.Tx, operation string) error {
	var blocked bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ptr_delegated_items i
		JOIN ptr_delegated_batches j USING(scope)
		WHERE i.operation=? AND (j.control!='active' OR i.state!='pending'))`, operation).Scan(&blocked)
	if err == nil && blocked {
		return ErrDelegatedBatchStopped
	}
	return err
}

var ErrDelegatedBatchStopped = errors.New("delegated batch is paused, cancelled or already processed")

func (s *ContribStore) HasDelegatedBatch(ctx context.Context, scope string) (known bool, err error) {
	err = s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM ptr_delegated_batches WHERE scope=?)", scope).Scan(&known)
	return
}

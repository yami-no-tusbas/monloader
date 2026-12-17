package ptr

import (
	"database/sql"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

//go:embed history.sql
var historySchema string

//go:embed history_backfill.sql
var historyBackfill string

func checkHistoryDB(db *sql.DB) error {
	var result string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("history integrity check failed")
	}
	var broken bool
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check)").Scan(&broken); err != nil {
		return err
	}
	if broken {
		return fmt.Errorf("orphan foreign key before history maintenance")
	}
	return nil
}

// SQLite reads a consistent snapshot including committed WAL frames. Never
// overwrite an earlier backup, including one from an interrupted initialization.
func backupHistory(db *sql.DB, dir string) error {
	var existing, installed bool
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table'), EXISTS(SELECT 1 FROM sqlite_master WHERE name='ptr_history_migration')").Scan(&existing, &installed); err != nil {
		return err
	}
	if !existing || installed {
		return nil
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		return err
	}
	if mode != "wal" {
		return fmt.Errorf("expected contribution WAL")
	}
	if err := checkHistoryDB(db); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "contrib.pre-native11-*.sqlite")
	if err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if _, err = db.Exec("VACUUM INTO ?", f.Name()); err != nil {
		return err
	}
	cp, err := sql.Open("sqlite", "file:"+uriPathEscaper.Replace(filepath.Clean(f.Name()))+"?mode=ro")
	if err != nil {
		return err
	}
	defer cp.Close()
	return checkHistoryDB(cp)
}

// The target is read once per scope, never by repeatedly decoding a full manifest per item.
func checkHistoryLinks(db *sql.DB) error {
	for _, query := range []string{
		"SELECT 1 FROM ptr_delegated_receipts r LEFT JOIN ptr_history_source s USING(operation) WHERE s.linked IS NOT 1 OR s.state<>'acknowledged' LIMIT 1",
		"SELECT 1 FROM ptr_native_block_members m LEFT JOIN ptr_delegated_items i USING(operation) LEFT JOIN contrib_batch_attempts a ON a.id=m.operation WHERE i.operation IS NULL OR a.id IS NULL LIMIT 1",
		"SELECT 1 FROM ptr_delegated_items WHERE operation='' OR operation IS NULL LIMIT 1",
		"WITH targets AS MATERIALIZED (SELECT scope,json_extract(manifest,'$.target.repository') repo,json_extract(manifest,'$.target.account') account FROM ptr_delegated_batches) SELECT 1 FROM ptr_delegated_items i JOIN contrib_batch_attempts a ON a.id=i.operation JOIN targets t ON t.scope=i.scope WHERE a.scope<>i.scope OR a.destination IS NOT t.repo OR a.account IS NOT t.account LIMIT 1",
	} {
		var found bool
		if err := db.QueryRow("SELECT EXISTS(" + query + ")").Scan(&found); err != nil {
			return err
		}
		if found {
			return fmt.Errorf("orphan or inconsistent delegated history link")
		}
	}
	return nil
}

func migrateHistory(db *sql.DB) error {
	var done bool
	if err := db.QueryRow("SELECT done FROM ptr_history_migration WHERE version=1").Scan(&done); err != nil {
		return err
	}
	if done {
		return nil
	}
	if err := checkHistoryLinks(db); err != nil {
		return err
	}
	for !done {
		var err error
		done, err = historySlice(db, 2048)
		if err != nil {
			return err
		}
	}
	// Force a new SQLite connection before checking the final durable image.
	db.SetMaxIdleConns(0)
	db.SetMaxIdleConns(1)
	if err := checkHistoryDB(db); err != nil {
		return err
	}
	_, err := db.Exec("UPDATE ptr_history_migration SET done=1 WHERE version=1")
	return err
}

func historySlice(db *sql.DB, limit int) (bool, error) {
	tx, err := db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var cursor string
	var end sql.NullString
	if err = tx.QueryRow("SELECT coalesce(cursor,'') FROM ptr_history_migration WHERE version=1").Scan(&cursor); err != nil {
		return false, err
	}
	if err = tx.QueryRow("SELECT max(operation) FROM (SELECT operation FROM ptr_delegated_items WHERE operation>? ORDER BY operation LIMIT ?)", cursor, limit).Scan(&end); err != nil {
		return false, err
	}
	if end.Valid {
		if _, err = tx.Exec(historyBackfill, cursor, end.String); err != nil {
			return false, err
		}
		cursor = end.String
	}
	if _, err = tx.Exec("UPDATE ptr_history_migration SET cursor=? WHERE version=1", cursor); err != nil {
		return false, err
	}
	return !end.Valid, tx.Commit()
}

// Persist the horizon only for verdicts actually obtained from this repository.
func (s *ContribStore) observeMapping(id int64, outcome string, covered int64, repo string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	at := time.Now().Unix()
	res, err := tx.Exec("UPDATE contrib_log SET outcome=?,outcome_at=? WHERE id=? AND committed_at<=? AND NOT EXISTS(SELECT 1 FROM contrib_log_destinations WHERE log_id=? AND destination<>?) AND outcome IN ('acknowledged','applied','not_taken')", outcome, at, id, covered, id, repo)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if _, err = tx.Exec("UPDATE ptr_observation_summary SET covered_through=? WHERE operation=(SELECT operation FROM ptr_delegated_receipts WHERE log_id=?) AND outcome_at=? AND last_outcome=?", covered, id, at, outcome); err != nil {
		return err
	}
	return tx.Commit()
}

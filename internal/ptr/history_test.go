package ptr

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func runHistorySQL(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatal(err)
	}
}

// Build a pre-upgrade ledger with two received operations and one unknown
// in a single fragment. Keep the original handle open to exercise live WAL.
func legacyHistory(t *testing.T, dir string, at int64) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(filepath.Join(dir, contribFile), 1024))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	runHistorySQL(t, db, contribSchema+bulkReservationSchema+batchAttemptSchema+delegatedBatchSchema+nativeBatchSchema)
	runHistorySQL(t, db, `INSERT INTO ptr_delegated_batches VALUES('s','peer',1,1,'{"target":{"repository":"local","account":"one"}}','active');
 INSERT INTO ptr_native_batches VALUES('s',1);
 INSERT INTO ptr_native_blocks VALUES('fragment','s','local','one',1);`)
	for pos, id := range []string{"a", "b", "c"} {
		runHistorySQL(t, db, `INSERT INTO ptr_delegated_items(operation,scope,position,member,spelling)
   VALUES(?,'s',?,json_object('operation',?,'spelling',?,'ideal',?,'sha256',hex(zeroblob(32)),'site','site','post_id','1'),?)`, id, pos, id, id, id, id)
		runHistorySQL(t, db, "INSERT INTO ptr_native_block_members VALUES(?,'fragment',?)", id, pos)
		state := BatchAccepted
		if pos == 2 {
			state = BatchUnknown
		}
		runHistorySQL(t, db, `INSERT INTO contrib_batch_attempts VALUES(?,'s','local','one',zeroblob(32),'md5',?,?,'site','1',1,?,null,1,'')`, id, id, id, state)
		if pos == 2 {
			continue
		}
		runHistorySQL(t, db, `INSERT INTO contrib_log VALUES(?,'mapping_add',?,'',zeroblob(32),'',?,'acknowledged',?)`, pos+1, id, at, at)
		runHistorySQL(t, db, "INSERT INTO contrib_log_destinations VALUES(?,'local')", pos+1)
		runHistorySQL(t, db, "INSERT INTO ptr_delegated_receipts VALUES(?,?)", id, pos+1)
	}
	return db
}
func historyOpen(t *testing.T, dir string) *ContribStore {
	t.Helper()
	s, err := OpenContribStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestNative11HistoricalArchive(t *testing.T) {
	dir := t.TempDir()
	at := time.Now().AddDate(-6, 0, 0).Unix()
	db := legacyHistory(t, dir, at)
	runHistorySQL(t, db, "UPDATE contrib_log SET outcome='applied',outcome_at=? WHERE id=1", at+8)
	runHistorySQL(t, db, "UPDATE contrib_log SET outcome='not_taken',outcome_at=? WHERE id=2", at+9)
	for range 2 {
		s := historyOpen(t, dir)
		task, err := s.DelegatedBatch(context.Background(), "s", "peer")
		if err != nil || len(task.Items) != 3 {
			t.Fatal(err)
		}
		a, b, c := task.Items[0], task.Items[1], task.Items[2]
		if a.State != "applied" || a.ObservedAt != at+8 || a.ReceiptAt != at || !a.DetailPurged || !a.Incomplete || b.State != "not_taken" || b.ObservedAt != 0 || !b.DetailPurged || c.State != BatchUnknown {
			t.Fatal(task)
		}
		if ready, err := s.NativeScopeReady(context.Background(), "s"); err != nil || ready {
			t.Fatal(ready, err)
		}
		if err := checkHistoryDB(s.db); err != nil {
			t.Fatal(err)
		}
		s.Close()
	}
	paths, _ := filepath.Glob(filepath.Join(dir, "contrib.pre-native11-*.sqlite"))
	if len(paths) != 1 {
		t.Fatal(paths)
	}
	copyDB, err := sql.Open("sqlite", paths[0])
	if err != nil {
		t.Fatal(err)
	}
	defer copyDB.Close()
	var count int
	if err = copyDB.QueryRow("SELECT count(*) FROM contrib_log").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestNative11ResumeAndPurge(t *testing.T) {
	dir := t.TempDir()
	then := time.Date(2020, 2, 29, 12, 0, 0, 0, time.UTC)
	db := legacyHistory(t, dir, then.Unix())
	runHistorySQL(t, db, historySchema)
	if _, err := historySlice(db, 1); err != nil {
		t.Fatal(err)
	}
	runHistorySQL(t, db, "CREATE TRIGGER fail BEFORE UPDATE ON ptr_history_migration BEGIN SELECT RAISE(ABORT,'fault'); END")
	if _, err := historySlice(db, 1); err == nil {
		t.Fatal("expected cursor failure")
	}
	var cursor string
	var n int
	if err := db.QueryRow("SELECT cursor,(SELECT count(*) FROM ptr_observation_summary) FROM ptr_history_migration").Scan(&cursor, &n); err != nil || cursor != "a" || n != 1 {
		t.Fatal(cursor, n, err)
	}
	runHistorySQL(t, db, "DROP TRIGGER fail")
	db.Close()
	db, err := sql.Open("sqlite", dsn(filepath.Join(dir, contribFile), 1024)+"&_pragma=foreign_keys(on)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err = migrateHistory(db); err != nil {
		t.Fatal(err)
	}
	if err = migrateHistory(db); err != nil {
		t.Fatal(err)
	}
	s := &ContribStore{db: db}
	for _, days := range []int{370, 371, 372} {
		if days == 372 {
			runHistorySQL(t, db, "CREATE TRIGGER fault BEFORE UPDATE OF flags ON ptr_observation_summary WHEN NEW.operation='b' BEGIN SELECT RAISE(ABORT,'fault'); END")
			if err = s.pruneAt(then.AddDate(0, 0, days)); err == nil {
				t.Fatal("expected purge failure")
			}
			if err = db.QueryRow("SELECT count(*) FROM contrib_log").Scan(&n); err != nil || n != 2 {
				t.Fatal(err, n)
			}
			runHistorySQL(t, db, "DROP TRIGGER fault")
		}
		if err = s.pruneAt(then.AddDate(0, 0, days)); err != nil {
			t.Fatal(err)
		}
		if err = db.QueryRow("SELECT count(*) FROM ptr_observation_summary WHERE flags&1").Scan(&n); err != nil || days <= 371 && n != 0 || days == 372 && n != 2 {
			t.Fatal(days, n, err)
		}
	}
}

func TestNative11Transitions(t *testing.T) {
	dir := t.TempDir()
	at := time.Now().Unix() - 100
	db := legacyHistory(t, dir, at)
	db.Close()
	s := historyOpen(t, dir)
	read := func(state string, positive int64) {
		task, err := s.DelegatedBatch(context.Background(), "s", "peer")
		if err != nil || task.Items[0].State != state || task.Items[0].ObservedAt != positive || task.Items[2].State != BatchUnknown {
			t.Fatal(err, task)
		}
	}
	read(BatchAccepted, 0)
	if err := s.observeMapping(1, OutcomeApplied, at+50, "other"); err != nil {
		t.Fatal(err)
	}
	read(BatchAccepted, 0)
	if err := s.observeMapping(2, OutcomeApplied, at+50, "local"); err != nil {
		t.Fatal(err)
	}
	task, err := s.DelegatedBatch(context.Background(), "s", "peer")
	if err != nil || task.Items[1].CoveredThrough != at+50 || task.Items[1].State != "applied" {
		t.Fatal(task, err)
	}
	for _, v := range []struct {
		out    string
		offset int64
		state  string
	}{
		{"applied", 1, "applied"}, {"acknowledged", 2, "applied"}, {"rescinded", 3, "rescinded"}, {"acknowledged", 4, "rescinded"}, {"applied", 3, "history_unavailable"}} {
		runHistorySQL(t, s.db, "UPDATE contrib_log SET outcome=?,outcome_at=? WHERE id=1", v.out, at+v.offset)
		read(v.state, at+1)
	}
}

func TestNative11MissingAndConflicts(t *testing.T) {
	for _, stmt := range []string{"UPDATE contrib_batch_attempts SET account='other'", "UPDATE contrib_batch_attempts SET destination='other'", "DELETE FROM contrib_log_destinations", "UPDATE ptr_delegated_receipts SET log_id=99 WHERE operation='b'"} {
		dir := t.TempDir()
		db := legacyHistory(t, dir, 10)
		runHistorySQL(t, db, stmt)
		db.Close()
		if s, err := OpenContribStore(dir); err == nil {
			s.Close()
			t.Fatal(stmt)
		}
	}
	dir := t.TempDir()
	db := legacyHistory(t, dir, 100)
	runHistorySQL(t, db, "DELETE FROM contrib_log WHERE id=1;UPDATE contrib_log SET outcome='applied',outcome_at=10 WHERE id=2")
	db.Close()
	s := historyOpen(t, dir)
	task, err := s.DelegatedBatch(context.Background(), "s", "peer")
	if err != nil || task.Items[0].State != "history_unavailable" || task.Items[0].ReceiptAt != 0 || task.Items[0].DetailPurged || !task.Items[1].Conflict || task.Items[1].ObservedAt != 0 {
		t.Fatal(task, err)
	}
}

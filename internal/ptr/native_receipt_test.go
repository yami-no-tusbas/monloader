package ptr

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

func receiptFixture(t *testing.T, s *ContribStore) []string {
	t.Helper()
	proof := &contract.PTRSourceEvidence{MD5: strings.Repeat("a", 32), VerifiedAt: time.Now(), Original: contract.VerifiedBooruTag{Name: "square", Category: "general"}}
	m := native07Fixture(100, contract.PTRRenewableManifest, proof)
	acceptNative07(t, s, m)
	var rs []contract.PTRBatchMappingRequest
	var ids []string
	for _, v := range m.Members {
		ids = append(ids, v.Operation)
		rs = append(rs, contract.PTRBatchMappingRequest{Operation: v.Operation, Scope: m.Scope, Target: m.Target, SHA256: v.SHA256, MD5: proof.MD5, Spelling: v.Spelling, Ideal: v.Ideal, Site: v.Site, PostID: v.PostID, VerifiedAt: proof.VerifiedAt})
	}
	rev, err := s.Revision(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.BeginNativeBlock(t.Context(), rev, "fragment", rs); err != nil {
		t.Fatal(err)
	}
	return ids
}

func assertNativeReceipts(t *testing.T, s *ContribStore, ack, unknown int) {
	t.Helper()
	var got, unresolved, receipts, history, logs int
	err := s.db.QueryRow(`SELECT sum(state='acknowledged'),sum(state='indeterminate'),
 (SELECT count(*) FROM ptr_delegated_receipts),(SELECT count(*) FROM ptr_observation_summary WHERE receipt_at>0 AND last_outcome IS NULL),
 (SELECT count(*) FROM contrib_log) FROM contrib_batch_attempts`).Scan(&got, &unresolved, &receipts, &history, &logs)
	if err != nil || got != ack || unresolved != unknown || receipts != ack || history != ack || logs != ack {
		t.Fatalf("ack=%d unknown=%d receipts=%d summary=%d logs=%d err=%v", got, unresolved, receipts, history, logs, err)
	}
	if ready, err := s.NativeScopeReady(t.Context(), "synthetic-scope"); err != nil || ready {
		t.Fatal("replay", err)
	}
	if rows, err := s.ClaimBacklog(); err != nil || len(rows) != 0 {
		t.Fatal("manual replay", err)
	}
}

func TestNative11ReceiptAtomicRestart(t *testing.T) {
	dir := t.TempDir()
	s := historyOpen(t, dir)
	ids := receiptFixture(t, s)
	ctx := t.Context()
	if !errors.Is(s.ResolveNativeBlock(ctx, ids[:17], BatchAccepted, ""), ErrBatchAuthorization) {
		t.Fatal("partial block")
	}
	if !errors.Is(s.ResolveNativeBlock(ctx, ids, BatchUnknown, ""), ErrBatchAuthorization) {
		t.Fatal("unknown reply")
	}
	bad := append([]string(nil), ids...)
	bad[0] = ids[1]
	if !errors.Is(s.ResolveNativeBlock(ctx, bad, BatchAccepted, ""), ErrBatchAuthorization) {
		t.Fatal("repeated operation")
	}
	runHistorySQL(t, s.db, `CREATE TRIGGER fail18 BEFORE INSERT ON ptr_observation_summary WHEN NEW.operation='mapping-17' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END`)
	if err := s.ResolveNativeBlock(ctx, ids, BatchAccepted, ""); err == nil || retryablePersistence(err) {
		t.Fatal(err)
	}
	assertNativeReceipts(t, s, 0, 100)
	s.Close()
	s = historyOpen(t, dir)
	assertNativeReceipts(t, s, 0, 100)
}

func TestNative11ReceiptWriter(t *testing.T) {
	for _, mode := range []string{"release", "exhaust", "reject"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			s := historyOpen(t, dir)
			ids := receiptFixture(t, s)
			ctx, cancel := context.WithCancel(t.Context())
			cancel() // simulated response already received
			if mode == "reject" {
				if err := s.ResolveNativeBlock(ctx, ids, BatchRejected, "certain refusal"); err != nil {
					t.Fatal(err)
				}
				assertNativeReceipts(t, s, 0, 0)
				return
			}
			// Shorten only this fixture's busy wait to exercise local retries.
			runHistorySQL(t, s.db, "PRAGMA busy_timeout=20")
			other, err := sql.Open("sqlite", filepath.Join(dir, contribFile))
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			other.SetMaxOpenConns(1)
			runHistorySQL(t, other, "BEGIN IMMEDIATE")
			released := make(chan error, 1)
			if mode == "release" {
				go func() { time.Sleep(180 * time.Millisecond); _, err := other.Exec("ROLLBACK"); released <- err }()
			}
			err = s.ResolveNativeBlock(ctx, ids, BatchAccepted, "")
			if mode == "exhaust" {
				if !retryablePersistence(err) || !strings.Contains(err.Error(), "attempt 3") {
					t.Fatal(err)
				}
				runHistorySQL(t, other, "ROLLBACK")
				assertNativeReceipts(t, s, 0, 100)
				return
			}
			if e := <-released; e != nil || err != nil {
				t.Fatal(e, err)
			}
			s.Close()
			s = historyOpen(t, dir)
			assertNativeReceipts(t, s, 100, 0)
			if err := s.ResolveNativeBlock(ctx, ids, BatchAccepted, ""); !errors.Is(err, ErrBatchAuthorization) {
				t.Fatal("late reply", err)
			}
			assertNativeReceipts(t, s, 100, 0)
		})
	}
}

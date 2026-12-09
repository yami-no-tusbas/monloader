package ptr

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestBatchMappingIntentSurvivesRestartAndBlocksManualClaims(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	open := func() *ContribStore {
		t.Helper()
		store, err := OpenContribStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	store := open()
	a := BatchMappingAttempt{ID: "confirmed-operation-1", Scope: "confirmed-scope", SHA256: strings.Repeat("a", 64),
		MD5: strings.Repeat("b", 32), Spelling: "alias", Ideal: "canonical", Site: "danbooru", PostID: "42",
		Target: contract.PTRBatchTarget{Repository: "https://fixture.invalid", Account: "fixture-account"}, VerifiedAt: time.Now()}
	hash, _ := hex.DecodeString(a.SHA256)
	revision, err := store.Revision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BeginBatchMapping(ctx, revision, a); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = open()
	defer store.Close()
	if state, err := store.BatchMappingState(ctx, a.ID); err != nil || state != BatchUnknown {
		t.Fatalf("attempt after restart: %q, %v", state, err)
	}
	if items, err := store.ClaimBacklog(); err != nil || len(items) != 0 {
		t.Fatalf("manual backlog claimed the bulk mapping: %+v, %v", items, err)
	}
	if _, _, err := store.StageGuarded(ctx, ContribItem{Kind: ContribMappingAdd, Tag: "another alias", Hash: hash},
		a.Ideal, func([]MappingReservation) error { return nil }); !errors.Is(err, ErrContribReserved) {
		t.Fatalf("manual alias bypassed the canonical guard: %v", err)
	}
	if _, err := store.db.Exec(`CREATE TRIGGER refuse_batch_finish BEFORE UPDATE ON contrib_batch_attempts
		BEGIN SELECT RAISE(ABORT,'simulated disk failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := store.ResolveBatchMapping(ctx, a.ID, BatchAccepted, "receipt"); err == nil {
		t.Fatal("expected a failed write")
	}
	if state, err := store.BatchMappingState(ctx, a.ID); err != nil || state != BatchUnknown {
		t.Fatalf("failed write changed the state: %q, %v", state, err)
	}
	if count, err := store.LogCount(); err != nil || count != 0 {
		t.Fatalf("partial receipt write: %d, %v", count, err)
	}
	if _, err := store.db.Exec("DROP TRIGGER refuse_batch_finish"); err != nil {
		t.Fatal(err)
	}
	if err := store.ResolveBatchMapping(ctx, a.ID, BatchAccepted, "receipt"); err != nil {
		t.Fatal(err)
	}
	if state, err := store.BatchMappingState(ctx, a.ID); err != nil || state != BatchAccepted {
		t.Fatalf("accepted: %q, %v", state, err)
	}
	if history, err := store.LogPage(1, 0); err != nil || len(history) != 1 || history[0].Outcome != OutcomeAcknowledged {
		t.Fatalf("an empty PTR receipt is not a proof of application: %+v, %v", history, err)
	}
	if _, err := store.db.Exec("UPDATE contrib_log SET committed_at=0"); err != nil {
		t.Fatal(err)
	}
	if err := store.PruneLog(); err != nil {
		t.Fatal(err)
	}
	if states, err := store.BulkAddStates(ctx, hash, time.Now().Unix()); err != nil || len(states) != 1 || states[0].State != "unknown" {
		t.Fatalf("pruning removed the durable batch guard: %+v, %v", states, err)
	}
	if err := store.ResolveBatchMapping(ctx, a.ID, BatchRejected, "different result"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("changed an already observed result: %v", err)
	}
	revision, err = store.Revision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BeginBatchMapping(ctx, revision, a); err == nil {
		t.Fatal("an already used attempt ID was accepted")
	}
	if rows, err := store.Unsent(); err != nil || len(rows) != 0 {
		t.Fatalf("duplicate attempt left a partial contribution: %+v, %v", rows, err)
	}
}

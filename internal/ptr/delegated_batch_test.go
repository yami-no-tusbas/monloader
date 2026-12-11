package ptr

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestDelegatedBatchPersistsImmutableManifestAndControls(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := OpenContribStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { store.Close() }()
	manifest := contract.PTRBatchManifest{Scope: "scope", JobID: 1, ConfirmedAt: 1,
		Target:  contract.PTRBatchTarget{Repository: "http://127.0.0.1:1", Account: "account"},
		Members: []contract.PTRBatchMember{{Operation: "one", Spelling: "red hair"}, {Operation: "two", Spelling: "black hair"}}}
	if err = store.AcceptDelegatedBatch(ctx, "pair", manifest); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenContribStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.AcceptDelegatedBatch(ctx, "pair", manifest); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*contract.PTRBatchManifest){
		func(m *contract.PTRBatchManifest) { m.Target.Account = "other" },
		func(m *contract.PTRBatchManifest) { m.Target.Repository = "http://127.0.0.1:2" },
		func(m *contract.PTRBatchManifest) { m.Scope = "another" },
		func(m *contract.PTRBatchManifest) {
			m.Members = append(m.Members, contract.PTRBatchMember{Operation: "extra"})
		},
	} {
		changed := manifest
		mutate(&changed)
		if err = store.AcceptDelegatedBatch(ctx, "pair", changed); !errors.Is(err, ErrBatchAuthorization) {
			t.Fatalf("changed manifest: %v", err)
		}
	}
	if err = store.AcceptDelegatedBatch(ctx, "other-pair", manifest); !errors.Is(err, ErrBatchAuthorization) {
		t.Fatal(err)
	}
	if _, err = store.DelegatedBatch(ctx, manifest.Scope, "other-pair"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	if err = store.ControlDelegatedBatch(ctx, manifest.Scope, "pair", "pause"); err != nil {
		t.Fatal(err)
	}
	if _, err = store.NextDelegatedBatchItem(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	rev, err := store.Revision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	attempt := BatchMappingAttempt{ID: "one", Scope: "scope", Target: manifest.Target, SHA256: strings.Repeat("a", 64),
		MD5: strings.Repeat("b", 32), Spelling: "red hair", Ideal: "red hair", Site: "gelbooru", PostID: "1", VerifiedAt: time.Now()}
	if err = store.BeginBatchMapping(ctx, rev, attempt); !errors.Is(err, ErrDelegatedBatchStopped) {
		t.Fatalf("paused in-flight intent accepted: %v", err)
	}
	if err = store.ControlDelegatedBatch(ctx, manifest.Scope, "", "resume"); err != nil {
		t.Fatal(err)
	}
	rev, err = store.Revision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.BeginBatchMapping(ctx, rev, attempt); err != nil {
		t.Fatal(err)
	}
	if err = store.ControlDelegatedBatch(ctx, manifest.Scope, "", "cancel"); err != nil {
		t.Fatal(err)
	}
	if err = store.AcceptDelegatedBatch(ctx, "pair", manifest); err != nil {
		t.Fatal(err)
	}
	task, err := store.DelegatedBatch(ctx, manifest.Scope, "pair")
	if err != nil || task.Control != "cancelled" || len(task.Items) != 2 ||
		task.Items[0].State != BatchUnknown || task.Items[1].State != "cancelled" {
		t.Fatalf("%+v, %v", task, err)
	}
	if err = store.ResolveBatchMapping(ctx, "one", BatchAccepted, "receipt"); err != nil {
		t.Fatal(err)
	}
	task, err = store.DelegatedBatch(ctx, manifest.Scope, "pair")
	if err != nil || task.Items[0].State != BatchAccepted {
		t.Fatalf("%+v, %v", task, err)
	}
}

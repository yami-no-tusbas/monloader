package ptr

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestNativeBlockAuthorizationAndRestartAreAtomic(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenContribStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Close() }()
	ctx := context.Background()
	evidence := &contract.PTRSourceEvidence{MD5: strings.Repeat("b", 32), VerifiedAt: time.Now().UTC(),
		Original: contract.VerifiedBooruTag{Category: "general", Name: "square"}}
	manifest := contract.PTRBatchManifest{Version: 2, Scope: "first", JobID: 1, ConfirmedAt: time.Now().Unix(),
		Target: contract.PTRBatchTarget{Repository: "http://127.0.0.1:1", Account: "account"}}
	var reqs []contract.PTRBatchMappingRequest
	for _, id := range []string{"a", "c"} {
		m := contract.PTRBatchMember{Operation: id, ImageID: int64(len(reqs) + 1), SHA256: strings.Repeat(id, 64), LocalTag: "square",
			Spelling: "square", Ideal: "square", Site: "gelbooru", PostID: "1", Evidence: evidence}
		manifest.Members = append(manifest.Members, m)
		reqs = append(reqs, contract.PTRBatchMappingRequest{Operation: id, Scope: manifest.Scope, Target: manifest.Target,
			SHA256: m.SHA256, MD5: evidence.MD5, Spelling: m.Spelling, Ideal: m.Ideal, Site: m.Site, PostID: m.PostID, VerifiedAt: evidence.VerifiedAt})
	}
	if err := s.AcceptDelegatedBatch(ctx, "fixture", manifest); err != nil {
		t.Fatal(err)
	}
	if err := s.StampNativeAcceptance(ctx, manifest.Scope); err != nil {
		t.Fatal(err)
	}
	begin := func(id string, reqs []contract.PTRBatchMappingRequest) error {
		rev, err := s.Revision(ctx)
		if err != nil {
			return err
		}
		return s.BeginNativeBlock(ctx, rev, id, reqs)
	}
	changed := append([]contract.PTRBatchMappingRequest(nil), reqs...)
	changed[1].MD5 = strings.Repeat("f", 32)
	if err := begin("bad", changed); !errors.Is(err, ErrBatchAuthorization) {
		t.Fatal(err)
	}
	if rows, err := s.Unsent(); err != nil || len(rows) != 0 {
		t.Fatalf("partial unauthorized intent: %+v %v", rows, err)
	}
	if err := s.ControlDelegatedBatch(ctx, manifest.Scope, "fixture", "pause"); err != nil {
		t.Fatal(err)
	}
	if err := begin("paused", reqs); !errors.Is(err, ErrDelegatedBatchStopped) {
		t.Fatal(err)
	}
	if err := s.ControlDelegatedBatch(ctx, manifest.Scope, "fixture", "resume"); err != nil {
		t.Fatal(err)
	}
	if err := begin("valid", reqs); err != nil {
		t.Fatal(err)
	}
	for _, r := range reqs {
		if state, err := s.RecordedBatchMapping(ctx, r.Operation, r.Scope, r.Target); err != nil || state != BatchUnknown {
			t.Fatalf("%s: %v", state, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenContribStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := s.ClaimBacklog(); err != nil || len(rows) != 0 {
		t.Fatalf("manual claimed an uncertain row: %+v %v", rows, err)
	}
	if scopes, err := s.NativeReadyScopes(ctx); err != nil || len(scopes) != 0 {
		t.Fatalf("ambiguous block rescheduled: %+v %v", scopes, err)
	}
	if err := begin("replay", reqs); err == nil {
		t.Fatal("replayed fragment")
	}
	if err := s.ResolveBatchMapping(ctx, reqs[0].Operation, BatchAccepted, ""); err != nil {
		t.Fatal(err)
	}
	rows, err := s.AcknowledgedAddRows(time.Now().Unix(), manifest.Target.Repository)
	if err != nil || len(rows) != 1 || rows[0].Outcome != OutcomeAcknowledged {
		t.Fatalf("wrong index eligibility: %+v %v", rows, err)
	}
	if rows, err := s.AcknowledgedAddRows(time.Now().Unix(), "http://127.0.0.1:2"); err != nil || len(rows) != 0 {
		t.Fatalf("cross repository evidence: %+v %v", rows, err)
	}
	// The detailed receipt ages out. The durable attempt still fences replay.
	if _, err = s.db.Exec("UPDATE contrib_log SET outcome='applied',committed_at=1"); err != nil {
		t.Fatal(err)
	}
	for _, purged := range []bool{false, true} {
		if purged {
			if err = s.PruneLog(); err != nil {
				t.Fatal(err)
			}
		}
		task, err := s.DelegatedBatch(ctx, manifest.Scope, "fixture")
		if err != nil || task.Items[0].State != OutcomeApplied || task.Items[0].DetailPurged != purged || task.Items[1].State != BatchUnknown {
			t.Fatal(task, err)
		}
		if ready, err := s.NativeScopeReady(ctx, manifest.Scope); err != nil || ready {
			t.Fatal("replay", err)
		}
	}
}

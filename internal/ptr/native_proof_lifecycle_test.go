package ptr

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

func native07Fixture(n int, version int, proof *contract.PTRSourceEvidence) contract.PTRBatchManifest {
	m := contract.PTRBatchManifest{Scope: "synthetic-scope", Version: version, JobID: 14, ConfirmedAt: time.Now().Unix(),
		Target: contract.PTRBatchTarget{Repository: "http://127.0.0.1:1", Account: "synthetic"}}
	for i := range n {
		m.Members = append(m.Members, contract.PTRBatchMember{Operation: fmt.Sprintf("mapping-%d", i), ImageID: int64(i + 1),
			SHA256: fmt.Sprintf("%064x", i+1), LocalTag: "square", Spelling: "square", Ideal: "square", Site: "e621", PostID: "42", Evidence: proof})
	}
	return m
}

func acceptNative07(t *testing.T, s *ContribStore, m contract.PTRBatchManifest) {
	t.Helper()
	if err := s.AcceptDelegatedBatch(t.Context(), "pair", m); err != nil {
		t.Fatal(err)
	}
	if err := s.StampNativeAcceptance(t.Context(), m.Scope); err != nil {
		t.Fatal(err)
	}
}

func TestNative07RenewalBindsExactMemberAndRetainsUncertainty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := OpenContribStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		proof := &contract.PTRSourceEvidence{MD5: strings.Repeat("a", 32), VerifiedAt: time.Now(),
			Original: contract.VerifiedBooruTag{Name: "square", Category: "general"}}
		m := native07Fixture(1, contract.PTRRenewableManifest, proof)
		time.Sleep(contract.PTRSourceLifetime + time.Second)
		// A confirmation after expiry can still carry the immutable historical anchor.
		m.ConfirmedAt = time.Now().Unix()
		acceptNative07(t, s, m)
		work, err := s.NativeBatchWork(t.Context(), m.Scope)
		if err != nil || len(work.Members) != 1 || work.Members[0].Evidence.Fresh(time.Now()) {
			t.Fatalf("wrong queued anchor: %+v %v", work, err)
		}
		item := work.Members[0]
		req := contract.PTRBatchMappingRequest{Operation: item.Operation, Scope: m.Scope, Target: m.Target,
			SHA256: item.SHA256, MD5: proof.MD5, Spelling: item.Spelling, Ideal: item.Ideal, Site: item.Site, PostID: item.PostID, VerifiedAt: proof.VerifiedAt}
		begin := func(id string, r contract.PTRBatchMappingRequest) error {
			rev, err := s.Revision(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			return s.BeginNativeBlock(t.Context(), rev, id, []contract.PTRBatchMappingRequest{r})
		}
		if err := begin("stale", req); !errors.Is(err, ErrBatchAuthorization) {
			t.Fatalf("stale evidence: %v", err)
		}
		req.VerifiedAt = time.Now()
		fraud := req
		fraud.Ideal = "different"
		if err := begin("changed", fraud); !errors.Is(err, ErrBatchAuthorization) {
			t.Fatalf("scope expanded: %v", err)
		}
		fraud = req
		fraud.MD5 = strings.Repeat("b", 32)
		if err := begin("changed-file", fraud); !errors.Is(err, ErrBatchAuthorization) {
			t.Fatalf("digest changed: %v", err)
		}
		if err := begin("valid", req); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Minute)
		if err = s.RecordNativeCheck(t.Context(), item.Operation, contract.PTRProofUnavailable, "lost response"); err != nil {
			t.Fatal(err)
		}
		task, err := s.DelegatedBatch(t.Context(), m.Scope, "pair")
		if err != nil || task.Items[0].State != BatchUnknown {
			t.Fatalf("lost acknowledgement was overwritten: %v %v", task, err)
		}
		if ready, err := s.NativeScopeReady(t.Context(), m.Scope); err != nil || ready {
			t.Fatal("uncertain operation requeued")
		}
		rejected, unknown, err := s.NativeRemoteOutcomes(t.Context(), []string{item.Operation})
		if err != nil || rejected != 0 || unknown != 1 {
			t.Fatalf("wrong job counts: %d refused, %d unknown, %v", rejected, unknown, err)
		}

	})
}

func TestNative07BoundedVerificationAcrossReopen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s, err := OpenContribStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { s.Close() }()
		proof := &contract.PTRSourceEvidence{MD5: strings.Repeat("a", 32), VerifiedAt: time.Now(),
			Original: contract.VerifiedBooruTag{Name: "square", Category: "general"}}
		m := native07Fixture(1, contract.PTRRenewableManifest, proof)
		acceptNative07(t, s, m)
		for i := 1; i <= 3; i++ {
			if ready, err := s.NativeScopeReady(t.Context(), m.Scope); err != nil || !ready {
				t.Fatalf("attempt %d not ready: %v", i, err)
			}
			if err := s.RecordNativeCheck(t.Context(), m.Members[0].Operation, contract.PTRProofUnavailable, "source offline"); err != nil {
				t.Fatal(err)
			}
			if ready, err := s.NativeScopeReady(t.Context(), m.Scope); err != nil || ready {
				t.Fatalf("immediately rescheduled at attempt %d", i)
			}
			time.Sleep(30 * time.Second)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = OpenContribStore(dir)
			if err != nil {
				t.Fatal(err)
			}
		}
		task, err := s.DelegatedBatch(t.Context(), m.Scope, "pair")
		if err != nil || len(task.Items) != 1 || task.Items[0].State != contract.PTRProofBlocked || task.Items[0].EventAt == 0 ||
			!strings.Contains(task.Items[0].Diagnostic, "source offline") {
			t.Fatalf("diagnostic lost: %+v %v", task, err)
		}
		for _, control := range []string{"pause", "resume", "cancel"} {
			if err := s.ControlDelegatedBatch(t.Context(), m.Scope, "pair", control); err != nil {
				t.Fatal(err)
			}
			if scopes, err := s.NativeReadyScopes(t.Context()); err != nil || len(scopes) != 0 {
				t.Fatalf("requeued on %s", control)
			}
		}
		after, err := s.DelegatedBatch(t.Context(), m.Scope, "pair")
		if err != nil || after.Items[0].State != "cancelled" || after.Items[0].Diagnostic != task.Items[0].Diagnostic {
			t.Fatalf("cancellation lost history: %+v %v", after, err)
		}
	})
}

func TestNative07MigrationPreservesPausedDiagnostic(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenContribStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	proof := &contract.PTRSourceEvidence{MD5: strings.Repeat("a", 32), VerifiedAt: time.Now(),
		Original: contract.VerifiedBooruTag{Name: "square", Category: "general"}}
	m := native07Fixture(1, 2, proof)
	acceptNative07(t, s, m)
	const old = "Waiting for fresh durable provenance"
	if _, err = s.db.Exec("UPDATE ptr_delegated_items SET diagnostic=?, member=json_remove(member,'$.evidence')", old); err != nil {
		t.Fatal(err)
	}
	if err = s.ControlDelegatedBatch(t.Context(), m.Scope, "pair", "pause"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s, err = OpenContribStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		task, err := s.DelegatedBatch(t.Context(), m.Scope, "pair")
		if err != nil || task.Control != "paused" || task.Items[0].State != contract.PTRProofBlocked || task.Items[0].Diagnostic != old {
			t.Fatalf("changed legacy history: %+v %v", task, err)
		}
	}
	s.Close()
}

func TestNative07BlockedLoad(t *testing.T) {
	for _, size := range []int{34, 100, 1000, 11000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				s, err := OpenContribStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				m := native07Fixture(size, contract.PTRRenewableManifest, nil)
				acceptNative07(t, s, m)
				for range 12 {
					if scopes, err := s.NativeReadyScopes(ctx); err != nil || len(scopes) != 0 {
						t.Fatalf("blocked load rescheduled: %v %v", scopes, err)
					}
					time.Sleep(45 * time.Second)
				}
				task, err := s.DelegatedBatch(ctx, m.Scope, "pair")
				if err != nil || len(task.Items) != size {
					t.Fatalf("size=%d actual=%d err=%v", size, len(task.Items), err)
				}
				for _, item := range task.Items {
					if item.State != contract.PTRProofBlocked || item.ProofCode != contract.PTRProofMissing {
						t.Fatalf("wrong item: %+v", item)
					}
				}
				var attempted, blocks int
				if err := s.db.QueryRow("SELECT (SELECT count(*) FROM contrib_batch_attempts),(SELECT count(*) FROM ptr_native_blocks)").Scan(&attempted, &blocks); err != nil || attempted != 0 || blocks != 0 {
					t.Fatalf("intents=%d blocks=%d err=%v", attempted, blocks, err)
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				t.Logf("mappings=%d virtual=%s retained_heap_before=%d retained_heap_after=%d allocated_delta=%d", size, 9*time.Minute, before.HeapAlloc, after.HeapAlloc, after.TotalAlloc-before.TotalAlloc)
				if after.HeapAlloc > before.HeapAlloc+48<<20 {
					t.Fatal("unexpected retained Go heap growth")
				}
			})
		})
	}
}

func TestNative07RenewableLoad(t *testing.T) {
	for _, size := range []int{34, 100, 1000, 11000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, err := OpenContribStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				ctx := t.Context()
				proof := &contract.PTRSourceEvidence{MD5: strings.Repeat("a", 32), VerifiedAt: time.Now(),
					Original: contract.VerifiedBooruTag{Category: "general", Name: "square"}}
				m := native07Fixture(size, contract.PTRRenewableManifest, proof)
				time.Sleep(6 * time.Minute)
				acceptNative07(t, s, m)
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				total, fragments := 0, 0
				for total < size {
					work, err := s.NativeBatchWork(ctx, m.Scope)
					if err != nil || len(work.Members) == 0 || len(work.Members) > 300 {
						t.Fatalf("work window %d: %v", len(work.Members), err)
					}
					for from := 0; from < len(work.Members); from += 100 {
						observed := time.Now()
						// A later fragment can start after all earlier observations expired.
						var reqs []contract.PTRBatchMappingRequest
						for _, member := range work.Members[from:min(from+100, len(work.Members))] {
							reqs = append(reqs, contract.PTRBatchMappingRequest{Operation: member.Operation, Scope: m.Scope, Target: work.Target,
								SHA256: member.SHA256, MD5: proof.MD5, Spelling: member.Spelling, Ideal: member.Ideal, Site: member.Site,
								PostID: member.PostID, VerifiedAt: observed})
						}
						rev, err := s.Revision(ctx)
						if err != nil {
							t.Fatal(err)
						}
						if err := s.BeginNativeBlock(ctx, rev, fmt.Sprintf("fragment-%d", fragments), reqs); err != nil {
							t.Fatal(err)
						}
						// Model an emitted fragment without an acknowledgement. Intent
						// and authorization must remain frozen and ineligible for replay.
						total += len(reqs)
						fragments++
						time.Sleep(6 * time.Minute)
					}
				}
				if fragments != (size+99)/100 {
					t.Fatalf("wrong number of fragments: %d", fragments)
				}
				task, err := s.DelegatedBatch(ctx, m.Scope, "pair")
				if err != nil || len(task.Items) != size {
					t.Fatalf("durable states: %d %v", len(task.Items), err)
				}
				for _, item := range task.Items {
					if item.State != BatchUnknown {
						t.Fatalf("lost acknowledgement no longer indeterminate: %+v", item)
					}
				}
				for range 4 {
					if scopes, err := s.NativeReadyScopes(ctx); err != nil || len(scopes) != 0 {
						t.Fatalf("previous fragment replay: %v %v", scopes, err)
					}
					time.Sleep(time.Minute)
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				t.Logf("mappings=%d durable_fragments=%d retained_heap_before=%d retained_heap_after=%d allocated_delta=%d",
					size, fragments, before.HeapAlloc, after.HeapAlloc, after.TotalAlloc-before.TotalAlloc)
				if after.HeapAlloc > before.HeapAlloc+(48<<20) {
					t.Fatal("unexpected retained Go heap growth")
				}
			})
		})
	}
}

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/monbooru"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestPTRBatchRejectsExpansionAndReusesOnlyConfirmedOperations(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	open := func() *ptr.ContribStore {
		t.Helper()
		store, err := ptr.OpenContribStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	a := contract.PTRBatchMappingRequest{Operation: strings.Repeat("1", 64), Scope: strings.Repeat("2", 64),
		SHA256: strings.Repeat("3", 64), MD5: strings.Repeat("4", 32), Spelling: "confirmed tag", Ideal: "confirmed tag",
		Site: "gelbooru", PostID: "1", VerifiedAt: time.Now().UTC(),
		Target: contract.PTRBatchTarget{Repository: "https://ptr.fixture.invalid", Account: strings.Repeat("a", 64)}}
	b := a
	b.Operation, b.SHA256, b.Spelling, b.Ideal = strings.Repeat("5", 64), strings.Repeat("6", 64), "next tag", "next tag"
	active := map[string]contract.PTRBatchMappingRequest{a.Operation: a, b.Operation: b}
	reverse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer paired-callback" {
			t.Error("missing reverse pairing token")
			w.WriteHeader(401)
			return
		}
		op := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		row, ok := active[op]
		if !ok || r.URL.Path != "/api/v1/ptr-batches/"+row.Scope+"/operations/"+row.Operation {
			http.NotFound(w, r)
			return
		}
		contract.WriteJSON(w, 200, row)
	}))
	defer reverse.Close()
	cfg := testCfg("sim")
	cfg.PTR.CommitSleep = 0
	cfg.Monbooru.APIURL, cfg.Monbooru.APIToken = reverse.URL, "paired-callback"
	store := open()
	peer := &p3CrossPTR{stubPTR: &stubPTR{enabled: true, hasKey: true, contrib: store, status: ptr.Status{State: ptr.StateReady},
		idealTags: map[string]string{a.Spelling: a.Ideal, b.Spelling: b.Ideal, "added tag": "added tag"}}}
	serve := func() *httptest.Server {
		srv, _ := serveFull(t, cfg, peer, fakeProc{}, monbooru.New(config.NewProvider(cfg)))
		return srv
	}
	server := serve()
	send := func(req contract.PTRBatchMappingRequest, want int, state string) {
		t.Helper()
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		resp, out := doJSON(t, "POST", server.URL+"/api/v1/ptr/contrib/batch-mapping", "sim", string(raw))
		if resp.StatusCode != want || (state != "" && out["state"] != state) {
			t.Fatalf("got %d %+v, want %d %q", resp.StatusCode, out, want, state)
		}
	}
	send(a, 200, "acknowledged")
	for name, mutate := range map[string]func(*contract.PTRBatchMappingRequest){
		"extra mapping": func(r *contract.PTRBatchMappingRequest) {
			r.Operation = strings.Repeat("7", 64)
			r.Spelling = "added tag"
			r.Ideal = "added tag"
		},
		"same operation changed spelling": func(r *contract.PTRBatchMappingRequest) { r.Spelling = "added tag" },
		"same operation changed lot":      func(r *contract.PTRBatchMappingRequest) { r.Scope = strings.Repeat("b", 64) },
		"other repository":                func(r *contract.PTRBatchMappingRequest) { r.Target.Repository = "https://other.fixture.invalid" },
		"other account":                   func(r *contract.PTRBatchMappingRequest) { r.Target.Account = strings.Repeat("b", 64) },
		"other file":                      func(r *contract.PTRBatchMappingRequest) { r.SHA256 = strings.Repeat("b", 64) },
		"changed MD5":                     func(r *contract.PTRBatchMappingRequest) { r.MD5 = strings.Repeat("b", 32) },
		"other post":                      func(r *contract.PTRBatchMappingRequest) { r.PostID = "2" },
		"synthetic freshness":             func(r *contract.PTRBatchMappingRequest) { r.VerifiedAt = r.VerifiedAt.Add(time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			in := a
			mutate(&in)
			send(in, 403, "")
			if peer.prepared.Load() != 1 || peer.posts.Load() != 1 {
				t.Fatal("an unauthorized mapping reached the PTR")
			}
		})
	}
	// Persist the verified identity without starting its send, then recover.
	if err := store.RecordBatchAuthorization(ctx, b, b); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = open()
	defer store.Close()
	if err := store.CheckBatchAuthorization(ctx, b); err != nil {
		t.Fatal(err)
	}
	changed := b
	changed.Spelling, changed.Ideal = "added tag", "added tag"
	if err := store.RecordBatchAuthorization(ctx, changed, changed); !errors.Is(err, ptr.ErrBatchAuthorization) {
		t.Fatalf("persisted registration was replaced: %v", err)
	}
	if err := store.CheckBatchAuthorization(ctx, b); err != nil {
		t.Fatalf("original registration was lost: %v", err)
	}
	peer.contrib = store
	server = serve()
	send(b, 200, "acknowledged")
	send(b, 200, "acknowledged")
	if peer.posts.Load() != 2 {
		t.Fatalf("expected two authorized sends total, got %d", peer.posts.Load())
	}
}

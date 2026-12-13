package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/monbooru"
	"github.com/monbooru/monloader/internal/pipeline"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/queue"
	"github.com/monbooru/monloader/internal/shared/contract"
)

type p3CrossPTR struct {
	*stubPTR
	posts    atomic.Int64
	prepared atomic.Int64
}

// crossBatchPeer connects the real client to the other app's loopback server.
// Read the address at request time so either fixture can start first.
func crossBatchPeer(t *testing.T, dir string, cfg *config.Config) *monbooru.Client {
	t.Helper()
	transport := &http.Client{Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := os.ReadFile(filepath.Join(dir, "callback-url"))
		if err != nil {
			w.WriteHeader(503)
			return
		}
		u, err := url.Parse(string(raw))
		if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" ||
			u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			t.Error("invalid loopback callback fixture address")
			w.WriteHeader(503)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, u.String()+r.URL.RequestURI(), nil)
		if err != nil {
			w.WriteHeader(503)
			return
		}
		req.Header.Set("Authorization", r.Header.Get("Authorization"))
		resp, err := transport.Do(req)
		if err != nil {
			w.WriteHeader(503)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxy.Close)
	cfg.Monbooru.APIURL, cfg.Monbooru.APIToken = proxy.URL, "cross-callback"
	return monbooru.New(config.NewProvider(cfg))
}

func (p *p3CrossPTR) PTRBatchTarget(context.Context) (contract.PTRBatchTarget, error) {
	return contract.PTRBatchTarget{Repository: "https://ptr.fixture.invalid", Account: strings.Repeat("a", 64)}, nil
}

func (p *p3CrossPTR) PrepareBatchSender(context.Context, contract.PTRBatchTarget) (*ptr.TagFilter, func(context.Context, *ptr.C2SUpdate) error, error) {
	p.prepared.Add(1)
	return nil, func(_ context.Context, _ *ptr.C2SUpdate) error {
		p.posts.Add(1)
		return nil
	}, nil
}

func (p *p3CrossPTR) RefreshTagFilter(context.Context) (*ptr.TagFilter, error)   { return nil, nil }
func (p *p3CrossPTR) PostUpdateTo(context.Context, string, *ptr.C2SUpdate) error { return nil }

// TestP3CrossAppPeer hosts the real MonLoader API on loopback for the
// MonBooru integration test. Only account and upstream PTR I/O are simulated.
func TestP3CrossAppPeer(t *testing.T) {
	control := os.Getenv("FEAT003_P3_CROSS_CONTROL")
	if control == "" {
		t.Skip("cross-application fixture is started explicitly")
	}
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	peer := &p3CrossPTR{stubPTR: &stubPTR{enabled: true, hasKey: true, contrib: store,
		status: ptr.Status{Enabled: true, State: ptr.StateReady}, idealTags: map[string]string{"red hair": "red hair"}}}
	cfg := testCfg("sim")
	cfg.Auth.Tokens[0].Paired = contract.AppMonbooru
	callback := crossBatchPeer(t, control, cfg)
	provider := config.NewProvider(cfg)
	processor := pipeline.New(nil, nil, callback, provider, "", nil, peer, nil)
	q := queue.New(processor, 1, 100)
	q.Start()
	defer q.Close()
	pairUnavailable := http.NotFound
	h := New(q, nil, nil, provider, nil, "test", nil, peer, Host{Monbooru: callback,
		Pair: PairHandlers{Request: pairUnavailable, Status: pairUnavailable, Teardown: pairUnavailable},
	})
	mux := http.NewServeMux()
	h.Mount(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	if err := os.WriteFile(filepath.Join(control, "url"), []byte(server.URL), 0600); err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(90 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatal("MonBooru did not signal test completion")
		case <-ticker.C:
			if _, err := os.Stat(filepath.Join(control, "done")); err == nil {
				if n := peer.posts.Load(); n != 1 {
					t.Fatalf("expected exactly one simulated upstream mapping POST, got %d", n)
				}
				return
			}
		}
	}
}

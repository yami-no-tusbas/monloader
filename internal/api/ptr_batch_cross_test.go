package api

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

type p3CrossPTR struct {
	*stubPTR
	posts atomic.Int64
}

func (p *p3CrossPTR) PTRBatchTarget(context.Context) (contract.PTRBatchTarget, error) {
	return contract.PTRBatchTarget{Repository: "https://ptr.fixture.invalid", Account: strings.Repeat("a", 64)}, nil
}

func (p *p3CrossPTR) PrepareBatchSender(context.Context, contract.PTRBatchTarget) (*ptr.TagFilter, func(context.Context, *ptr.C2SUpdate) error, error) {
	return nil, func(_ context.Context, _ *ptr.C2SUpdate) error {
		p.posts.Add(1)
		return nil
	}, nil
}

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
	server, _ := serveProc(t, testCfg("sim"), peer, fakeProc{})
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

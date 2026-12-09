package contrib

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestCanonicalManualAndBulkSharePersistentDeduplication(t *testing.T) {
	path := t.TempDir()
	sha := strings.Repeat("a", 64)
	open := func() (*ptr.ContribStore, bulkTestService) {
		store, err := ptr.OpenContribStore(path)
		if err != nil {
			t.Fatal(err)
		}
		return store, bulkTestService{store: store, ideals: map[string]string{"01boy": "01boy", "1boy": "01boy"}}
	}
	store, svc := open()
	manual := func(tag string) []int64 {
		_, ids := StageAll(svc, store, []contract.ContribItem{{Kind: contract.ContribMappingAdd, Tag: tag, SHA256: sha}}, "manual")
		return ids
	}
	ids := manual("1boy")
	if len(ids) != 1 {
		t.Fatalf("stage: %v", ids)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, svc = open()
	defer store.Close()
	if ids := manual("01boy"); len(ids) != 0 {
		t.Fatal("equivalent manual spelling staged twice")
	}
	if _, err := ReserveBulkAdd(context.Background(), svc, sha, "01boy", "bulk"); err == nil {
		t.Fatal("simulation reserved an already staged alias")
	}
	items, err := store.ClaimIDs(ids)
	if err != nil || len(items) != 1 {
		t.Fatalf("claim: %v %v", items, err)
	}
	rev, err := store.Revision(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err = store.BeginEmission(context.Background(), rev, items, "https://fixture.invalid"); err != nil {
		t.Fatal(err)
	}
	svc.status.CoveredThrough = time.Now().Add(time.Hour).Unix()
	if ids := manual("01boy"); len(ids) != 0 {
		t.Fatal("snapshot without the mapping permitted an ambiguous resend")
	}
	res, err := BulkPreview(context.Background(), svc, contract.BulkContribPreviewRequest{SHA256: sha, Tags: []string{"01boy"}})
	if err != nil || len(res.Mappings) != 1 || res.Mappings[0].State != "unknown" {
		t.Fatalf("preview: %+v %v", res, err)
	}
	hash, _ := hex.DecodeString(sha)
	holds, err := store.Reservations(context.Background(), hash)
	if err != nil || len(holds) != 0 {
		t.Fatalf("dedup depended on a lease: %v %v", holds, err)
	}
}

package contrib

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

type bulkTestService struct {
	Service
	store     *ptr.ContribStore
	ideals    map[string]string
	displayed map[string]bool
	status    ptr.Status
}

func (s bulkTestService) HashHasIdeal(string, string) (bool, error) { return false, nil }
func (s bulkTestService) RawTagsForHash(string) ([]string, error)   { return nil, nil }
func (s bulkTestService) CaughtUp() bool                            { return true }
func (s bulkTestService) Provisional() bool                         { return false }
func (s bulkTestService) Contrib() *ptr.ContribStore                { return s.store }
func (s bulkTestService) Status() ptr.Status                        { return s.status }
func (s bulkTestService) TagFilterCached() *ptr.TagFilter           { return nil }
func (s bulkTestService) IdealTag(raw string) (string, bool, error) {
	ideal, ok := s.ideals[raw]
	return ideal, ok, nil
}
func (s bulkTestService) HashHasIdeals(_ string, _ []string) (map[string]bool, error) {
	return s.displayed, nil
}

func TestBulkPreviewFindsQueuedAndSentAliasesOutsideRequest(t *testing.T) {
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	hash := bytes.Repeat([]byte{0xaa}, 32)
	stage := func(tag string) int64 {
		id, _, err := store.Stage(ptr.ContribItem{Kind: ptr.ContribMappingAdd, Tag: tag, Hash: hash})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	stage("alternate queued")
	sent := stage("alternate sent")
	items, err := store.ClaimIDs([]int64{sent})
	if err != nil || len(items) != 1 {
		t.Fatalf("claim: %v %v", items, err)
	}
	logID, err := store.Complete(items[0])
	if err != nil {
		t.Fatal(err)
	}
	svc := bulkTestService{store: store, displayed: map[string]bool{"present": true}, ideals: map[string]string{
		"alternate queued": "queued", "alternate sent": "sent", "queued": "queued", "sent": "sent", "present": "present", "fresh": "fresh",
	}}
	req := contract.BulkContribPreviewRequest{SHA256: strings.Repeat("a", 64), Tags: []string{"queued", "sent", "present", "fresh"}}
	out, err := BulkPreview(context.Background(), svc, req)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"queued", "sent", "present", "candidate"} {
		if out.Mappings[i].State != want {
			t.Errorf("mapping %d = %+v, want %q", i, out.Mappings[i], want)
		}
	}
	svc.status.CoveredThrough = time.Now().Add(time.Minute).Unix()
	out, err = BulkPreview(context.Background(), svc, req)
	if err != nil || out.Mappings[1].State != "unknown" {
		t.Fatalf("no visible mapping after claimed coverage: %+v, %v", out, err)
	}
	if err := store.SetOutcome(logID, ptr.OutcomeNotTaken); err != nil {
		t.Fatal(err)
	}
	out, err = BulkPreview(context.Background(), svc, req)
	if err != nil || out.Mappings[1].State != "ineligible" {
		t.Fatalf("rejected prior add: %+v, %v", out, err)
	}
	stage("unresolvable")
	if _, err := BulkPreview(context.Background(), svc, req); err == nil {
		t.Fatal("ignored an unresolved recorded alias")
	}
}

func TestBulkBlockedPropagatesIndexLookupErrors(t *testing.T) {
	want := errors.New("index read failed")
	_, err := bulkBlocked([]ptr.BulkAddState{{Tag: "alias", State: "queued"}}, func(string) (string, bool, error) { return "", false, want })
	if !errors.Is(err, want) {
		t.Fatalf("error = %v", err)
	}
}

type changingBulkService struct {
	bulkTestService
	reads int
}

func (s *changingBulkService) Status() ptr.Status {
	s.reads++
	return ptr.Status{Progress: ptr.Progress{UpdateIndex: uint64(s.reads)}}
}

func TestBulkPreviewRefusesChangedPTRSnapshot(t *testing.T) {
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	svc := &changingBulkService{bulkTestService: bulkTestService{
		store: store, ideals: map[string]string{"fresh": "fresh"},
	}}
	req := contract.BulkContribPreviewRequest{SHA256: strings.Repeat("a", 64), Tags: []string{"fresh"}}
	out, err := BulkPreview(context.Background(), svc, req)
	if !errors.Is(err, ErrPreviewSnapshotChanged) || len(out.Mappings) != 0 {
		t.Fatalf("accepted an unstable snapshot: %+v, %v", out, err)
	}
}

func TestCanonicalReservationCoordinatesConcurrentAndManualAdds(t *testing.T) {
	ctx := context.Background()
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	svc := bulkTestService{store: store, ideals: map[string]string{"01boy": "01boy", "1boy": "01boy"}}
	hash := strings.Repeat("a", 64)
	results := make(chan func() error, 8)
	errorsOut := make(chan error, 8)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			owner := strconv.Itoa(i)
			if release, err := ReserveBulkAdd(ctx, svc, hash, "01boy", owner); err != nil {
				errorsOut <- err
			} else {
				results <- release
			}
		}()
	}
	wg.Wait()
	if len(results) != 1 || len(errorsOut) != 7 {
		t.Fatalf("reservations: %d, rejected: %d", len(results), len(errorsOut))
	}
	release := <-results
	item := contract.ContribItem{Kind: contract.ContribMappingAdd, Tag: "1boy", SHA256: hash}
	out, ids := StageAll(svc, store, []contract.ContribItem{item}, "manual")
	if len(ids) != 0 || len(out) != 1 || out[0].Result != contract.ContribDuplicate {
		t.Fatalf("manual alias bypassed reservation: %+v %v", out, ids)
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	_, ids = StageAll(svc, store, []contract.ContribItem{item}, "manual")
	if len(ids) != 1 {
		t.Fatalf("manual blocked after release: %v", ids)
	}
	if _, err := ReserveBulkAdd(ctx, svc, hash, "01boy", "automatic"); err == nil {
		t.Fatal("reserved an alias already staged manually")
	}
}

func TestManualStagingRacesCanonicalReservation(t *testing.T) {
	ctx := context.Background()
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	svc := bulkTestService{store: store, ideals: map[string]string{"01boy": "01boy", "1boy": "01boy"}}
	for i := range 8 {
		hash := fmt.Sprintf("%064x", i+1)
		start := make(chan struct{})
		auto := make(chan error, 1)
		manual := make(chan []int64, 1)
		go func() {
			<-start
			_, err := ReserveBulkAdd(ctx, svc, hash, "01boy", "bulk")
			auto <- err
		}()
		go func() {
			<-start
			_, ids := StageAll(svc, store, []contract.ContribItem{{Kind: contract.ContribMappingAdd, Tag: "1boy", SHA256: hash}}, "manual")
			manual <- ids
		}()
		close(start)
		autoErr, manualIDs := <-auto, <-manual
		if (autoErr == nil) == (len(manualIDs) == 1) {
			t.Fatalf("one path must win for %s: reservation error %v, manual ids %v", hash, autoErr, manualIDs)
		}
	}
}

func TestCanonicalReservationReleasesAfterCancellation(t *testing.T) {
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	svc := bulkTestService{store: store, ideals: map[string]string{"01boy": "01boy"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sha := strings.Repeat("a", 64)
	first, err := ReserveBulkAdd(ctx, svc, sha, "01boy", "same-owner")
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for {
		holds, err := store.Reservations(context.Background(), bytes.Repeat([]byte{0xaa}, 32))
		if err != nil {
			t.Fatal(err)
		}
		if len(holds) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("reservation was not released on cancellation")
		}
		time.Sleep(time.Millisecond)
	}
	second, err := ReserveBulkAdd(context.Background(), svc, sha, "01boy", "same-owner")
	if err != nil {
		t.Fatal(err)
	}
	defer second()
	if err := first(); err != nil {
		t.Fatal(err)
	}
	holds, err := store.Reservations(context.Background(), bytes.Repeat([]byte{0xaa}, 32))
	if err != nil || len(holds) != 1 {
		t.Fatalf("stale release changed the successor's reservation: %v, %v", holds, err)
	}
}

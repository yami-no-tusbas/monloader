package pipeline

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
)

func TestContribCancelDuringPostKeepsUnknownAcceptance(t *testing.T) {
	store := newContribStore(t)
	ids := stageBulk(t, store, 3, 1)
	sender := newContribSender(store)
	started := make(chan struct{})
	sender.postOverride = func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	q := contribQueue(t, sender)
	job := q.EnqueueContrib(ids, false)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("simulated POST never started")
	}
	if err := q.CancelSeries(job); err != nil {
		t.Fatal(err)
	}
	waitJob(t, q, q.EnqueueContrib(nil, true))
	rows := mustUnsent(t, store)
	if len(rows) != 1 || rows[0].Status != "uncertain" || sender.calls != 1 {
		t.Fatalf("cancellation lost the intent or replayed it: %+v, %d", rows, sender.calls)
	}
}

func TestContribAcceptedButLostReplyNeverReplays(t *testing.T) {
	path := t.TempDir()
	store, err := ptr.OpenContribStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	id, _, err := store.Stage(ptr.ContribItem{Kind: ptr.ContribMappingAdd, Tag: "example", Hash: hashN(0x1a)})
	if err != nil {
		t.Fatal(err)
	}
	sender := newContribSender(store)
	sender.failFrom = 0
	sender.failErr = &ptr.ServerError{Status: http.StatusGatewayTimeout, Message: "acknowledgement lost"}
	sender.onPost = func() {
		rows := mustUnsent(t, store)
		if len(rows) != 1 || rows[0].Status != "uncertain" {
			t.Errorf("emission was not recorded before the simulated peer accepted: %+v", rows)
		}
	}
	q := contribQueue(t, sender)
	waitJob(t, q, q.EnqueueContrib([]int64{id}, false))
	q.Pause()
	queued := q.EnqueueContrib(nil, true)
	if err := q.CancelSeries(queued); err != nil {
		t.Fatal(err)
	}
	q.Resume()
	waitJob(t, q, q.EnqueueContrib(nil, true))
	if sender.calls != 1 {
		t.Fatalf("ambiguous submission produced %d simulated POSTs", sender.calls)
	}
	rows := mustUnsent(t, store)
	if len(rows) != 1 || rows[0].Status != "uncertain" {
		t.Fatalf("ambiguous submission lost: %+v", rows)
	}
}

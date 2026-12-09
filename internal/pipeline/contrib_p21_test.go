package pipeline

import (
	"net/http"
	"testing"

	"github.com/monbooru/monloader/internal/ptr"
)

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

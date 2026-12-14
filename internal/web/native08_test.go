package web

import (
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/monbooru/monloader/internal/outcome"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/queue"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestNative08BatchPages(t *testing.T) {
	srv := stubbedServer(t, "")
	store, err := ptr.OpenContribStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	m := contract.PTRBatchManifest{Scope: "demo", JobID: 1}
	for i := range 11000 {
		member := contract.PTRBatchMember{Operation: fmt.Sprint(i), Ideal: fmt.Sprintf("cloud %02d", i%22), Spelling: fmt.Sprintf("form_%05d", i), ImageID: int64(i/22 + 1)}
		if i == 0 {
			member.Preparation = "changed"
		}
		m.Members = append(m.Members, member)
	}
	if err = store.AcceptDelegatedBatch(t.Context(), "fixture", m); err != nil {
		t.Fatal(err)
	}
	render := func(query string) string {
		q, err := url.ParseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		p, err := batchPage(t.Context(), store, q)
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		srv.render(rec, "ptr_batches", map[string]any{"Page": p, "CSRFToken": "demo"})
		html := rec.Body.String()
		if !strings.Contains(html, "11000 confirmed mappings · 22 distinct tags · 500 distinct images") || !strings.Contains(html, "10999 remaining") {
			t.Fatal(html[:min(500, len(html))])
		}
		return html
	}
	closed := render("")
	if strings.Count(closed, "<details") != 20 || strings.Contains(closed, "form_") || !strings.Contains(closed, "500 mappings · 500 distinct images") || len(closed) > 20000 {
		t.Fatal(len(closed))
	}
	first := render("group-demo-0=1")
	if strings.Count(first, "data-mapping") != 50 || !strings.Contains(first, "form_00000") || !strings.Contains(first, "Local file changed") {
		t.Fatal("first page")
	}
	next := render("group-demo-0=2&group-demo-1=1")
	if strings.Count(next, "data-mapping") != 100 || strings.Contains(next, "form_00000") || !strings.Contains(next, "form_01100") || !strings.Contains(next, "form_00001") {
		t.Fatal("details")
	}
	if err = store.ControlDelegatedBatch(t.Context(), "demo", "fixture", "pause"); err != nil {
		t.Fatal(err)
	}
	refresh := render("group-demo-0=2&group-demo-1=1")
	if strings.Count(refresh, " open>") != 2 || !strings.Contains(refresh, "form_01100") || !strings.Contains(refresh, "paused") {
		t.Fatal("lost expansion")
	}
	last := render("tags-demo=2")
	if strings.Count(last, "<details") != 2 || !strings.Contains(last, "cloud 21") {
		t.Fatal("tag page")
	}
	t.Logf("11000 mappings, closed %d bytes, 50 details %d bytes", len(closed), len(first))
}
func TestNative08ProgressAndLabels(t *testing.T) {
	if contribJobNote("committed 2 tag adds") != "acknowledged 2 mapping additions" {
		t.Fatal("manual summary")
	}
	if v := itemView(queue.Item{Error: "remote acceptance is unknown; reconcile before retrying"}, map[string]any{"Kind": queue.KindContrib}); !strings.Contains(v.Outcome, "indeterminate") {
		t.Fatal(v)
	}
	var c batchCounts
	for _, state := range []string{"pending", "sending", "proof_blocked", "excluded", "acknowledged", "applied", "indeterminate"} {
		c.add(state)
	}
	if c.Total != 7 || c.Processed != 3 || c.Unknown != 1 || c.Remaining != 3 || c.Blocked != 1 || c.Acknowledged != 1 || c.Applied != 1 || c.Excluded != 1 {
		t.Fatal(c)
	}
	job := leadJob(1, queue.JobRunning, "")
	job.Kind = queue.KindContrib
	body := renderRows(stubbedServer(t, ""), row(jobGroup{Root: 1, Lead: job, Items: []queue.Item{{Outcome: outcome.Created}, {Outcome: outcome.Duplicate}, {Status: queue.ItemPending}}}))
	for _, bad := range []string{"downloading...", ">created<", ">duplicate<"} {
		if strings.Contains(body, bad) {
			t.Fatal(body)
		}
	}
	for _, want := range []string{"processing contributions", "acknowledged", "not sent"} {
		if !strings.Contains(body, want) {
			t.Fatal(body)
		}
	}
}

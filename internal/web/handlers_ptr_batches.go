package web

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func (s *Server) RelayNativeBatches(ctx context.Context) {
	s.ptrBatchAPI.RelayNativeBatches(ctx)
}

func (s *Server) ptrBatchesFragment(w http.ResponseWriter, r *http.Request) {
	data := map[string]any{"CSRFToken": s.csrf(r)}
	if store := s.ptr.Contrib(); store != nil {
		tasks, err := batchPage(r.Context(), store, r.URL.Query())
		data["Page"] = tasks
		data["BatchError"] = err != nil
	}
	w.Header().Set("Cache-Control", "no-store")
	s.render(w, "ptr_batches", data)
}

func (s *Server) ptrBatchControl(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "Invalid batch control", 400)
		return
	}
	store := s.ptr.Contrib()
	if store == nil {
		http.Error(w, "The PTR contribution store is unavailable", 503)
		return
	}
	if err := store.ControlDelegatedBatch(r.Context(), r.PathValue("scope"), "", r.FormValue("action")); err != nil {
		http.Error(w, "Batch control was refused", 409)
		return
	}
	http.Redirect(w, r, "/ptr#ptr-batches", 303)
}

const (
	batchesPerPage  = 5
	tagsPerPage     = 20
	mappingsPerPage = 50
)

type batchPager struct {
	Key                  string
	Page, Previous, Next int
}

func pager(q url.Values, key string) batchPager {
	n, err := strconv.Atoi(q.Get(key))
	if err != nil || n < 1 || n > 1000000 {
		n = 1
	}
	return batchPager{Key: key, Page: n, Previous: n - 1}
}

type batchCounts struct {
	Total, Processed, Remaining, Blocked, Images int
	Acknowledged, Applied, Unknown, Present      int
	Excluded, Rejected, Cancelled                int
	NotTaken, Rescinded, Unavailable             int
}

func (c *batchCounts) add(state string) {
	c.Total++
	switch state {
	case "pending", "sending":
		c.Remaining++
	case contract.PTRProofBlocked:
		c.Remaining++
		c.Blocked++
	case ptr.BatchUnknown:
		c.Unknown++
	case ptr.BatchAccepted:
		c.Acknowledged++
	case ptr.OutcomeApplied:
		c.Applied++
	case "not_taken":
		c.NotTaken++
	case "rescinded":
		c.Rescinded++
	case "history_unavailable":
		c.Unavailable++
	case "excluded":
		c.Excluded++
	case "present":
		c.Present++
	case "rejected":
		c.Rejected++
	case "cancelled":
		c.Cancelled++
	}
	c.Processed = c.Total - c.Remaining - c.Unknown
}

type mappingRow struct {
	contract.PTRBatchTaskItem
	Image int64
}
type tagGroup struct {
	batchCounts
	Pager batchPager
	Ideal string
	Open  bool
	Rows  []mappingRow
}
type batchView struct {
	batchCounts
	Task   contract.PTRBatchTask
	Tags   int
	Pager  batchPager
	Groups []*tagGroup
}
type batchList struct {
	Pager   batchPager
	Batches []batchView
}

// Groups follow first occurrence in the immutable manifest. Page keys never
// contain a user-supplied tag. Retain only expanded rows on the current page.
func batchPage(ctx context.Context, store *ptr.ContribStore, q url.Values) (batchList, error) {
	out := batchList{Pager: pager(q, "batches")}
	scopes, err := store.BatchScopes(ctx, (out.Pager.Page-1)*batchesPerPage, batchesPerPage+1)
	if err != nil {
		return out, err
	}
	if len(scopes) > batchesPerPage {
		out.Pager.Next = out.Pager.Page + 1
		scopes = scopes[:batchesPerPage]
	}
	for _, scope := range scopes {
		v := batchView{Pager: pager(q, "tags-"+scope)}
		start := (v.Pager.Page - 1) * tagsPerPage
		groups := map[string]*tagGroup{}
		images := map[int64]bool{}
		type pair struct {
			tag   string
			image int64
		}
		seen := map[pair]bool{}
		task, err := store.VisitBatch(ctx, scope, func(item contract.PTRBatchTaskItem, ideal string, image int64) {
			v.add(item.State)
			g, exists := groups[ideal]
			if !exists {
				index := len(groups)
				if ideal != "" {
					v.Tags++
				}
				if index >= start && index < start+tagsPerPage {
					key := "group-" + scope + "-" + strconv.Itoa(index)
					g = &tagGroup{Ideal: ideal, Pager: pager(q, key), Open: q.Has(key)}
					v.Groups = append(v.Groups, g)
				}
				groups[ideal] = g
			}
			if image > 0 {
				images[image] = true
			}
			if g == nil {
				return
			}
			g.add(item.State)
			key := pair{ideal, image}
			if image > 0 && !seen[key] {
				seen[key] = true
				g.Images++
			}
			if g.Open {
				end := g.Pager.Page * mappingsPerPage
				if g.Total > end {
					g.Pager.Next = g.Pager.Page + 1
				} else if g.Total > end-mappingsPerPage {
					g.Rows = append(g.Rows, mappingRow{item, image})
				}
			}
		})
		if err != nil {
			return out, err
		}
		v.Task = task
		v.Images = len(images)
		if len(groups) > start+tagsPerPage {
			v.Pager.Next = v.Pager.Page + 1
		}
		out.Batches = append(out.Batches, v)
	}
	return out, nil
}

package web

import (
	"context"
	"net/http"

	"github.com/monbooru/monloader/internal/shared/contract"
)

func (s *Server) RelayNativeBatches(ctx context.Context) {
	s.ptrBatchAPI.RelayNativeBatches(ctx)
}

func (s *Server) ptrBatchesFragment(w http.ResponseWriter, r *http.Request) {
	data := map[string]any{"CSRFToken": s.csrf(r)}
	if store := s.ptr.Contrib(); store != nil {
		tasks, err := store.DelegatedBatches(r.Context())
		data["Batches"] = tasks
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

func ptrBatchRemaining(t contract.PTRBatchTask) int {
	n := 0
	for _, i := range t.Items {
		if i.State == "pending" || i.State == "sending" || i.State == contract.PTRProofBlocked {
			n++
		}
	}
	return n
}

func ptrBatchProcessed(t contract.PTRBatchTask) int {
	n := len(t.Items) - ptrBatchRemaining(t)
	for _, i := range t.Items {
		if i.State == "indeterminate" {
			n--
		}
	}
	return n
}

func ptrBatchBlocked(t contract.PTRBatchTask) int {
	n := 0
	for _, i := range t.Items {
		if i.State == contract.PTRProofBlocked {
			n++
		}
	}
	return n
}

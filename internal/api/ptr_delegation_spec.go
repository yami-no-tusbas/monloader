package api

import "github.com/monbooru/monloader/internal/shared/contract"

func (h *Handler) delegatedBatchEndpoints() []endpoint {
	task := response{Status: "200", Description: "Durable batch state", Props: []prop{
		{Name: "scope", Type: "string"}, {Name: "job_id", Type: "integer"}, {Name: "confirmed_at", Type: "integer"},
		{Name: "projected_at", Type: "integer"}, {Name: "control", Type: "string"}, {Name: "items", Type: "array", Items: &prop{Type: "object", Props: []prop{
			{Name: "operation", Type: "string"}, {Name: "spelling", Type: "string"}, {Name: "state", Type: "string"},
			{Name: "diagnostic", Type: "string"}, {Name: "ready_at", Type: "integer"},
			{Name: "receipt_at", Type: "integer"},
			{Name: "outcome_at", Type: "integer"},
			{Name: "observed_present_at", Type: "integer"},
			{Name: "covered_through", Type: "integer"},
			{Name: "detail_purged", Type: "boolean"},
			{Name: "history_incomplete", Type: "boolean"},
			{Name: "history_conflict", Type: "boolean"},
			{Name: "proof_code", Type: "string"}, {Name: "event_at", Type: "integer"},
		}}},
	}}
	scope := param{Name: "scope", In: "path", Description: "Confirmed batch digest", Required: true}
	return []endpoint{
		{Method: "POST", Path: "/api/v1/ptr/contrib/batches", Summary: "Persist a complete confirmed PTR batch",
			OperationID: "acceptPTRBatch", Paired: contract.AppMonbooru,
			Description: "Reads the immutable manifest directly from the configured paired MonBooru.",
			Request:     &reqBody{Required: []string{"scope"}, Props: []prop{{Name: "scope", Type: "string"}}},
			Responses:   []response{task}, Handler: h.ptrAcceptBatch},
		{Method: "GET", Path: "/api/v1/ptr/contrib/batches/{scope}", Summary: "Read a delegated PTR batch",
			OperationID: "readPTRBatch", Paired: contract.AppMonbooru, Params: []param{scope},
			Responses: []response{task}, Handler: h.ptrDelegatedBatch},
		{Method: "POST", Path: "/api/v1/ptr/contrib/batches/{scope}", Summary: "Pause, resume or cancel a delegated PTR batch",
			OperationID: "controlPTRBatch", Paired: contract.AppMonbooru, Params: []param{scope},
			Request:   &reqBody{Required: []string{"action"}, Props: []prop{{Name: "action", Type: "string"}}},
			Responses: []response{task}, Handler: h.ptrDelegatedBatch},
	}
}

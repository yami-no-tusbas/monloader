package api

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/monbooru/monloader/internal/contrib"
	"github.com/monbooru/monloader/internal/monbooru"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
	"io"
	"net/http"
	"net/url"
	"time"
)

type delegatedBatchPeer interface {
	PTRBatchManifest(context.Context, string) (contract.PTRBatchManifest, error)
	RevalidatePTRBatch(context.Context, string, string) (contract.PTRBatchRevalidation, error)
}

func (h *Handler) pairedBatchToken(w http.ResponseWriter, r *http.Request) string {
	token, _, _, _ := h.cfg.Current().Auth.Tokens.Authorize(r.Header.Get("Authorization"), scopeForMethod(r.Method))
	if token == nil || token.Paired != contract.AppMonbooru || token.ID == "" {
		contract.WriteError(w, 403, "insufficient_scope", "a paired MonBooru token is required")
		return ""
	}
	w.Header().Set("Cache-Control", "no-store")
	return token.ID
}

func validBatchManifest(m contract.PTRBatchManifest, scope string) bool {
	repo, err := url.Parse(m.Target.Repository)
	if err != nil || repo.Hostname() == "" || (repo.Scheme != "https" && repo.Scheme != "http") ||
		repo.User != nil || repo.RawQuery != "" || repo.Fragment != "" || repo.ForceQuery ||
		(m.Version != 0 && m.Version != 2 && m.Version != contract.PTRRenewableManifest) {
		return false
	}
	if m.Scope != scope || m.JobID <= 0 || m.ConfirmedAt <= 0 || !contrib.ValidHash(m.Target.Account) ||
		m.Target.Repository == "" || len(m.Members) == 0 {
		return false
	}
	pairs := make(map[[2]string]bool, len(m.Members))
	for position, member := range m.Members {
		sum := sha256.Sum256(fmt.Appendf(nil, "%s/%d", scope, position))
		key := [2]string{member.SHA256, member.Ideal}
		if member.Operation != hex.EncodeToString(sum[:]) || member.ImageID <= 0 || !contrib.ValidHash(member.SHA256) ||
			member.LocalTag == "" || member.Spelling == "" || member.Ideal == "" || len(member.Spelling) > 1024 || len(member.Ideal) > 1024 ||
			(member.Site != "danbooru" && member.Site != "gelbooru" && member.Site != "e621") ||
			!bulkPostID.MatchString(member.PostID) || pairs[key] {
			return false
		}
		pairs[key] = true
	}
	return true
}

func (h *Handler) ptrAcceptBatch(w http.ResponseWriter, r *http.Request) {
	owner := h.pairedBatchToken(w, r)
	if owner == "" {
		return
	}
	var req contract.PTRBatchTransfer
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		contract.RefuseJSONBody(w, err, maxRequestBody)
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		contract.WriteError(w, 400, errInvalidRequest, "expected one batch transfer")
		return
	}
	if !contrib.ValidHash(req.Scope) {
		contract.WriteError(w, 400, errInvalidRequest, "invalid batch identity")
		return
	}
	store, ok := h.contribStore(w)
	if !ok {
		return
	}
	if exists, err := store.HasDelegatedBatch(r.Context(), req.Scope); err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "batch state unavailable")
		return
	} else if exists {
		if _, err := store.DelegatedBatch(r.Context(), req.Scope, owner); err != nil {
			contract.WriteError(w, 404, errNotFound, "no batch for this pairing")
			return
		}
		if err := store.StampNativeAcceptance(r.Context(), req.Scope); err != nil {
			contract.WriteError(w, 503, errPTRUnavailable, "batch acceptance unavailable")
			return
		}
		h.writeDelegatedBatch(w, r, store, owner, req.Scope)
		return
	}
	peer, ok := h.host.Monbooru.(delegatedBatchPeer)
	if !ok {
		contract.WriteError(w, 503, errPTRUnavailable, "paired MonBooru unavailable")
		return
	}
	readStart := time.Now()
	manifest, err := peer.PTRBatchManifest(r.Context(), req.Scope)
	if errors.Is(err, monbooru.ErrPTRBatchUnauthorized) {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "no confirmed batch at the paired MonBooru")
		return
	}
	if err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "confirmed manifest unavailable")
		return
	}
	if !validBatchManifest(manifest, req.Scope) {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "invalid confirmed manifest")
		return
	}
	readDuration := time.Since(readStart)
	persistStart := time.Now()
	err = store.AcceptDelegatedBatch(r.Context(), owner, manifest)
	if errors.Is(err, ptr.ErrBatchAuthorization) {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "previously accepted scope cannot be changed")
		return
	}
	if err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "batch could not be persisted")
		return
	}
	if err := store.StampNativeAcceptance(r.Context(), req.Scope); err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "batch acceptance unavailable")
		return
	}
	logx.Infof("PTR lot %s: %d mappings, manifeste %s, persistance %s", manifest.Scope, len(manifest.Members), readDuration, time.Since(persistStart))
	if h.queue != nil {
		if ready, err := store.NativeScopeReady(r.Context(), req.Scope); err == nil && ready {
			h.queue.EnsureNativeContrib(req.Scope)
		}
	}
	h.writeDelegatedBatch(w, r, store, owner, req.Scope)
}

func (h *Handler) ptrDelegatedBatch(w http.ResponseWriter, r *http.Request) {
	owner := h.pairedBatchToken(w, r)
	if owner == "" {
		return
	}
	scope := r.PathValue("scope")
	if !contrib.ValidHash(scope) {
		contract.WriteError(w, 400, errInvalidRequest, "invalid batch identity")
		return
	}
	store, ok := h.contribStore(w)
	if !ok {
		return
	}
	if r.Method == http.MethodPost {
		var cmd contract.PTRBatchControl
		if !contract.DecodeJSON(w, r, &cmd, maxRequestBody) {
			return
		}
		err := store.ControlDelegatedBatch(r.Context(), scope, owner, cmd.Action)
		if err != nil {
			contract.WriteError(w, 409, "ptr_batch_control_refused", "batch control did not change")
			return
		}
	}
	h.writeDelegatedBatch(w, r, store, owner, scope)
}

func (h *Handler) writeDelegatedBatch(w http.ResponseWriter, r *http.Request, store *ptr.ContribStore, owner, scope string) {
	task, err := store.DelegatedBatch(r.Context(), scope, owner)
	if errors.Is(err, sql.ErrNoRows) {
		contract.WriteError(w, 404, errNotFound, "no batch for this pairing")
		return
	}
	if err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "batch state unavailable")
		return
	}
	contract.WriteJSON(w, 200, task)
}

// RelayNativeBatches restores native queue jobs from durable accepted scopes.
// This relay schedules jobs only. All preparation and sends run in Processor.
func (h *Handler) RelayNativeBatches(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			store := h.ptr.Contrib()
			if store == nil || !h.ptr.CaughtUp() {
				continue
			}
			scopes, err := store.NativeReadyScopes(ctx)
			if err != nil {
				if ctx.Err() == nil {
					logx.Warnf("recovering native PTR jobs: %v", err)
				}
				continue
			}
			for _, scope := range scopes {
				h.queue.EnsureNativeContrib(scope)
			}
		}
	}
}

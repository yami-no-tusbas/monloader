package api

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/contrib"
	"github.com/monbooru/monloader/internal/monbooru"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/apitoken"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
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
	peer, ok := h.host.Monbooru.(delegatedBatchPeer)
	targetProvider, hasTarget := h.ptr.(interface {
		PTRBatchTarget(context.Context) (contract.PTRBatchTarget, error)
	})
	if !ok || !hasTarget {
		contract.WriteError(w, 503, errPTRUnavailable, "batch pairing or PTR account unavailable")
		return
	}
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
	target, err := targetProvider.PTRBatchTarget(r.Context())
	if err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "PTR account unavailable")
		return
	}
	if target != manifest.Target {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "confirmed destination or account differs")
		return
	}
	err = store.AcceptDelegatedBatch(r.Context(), owner, manifest)
	if errors.Is(err, ptr.ErrBatchAuthorization) {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "previously accepted scope cannot be changed")
		return
	}
	if err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "batch could not be persisted")
		return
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

// RunPTRBatches runs once per web-server lifetime. Durable intent in the
// canonical store remains the final guard even if another process is open.
func (h *Handler) RunPTRBatches(ctx context.Context) {
	sender, ok := h.ptr.(contrib.BatchSender)
	peer, hasPeer := h.host.Monbooru.(delegatedBatchPeer)
	if !ok || !hasPeer {
		return
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if store := sender.Contrib(); store != nil && sender.CaughtUp() && !sender.Provisional() {
				pass, cancel := context.WithTimeout(ctx, 45*time.Second)
				err := h.processDelegatedBatch(pass, store, sender, peer)
				cancel()
				if err != nil && !errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
					logx.Warnf("PTR delegated batch: %v", err)
				}
			}
		}
	}
}

func (h *Handler) processDelegatedBatch(ctx context.Context, store *ptr.ContribStore, sender contrib.BatchSender, peer delegatedBatchPeer) error {
	work, err := store.NextDelegatedBatchItem(ctx)
	if err != nil {
		return err
	}
	finish := func(state, diagnostic string, delay time.Duration) error {
		persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return store.FinishDelegatedBatchItem(persist, work.Member.Operation, state, diagnostic, delay)
	}
	state, err := store.RecordedBatchMapping(ctx, work.Member.Operation, work.Scope, work.Target)
	if err == nil {
		return finish(state, "", 0)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	paired := slices.ContainsFunc(h.cfg.Current().Auth.Tokens, func(token apitoken.Token) bool {
		return token.ID == work.Peer && token.Paired == contract.AppMonbooru
	})
	if !paired {
		return finish("pending", "Original MonBooru pairing unavailable", time.Minute)
	}
	delay, err := store.ContributionDelay(ctx, work.Target.Repository)
	if err != nil {
		return err
	}
	if delay > 0 {
		return finish("pending", "Waiting for PTR quota", max(delay, time.Second))
	}
	check, err := peer.RevalidatePTRBatch(ctx, work.Scope, work.Member.Operation)
	if errors.Is(err, monbooru.ErrPTRBatchUnauthorized) {
		return finish("excluded", "Confirmed operation unavailable at the paired MonBooru", 0)
	}
	if err != nil {
		return finish("pending", "Waiting for MonBooru or fresh source evidence", 15*time.Second)
	}
	if check.State == "deferred" {
		return finish("pending", "Waiting for MonBooru or fresh source evidence", time.Minute)
	}
	if check.State == "excluded" {
		return finish("excluded", "File or mapping provenance could not be revalidated", 0)
	}
	req := check.Proof
	if (check.State != "candidate" && check.State != "present") || req == nil || req.Scope != work.Scope ||
		req.Target != work.Target || !work.Member.Matches(*req) || !config.IsHexHash(req.MD5, 32) ||
		req.VerifiedAt.Before(time.Now().Add(-5*time.Minute)) || req.VerifiedAt.After(time.Now().Add(time.Minute)) {
		return finish("excluded", "Fresh proof does not match the confirmed operation", 0)
	}
	if sender.Contrib() != store {
		return nil
	}
	if err := store.RecordBatchAuthorization(ctx, *req, *req); errors.Is(err, ptr.ErrBatchAuthorization) {
		return finish("excluded", "Proof would change a previously registered authorization", 0)
	} else if err != nil {
		return err
	}
	out, err := contrib.SendBatchMapping(ctx, sender, *req, time.Duration(h.cfg.Current().PTR.CommitSleep*float64(time.Second)))
	if errors.Is(err, ptr.ErrDelegatedBatchStopped) {
		return nil
	}
	if err != nil {
		return finish("pending", "Local registry changed or is temporarily unavailable", 30*time.Second)
	}
	if out.State == "deferred" {
		return finish("pending", "Waiting for PTR quota", time.Duration(out.RetryAfter)*time.Second)
	}
	return finish(out.State, "", 0)
}

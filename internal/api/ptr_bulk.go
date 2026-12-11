package api

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/contrib"
	"github.com/monbooru/monloader/internal/gdl"
	"github.com/monbooru/monloader/internal/kwdict"
	"github.com/monbooru/monloader/internal/mapping"
	"github.com/monbooru/monloader/internal/monbooru"
	"github.com/monbooru/monloader/internal/outcome"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
)

var bulkPostID = regexp.MustCompile(`^[0-9]{1,32}$`)

func (h *Handler) verifyBulkPost(w http.ResponseWriter, r *http.Request) {
	var req contract.VerifyBooruPostRequest
	if !contract.DecodeJSON(w, r, &req, maxRequestBody) {
		return
	}
	if h.mapper == nil || req.Site == contract.SourcePTR || h.mapper.KindOf(req.Site) != mapping.KindBooru ||
		(req.PostID == "" && !config.IsHexHash(req.MD5, 32)) ||
		(req.PostID != "" && (!bulkPostID.MatchString(req.PostID) || req.MD5 != "")) {
		contract.WriteError(w, 400, errInvalidRequest, "a configured booru and numeric post ID or MD5 are required")
		return
	}
	url := h.mapper.PostURLFor(req.Site, req.PostID)
	if req.PostID == "" {
		url = h.mapper.LookupURL(req.Site, req.MD5)
	}
	if url == "" {
		contract.WriteError(w, 400, errInvalidRequest, "booru does not support this lookup")
		return
	}
	if _, missing := h.mapper.MissingCredential(req.Site); missing {
		contract.WriteError(w, 409, "post_unverified", "source credentials unavailable")
		return
	}
	reader, ok := h.runner.(interface {
		FetchPostItems(context.Context, string) ([]gdl.Item, error)
	})
	if !ok {
		contract.WriteError(w, 503, "post_unverified", "metadata reader unavailable")
		return
	}
	release, err := h.acquireBulkSite(r.Context(), req.Site)
	if err != nil {
		return
	}
	defer release()
	if h.bulkPostCoolingDown(w, r.Context(), req.Site) {
		return
	}
	items, err := reader.FetchPostItems(r.Context(), url)
	if err != nil {
		var coded *outcome.CodedError
		if errors.As(err, &coded) && coded.Code == outcome.ErrCodeRateLimited {
			// gallery-dl surfaces the rate-limit status without HTTP headers.
			// Keep a cooldown across simulations in addition to its own pacing.
			h.bulkMu.Lock()
			if h.bulkCooldown == nil {
				h.bulkCooldown = map[string]time.Time{}
			}
			until := time.Now().Add(time.Minute)
			h.bulkCooldown[req.Site] = until
			h.bulkMu.Unlock()
			if h.ptr != nil {
				if store := h.ptr.Contrib(); store != nil {
					persistCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
					if err := store.PostponeContributionSlot(persistCtx, "source:"+req.Site, until); err != nil {
						logx.Warnf("PTR metadata: saving source cooldown: %v", err)
					}
					cancel()
				}
			}
			h.bulkPostCoolingDown(w, r.Context(), req.Site)
			return
		}
		contract.WriteError(w, 502, "post_unverified", "cannot read post metadata")
		return
	}
	verified, err := verifiedBulkMetadata(req, items)
	if err != nil {
		contract.WriteError(w, 409, "post_unverified", err.Error())
		return
	}
	verified.VerifiedAt = time.Now().UTC()
	contract.WriteJSON(w, 200, verified)
}

func (h *Handler) acquireBulkSite(ctx context.Context, site string) (func(), error) {
	h.bulkMu.Lock()
	if h.bulkSiteGate == nil {
		h.bulkSiteGate = map[string]chan struct{}{}
	}
	gate := h.bulkSiteGate[site]
	if gate == nil {
		gate = make(chan struct{}, 1)
		h.bulkSiteGate[site] = gate
	}
	h.bulkMu.Unlock()
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (h *Handler) bulkPostCoolingDown(w http.ResponseWriter, ctx context.Context, site string) bool {
	h.bulkMu.Lock()
	wait := time.Until(h.bulkCooldown[site])
	if wait <= 0 {
		delete(h.bulkCooldown, site)
	}
	h.bulkMu.Unlock()
	if h.ptr != nil {
		if store := h.ptr.Contrib(); store != nil {
			durable, err := store.ContributionDelay(ctx, "source:"+site)
			if err != nil {
				contract.WriteError(w, 503, "post_unverified", "source cooldown unavailable")
				return true
			}
			wait = max(wait, durable)
		}
	}
	if wait <= 0 {
		return false
	}
	w.Header().Set("Retry-After", strconv.FormatInt(int64((wait+time.Second-1)/time.Second), 10))
	contract.WriteError(w, 429, outcome.ErrCodeRateLimited, "source rate limited the metadata request")
	return true
}

func verifiedBulkMetadata(req contract.VerifyBooruPostRequest, items []gdl.Item) (contract.VerifyBooruPostResponse, error) {
	out := contract.VerifyBooruPostResponse{PostID: req.PostID}
	seen := map[string][]contract.VerifiedBooruTag{}
	unverified := func(reason string) (contract.VerifyBooruPostResponse, error) {
		return contract.VerifyBooruPostResponse{}, errors.New(reason)
	}
	for _, item := range items {
		meta := item.Meta
		md5 := strings.ToLower(kwdict.String(meta, "md5"))
		if req.MD5 != "" && !strings.EqualFold(req.MD5, md5) {
			continue
		}
		post := kwdict.String(meta, "id")
		if _, has := meta["id"]; !has {
			post = kwdict.String(meta, "post_id")
		}
		if _, has := meta["post_id"]; has && kwdict.String(meta, "post_id") != post {
			return unverified("conflicting post identifiers")
		}
		if kwdict.String(meta, "category") != req.Site || !bulkPostID.MatchString(post) ||
			(out.PostID != "" && out.PostID != post) {
			return unverified("metadata did not uniquely identify the post")
		}
		out.PostID = post
		if !config.IsHexHash(md5, 32) {
			continue
		}
		tags := mapping.OriginalBooruTags(meta)
		if previous, ok := seen[md5]; ok {
			if !slices.Equal(previous, tags) {
				return unverified("conflicting tags for identical file digest")
			}
			continue
		}
		seen[md5] = tags
		if len(tags) != 0 {
			out.Files = append(out.Files, contract.VerifiedBooruFile{MD5: md5, Tags: tags})
		}
	}
	if len(out.Files) == 0 {
		return unverified("post has no file with a declared digest and categorized tags")
	}
	return out, nil
}

func (h *Handler) ptrBulkPreview(w http.ResponseWriter, r *http.Request) {
	if !h.ptrReady(w) {
		return
	}
	var req contract.BulkContribPreviewRequest
	if !contract.DecodeJSON(w, r, &req, maxRequestBody) {
		return
	}
	if !contrib.ValidHash(req.SHA256) || len(req.Tags) == 0 {
		contract.WriteError(w, 400, errInvalidRequest, "valid sha256 and tags required")
		return
	}
	out, err := contrib.BulkPreview(r.Context(), h.ptr, req)
	if err != nil {
		contract.WriteError(w, 409, errPTRUnavailable, "PTR mapping state could not be verified")
		return
	}
	contract.WriteJSON(w, 200, out)
}

func (h *Handler) ptrBatchTarget(w http.ResponseWriter, r *http.Request) {
	if !h.ptrReady(w) {
		return
	}
	resolver, ok := h.ptr.(interface {
		PTRBatchTarget(context.Context) (contract.PTRBatchTarget, error)
	})
	if !ok {
		contract.WriteError(w, 409, errPTRUnavailable, "PTR contribution account unavailable")
		return
	}
	target, err := resolver.PTRBatchTarget(r.Context())
	if err != nil {
		contract.WriteError(w, 409, errPTRUnavailable, "PTR contribution account unavailable")
		return
	}
	contract.WriteJSON(w, 200, target)
}

func (h *Handler) ptrSendBatchMapping(w http.ResponseWriter, r *http.Request) {
	if !h.ptrReady(w) {
		return
	}
	var req contract.PTRBatchMappingRequest
	if !contract.DecodeJSON(w, r, &req, maxRequestBody) {
		return
	}
	if !contrib.ValidHash(req.Scope) || !contrib.ValidHash(req.Operation) || !contrib.ValidHash(req.SHA256) ||
		!config.IsHexHash(req.MD5, 32) || !contrib.ValidHash(req.Target.Account) ||
		req.Spelling == "" || req.Ideal == "" || len(req.Spelling) > 1024 || len(req.Ideal) > 1024 ||
		(req.Site != "danbooru" && req.Site != "gelbooru" && req.Site != "e621") ||
		!bulkPostID.MatchString(req.PostID) || req.VerifiedAt.IsZero() {
		contract.WriteError(w, 400, errInvalidRequest, "invalid confirmed mapping or provenance")
		return
	}
	sender, ok := h.ptr.(contrib.BatchSender)
	if !ok {
		contract.WriteError(w, 409, errPTRUnavailable, "PTR batch sender unavailable")
		return
	}
	store := sender.Contrib()
	peer, hasPeer := h.host.Monbooru.(interface {
		PTRBatchAuthorization(context.Context, string, string) (contract.PTRBatchMappingRequest, error)
	})
	if !hasPeer || store == nil {
		contract.WriteError(w, 503, errPTRUnavailable, "PTR batch authorization unavailable")
		return
	}
	known, err := store.HasDelegatedBatch(r.Context(), req.Scope)
	if err != nil {
		contract.WriteError(w, 503, errPTRUnavailable, "batch authorization unavailable")
		return
	}
	if known {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "delegated batches accept no individual dispatch")
		return
	}
	confirmed, err := peer.PTRBatchAuthorization(r.Context(), req.Scope, req.Operation)
	if err == nil {
		err = store.RecordBatchAuthorization(r.Context(), req, confirmed)
	}
	if errors.Is(err, monbooru.ErrPTRBatchUnauthorized) || errors.Is(err, ptr.ErrBatchAuthorization) {
		contract.WriteError(w, 403, "ptr_batch_unauthorized", "mapping is outside its active confirmed authorization")
		return
	}
	if err != nil {
		// No PTR call or intent has occurred. Revalidation can safely retry.
		contract.WriteJSON(w, 200, contract.PTRBatchMappingResponse{State: "deferred", RetryAfter: 60})
		return
	}
	if sender.Contrib() != store {
		contract.WriteJSON(w, 200, contract.PTRBatchMappingResponse{State: "deferred", RetryAfter: 60})
		return
	}
	out, err := contrib.SendBatchMapping(r.Context(), sender, req, time.Duration(h.cfg.Current().PTR.CommitSleep*float64(time.Second)))
	if err != nil {
		contract.WriteError(w, 409, errPTRUnavailable, "PTR batch mapping could not be processed")
		return
	}
	contract.WriteJSON(w, 200, out)
}

func (h *Handler) ptrRecordedBatchMapping(w http.ResponseWriter, r *http.Request) {
	store, ok := h.contribStore(w)
	if !ok {
		return
	}
	query := r.URL.Query()
	operation, scope := r.PathValue("operation"), query.Get("scope")
	target := contract.PTRBatchTarget{Repository: query.Get("repository"), Account: query.Get("account")}
	if !contrib.ValidHash(operation) || !contrib.ValidHash(scope) || !contrib.ValidHash(target.Account) || target.Repository == "" {
		contract.WriteError(w, 400, errInvalidRequest, "invalid confirmed mapping identity")
		return
	}
	state, err := store.RecordedBatchMapping(r.Context(), operation, scope, target)
	if errors.Is(err, sql.ErrNoRows) {
		contract.WriteError(w, 404, errNotFound, "no recorded outcome for this operation")
		return
	}
	if err != nil {
		contract.WriteError(w, 409, errPTRUnavailable, "recorded outcome unavailable")
		return
	}
	contract.WriteJSON(w, 200, contract.PTRBatchMappingResponse{State: state})
}

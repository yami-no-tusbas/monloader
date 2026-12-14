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
	"github.com/monbooru/monloader/internal/outcome"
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
		(req.PostID != "" && (!bulkPostID.MatchString(req.PostID) || req.MD5 != "")) ||
		(req.MD5 != "" && !config.IsHexHash(req.MD5, 32)) {
		writeSourceMetadataError(w, http.StatusBadRequest, contract.SourceLookupUnsupported)
		return
	}
	if req.SourceURL != "" {
		site, post, conflict := h.mapper.BooruPostReference(req.SourceURL)
		if conflict || site != "" && (site != req.Site || req.PostID != "" && req.PostID != post) {
			writeSourceMetadataError(w, http.StatusConflict, contract.SourcePostConflict)
			return
		}
		if post != "" {
			req.PostID, req.MD5 = post, ""
		}
	}
	if req.PostID == "" && req.MD5 == "" {
		writeSourceMetadataError(w, http.StatusBadRequest, contract.SourcePostUnidentified)
		return
	}
	url := h.mapper.PostURLFor(req.Site, req.PostID)
	if req.PostID == "" {
		url = h.mapper.LookupURL(req.Site, req.MD5)
	}
	if url == "" {
		writeSourceMetadataError(w, http.StatusBadRequest, contract.SourceLookupUnsupported)
		return
	}
	if _, missing := h.mapper.MissingCredential(req.Site); missing {
		writeSourceMetadataError(w, http.StatusUnauthorized, contract.SourceMetadataAuth)
		return
	}
	reader, ok := h.runner.(interface {
		FetchPostItems(context.Context, string) ([]gdl.Item, error)
	})
	if !ok {
		writeSourceMetadataError(w, http.StatusServiceUnavailable, contract.SourceMetadataUnavailable)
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
		status, code := sourceMetadataFailure(err)
		if code == contract.SourceMetadataRateLimit {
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
		writeSourceMetadataError(w, status, code)
		return
	}
	verified, err := verifiedBulkMetadata(req, items)
	if err != nil {
		var failure sourceMetadataProofError
		if errors.As(err, &failure) {
			logx.Infof("PTR source metadata: status=%d reason=%s", failure.status, failure.code)
			contract.WriteError(w, failure.status, failure.code, failure.message)
		} else {
			writeSourceMetadataError(w, http.StatusBadGateway, contract.SourceMetadataIncompatible)
		}
		return
	}
	verified.VerifiedAt = time.Now().UTC()
	contract.WriteJSON(w, 200, verified)
}

func writeSourceMetadataError(w http.ResponseWriter, status int, code string) {
	logx.Infof("PTR source metadata: status=%d reason=%s", status, code)
	contract.WriteError(w, status, code, contract.SourceMetadataNote(code))
}

func sourceMetadataFailure(err error) (int, string) {
	status := gdl.MetadataHTTPStatus(err)
	switch status {
	case http.StatusUnauthorized:
		return status, contract.SourceMetadataAuth
	case http.StatusForbidden:
		return status, contract.SourceMetadataPermission
	case http.StatusNotFound, http.StatusGone:
		return status, contract.SourcePostUnavailable
	case http.StatusTooManyRequests:
		return status, contract.SourceMetadataRateLimit
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return status, contract.SourceMetadataUnavailable
	}
	if status != 0 {
		return status, contract.SourceMetadataHTTP
	}
	var coded *outcome.CodedError
	if errors.As(err, &coded) {
		switch coded.Code {
		case outcome.ErrCodeAuthRequired:
			return http.StatusUnauthorized, contract.SourceMetadataAuth
		case outcome.ErrCodeBlocked:
			return http.StatusForbidden, contract.SourceMetadataPermission
		case outcome.ErrCodeRateLimited:
			return http.StatusTooManyRequests, contract.SourceMetadataRateLimit
		case outcome.ErrCodeNetworkUnreachable:
			return http.StatusBadGateway, contract.SourceMetadataNetwork
		}
	}
	return http.StatusBadGateway, contract.SourceMetadataUnavailable
}

type sourceMetadataProofError struct {
	status        int
	code, message string
}

func (e sourceMetadataProofError) Error() string { return e.message }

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
				writeSourceMetadataError(w, http.StatusServiceUnavailable, contract.SourceMetadataUnavailable)
				return true
			}
			wait = max(wait, durable)
		}
	}
	if wait <= 0 {
		return false
	}
	w.Header().Set("Retry-After", strconv.FormatInt(int64((wait+time.Second-1)/time.Second), 10))
	writeSourceMetadataError(w, http.StatusTooManyRequests, contract.SourceMetadataRateLimit)
	return true
}

// Only the original file is evidence. Never infer a digest from a filename,
// URL, preview, or the search key. Check all declarations before filtering.
func declaredPostMD5(site string, meta map[string]any) (string, string) {
	var digest string
	fields := []map[string]any{meta}
	if file, ok := meta["file"].(map[string]any); ok {
		if site == "e621" || meta["md5"] != nil {
			fields = append(fields, file)
		}
	} else if _, exists := meta["file"]; exists && site == "e621" {
		return "", contract.SourceDigestInvalid
	}
	for _, field := range fields {
		raw, exists := field["md5"]
		if !exists {
			continue
		}
		value, ok := raw.(string)
		if !ok || !config.IsHexHash(value, 32) {
			return "", contract.SourceDigestInvalid
		}
		value = strings.ToLower(value)
		if digest != "" && digest != value {
			return "", contract.SourceDigestConflict
		}
		digest = value
	}
	if digest == "" {
		return "", contract.SourceDigestMissing
	}
	return digest, ""
}

func verifiedBulkMetadata(req contract.VerifyBooruPostRequest, items []gdl.Item) (contract.VerifyBooruPostResponse, error) {
	out := contract.VerifyBooruPostResponse{PostID: req.PostID}
	seen := map[string][]contract.VerifiedBooruTag{}
	unverified := func(reason string) (contract.VerifyBooruPostResponse, error) {
		return contract.VerifyBooruPostResponse{}, sourceMetadataProofError{
			status: http.StatusConflict, code: contract.SourceMetadataIncompatible, message: reason,
		}
	}
	for _, item := range items {
		meta := item.Meta
		md5, problem := declaredPostMD5(req.Site, meta)
		if problem != "" && problem != contract.SourceDigestMissing {
			return contract.VerifyBooruPostResponse{}, sourceMetadataProofError{status: http.StatusConflict, code: problem, message: contract.SourceMetadataNote(problem)}
		}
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
		if len(items) == 0 {
			return contract.VerifyBooruPostResponse{}, sourceMetadataProofError{
				status: http.StatusNotFound, code: contract.SourcePostUnavailable, message: contract.SourceMetadataNote(contract.SourcePostUnavailable),
			}
		}
		if req.MD5 != "" && len(seen) == 0 {
			return contract.VerifyBooruPostResponse{}, sourceMetadataProofError{
				status: http.StatusNotFound, code: contract.SourcePostUnidentified, message: contract.SourceMetadataNote(contract.SourcePostUnidentified),
			}
		}
		code := contract.SourceDigestMissing
		if len(seen) > 0 {
			code = contract.SourceCategoriesMissing
		}
		return contract.VerifyBooruPostResponse{}, sourceMetadataProofError{status: http.StatusConflict, code: code, message: contract.SourceMetadataNote(code)}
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
		switch {
		case errors.Is(err, contrib.ErrPreviewSnapshotChanged):
			contract.WriteError(w, 409, "ptr_snapshot_changed", "PTR snapshot changed during preview")
		case errors.Is(err, contrib.ErrPreviewRegistry):
			contract.WriteError(w, 409, "registry_resolution_failed", "Could not resolve contribution history")
		default:
			contract.WriteError(w, 409, "ptr_index_unavailable", "Local PTR index unavailable")
		}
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
	contract.WriteError(w, 403, "ptr_batch_unauthorized", "individual dispatch is unavailable; use the confirmed native batch")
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

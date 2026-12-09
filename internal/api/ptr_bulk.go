package api

import (
	"context"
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
	if h.bulkPostCoolingDown(w, req.Site) {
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
			h.bulkCooldown[req.Site] = time.Now().Add(time.Minute)
			h.bulkMu.Unlock()
			h.bulkPostCoolingDown(w, req.Site)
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

func (h *Handler) bulkPostCoolingDown(w http.ResponseWriter, site string) bool {
	h.bulkMu.Lock()
	wait := time.Until(h.bulkCooldown[site])
	if wait <= 0 {
		delete(h.bulkCooldown, site)
	}
	h.bulkMu.Unlock()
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

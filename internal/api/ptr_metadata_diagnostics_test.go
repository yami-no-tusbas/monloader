package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/gdl"
	"github.com/monbooru/monloader/internal/mapping"
	"github.com/monbooru/monloader/internal/outcome"
	"github.com/monbooru/monloader/internal/shared/contract"
)

type sourceMetadataFixture struct {
	gdl.Runner
	t   *testing.T
	url string
	err error
}

func (f sourceMetadataFixture) FetchPostItems(_ context.Context, raw string) ([]gdl.Item, error) {
	f.t.Helper()
	if raw != f.url {
		f.t.Fatalf("expected canonical request %q, got %q", f.url, raw)
	}
	if f.err != nil {
		return nil, f.err
	}
	item := postMetadata("42", strings.Repeat("a", 32), "square")
	item.Meta["category"] = "e621"
	return []gdl.Item{item}, nil
}

func TestVerifySourceHistoricalPostReferences(t *testing.T) {
	cfg := config.Default()
	cfg.Sites = []config.Site{{Name: "e621", Username: "synthetic", APIKey: "test"}}
	mapper, err := mapping.New(config.NewProvider(cfg), "")
	if err != nil {
		t.Fatal(err)
	}
	md5 := strings.Repeat("a", 32)
	for _, tc := range []struct {
		name, stored, source, digest, query, code string
		status                                    int
	}{
		{"stored", "42", "https://e621.net/posts/42", "", "https://e621.net/posts/42", "", 200},
		{"historical-canonical", "", "https://e621.net/posts/42", md5, "https://e621.net/posts/42", "", 200},
		{"historical-show", "", "https://e621.net/post/show/42", md5, "https://e621.net/posts/42", "", 200},
		{"contradiction", "1", "https://e621.net/posts/42", "", "", contract.SourcePostConflict, 409},
		{"contradictory-query", "42", "https://e621.net/posts/42?id=43", "", "", contract.SourcePostConflict, 409},
		{"multiple-ids", "42", "https://e621.net/posts/42?id=42&id=43", "", "", contract.SourcePostConflict, 409},
		{"wrong-site", "42", "https://danbooru.donmai.us/posts/42", "", "", contract.SourcePostConflict, 409},
		{"profile-is-not-a-post", "", "https://e621.net/users/42?id=42", "", "", contract.SourcePostUnidentified, 400},
		{"unknown-url-exact-md5", "", "https://unrecognized.invalid/posts/42", md5, mapper.LookupURL("e621", md5), "", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{mapper: mapper, runner: sourceMetadataFixture{t: t, url: tc.query}}
			body, _ := json.Marshal(contract.VerifyBooruPostRequest{Site: "e621", PostID: tc.stored, MD5: tc.digest, SourceURL: tc.source})
			w := httptest.NewRecorder()
			h.verifyBulkPost(w, httptest.NewRequest(http.MethodPost, "/api/v1/ptr/contrib/verify-post", strings.NewReader(string(body))))
			var issue contract.Error
			_ = json.Unmarshal(w.Body.Bytes(), &issue)
			if w.Code != tc.status || issue.Code != tc.code {
				t.Fatalf("unexpected response %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestVerifySourcePreservesHTTPStatusWithoutExtractorText(t *testing.T) {
	mapper, err := mapping.New(config.NewProvider(config.Default()), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status       int
		stderr, code string
	}{
		{401, "HTTP 401: authentication required", contract.SourceMetadataAuth},
		{403, "HttpError: '403 Forbidden'", contract.SourceMetadataPermission},
		{404, "HttpError: '404 Not Found'", contract.SourcePostUnavailable},
		{429, "HTTP 429: too many requests", contract.SourceMetadataRateLimit},
		{500, "HTTP 500: upstream error", contract.SourceMetadataHTTP},
		{503, "HTTP 503: service unavailable", contract.SourceMetadataUnavailable},
	} {
		t.Run(tc.code, func(t *testing.T) {
			err := &outcome.CodedError{Code: outcome.ErrCodeDownloadFailed, Msg: tc.stderr + " https://example.invalid/?token=test-secret"}
			h := &Handler{mapper: mapper, runner: sourceMetadataFixture{t: t, url: "https://danbooru.donmai.us/posts/42", err: err}}
			w := httptest.NewRecorder()
			h.verifyBulkPost(w, httptest.NewRequest(http.MethodPost, "/api/v1/ptr/contrib/verify-post",
				strings.NewReader(`{"site":"danbooru","post_id":"42"}`)))
			var issue contract.Error
			_ = json.Unmarshal(w.Body.Bytes(), &issue)
			if w.Code != tc.status || issue.Code != tc.code || strings.Contains(w.Body.String(), "test-secret") {
				t.Fatalf("unexpected response %d %s", w.Code, w.Body)
			}
		})
	}
}

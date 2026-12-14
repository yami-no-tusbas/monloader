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
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func postMetadata(id, hash, tag string) gdl.Item {
	return gdl.Item{Meta: map[string]any{"category": "danbooru", "id": json.Number(id), "md5": hash,
		"tags_general": []any{tag, "do*not*fold"}, "tags": "not_attested"}}
}

func TestBulkMetadataFileIdentityAndAmbiguity(t *testing.T) {
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	first, second := postMetadata("1", a, "red_hair"), postMetadata("1", b, "blue_hair")
	req := contract.VerifyBooruPostRequest{Site: "danbooru", PostID: "1"}
	got, err := verifiedBulkMetadata(req, []gdl.Item{first, second})
	if err != nil || got.PostID != "1" || len(got.Files) != 2 ||
		got.Files[0].MD5 != a || got.Files[1].MD5 != b ||
		len(got.Files[0].Tags) != 1 || got.Files[0].Tags[0].Name != "red_hair" {
		t.Fatalf("per-file metadata: %+v, %v", got, err)
	}
	conflictingID := postMetadata("1", a, "red_hair")
	conflictingID.Meta["post_id"] = "2"
	for _, items := range [][]gdl.Item{
		{first, postMetadata("2", b, "red_hair")},
		{first, postMetadata("1", a, "conflict")},
		{conflictingID},
		{postMetadata("1", "", "unverified")},
	} {
		if _, err := verifiedBulkMetadata(req, items); err == nil {
			t.Errorf("accepted ambiguous or insufficient metadata: %v", items)
		}
	}
	req = contract.VerifyBooruPostRequest{Site: "danbooru", MD5: b}
	got, err = verifiedBulkMetadata(req, []gdl.Item{postMetadata("22", a, "irrelevant"), second})
	if err != nil || got.PostID != "1" || len(got.Files) != 1 || got.Files[0].MD5 != b {
		t.Fatalf("exact digest search: %+v, %v", got, err)
	}
	if _, err := verifiedBulkMetadata(req, []gdl.Item{second, postMetadata("2", b, "same")}); err == nil {
		t.Fatal("search accepted two matching posts")
	}
}

type bulkMetadataRunner struct {
	gdl.Runner // A download call would panic and fail the test.
	t          *testing.T
	url        string
	err        error
}

func (f bulkMetadataRunner) FetchPostItems(_ context.Context, url string) ([]gdl.Item, error) {
	f.t.Helper()
	if url != f.url {
		f.t.Fatalf("URL %q, want %q", url, f.url)
	}
	return []gdl.Item{postMetadata("1", strings.Repeat("a", 32), "red_hair")}, f.err
}

func TestBulkVerifyPostReadsOnlyMetadata(t *testing.T) {
	mapper, err := mapping.New(config.NewProvider(config.Default()), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body, url string
		status    int
		err       error
	}{
		{`{"site":"danbooru","post_id":"1"}`, "https://danbooru.donmai.us/posts/1", 200, nil},
		{`{"site":"danbooru","md5":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, "https://danbooru.donmai.us/posts?tags=md5:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 200, nil},
		{`{"site":"danbooru","post_id":"1"}`, "https://danbooru.donmai.us/posts/1", 429, &outcome.CodedError{Code: outcome.ErrCodeRateLimited}},
	} {
		h := &Handler{runner: bulkMetadataRunner{t: t, url: tc.url, err: tc.err}, mapper: mapper}
		rec := httptest.NewRecorder()
		h.verifyBulkPost(rec, httptest.NewRequest(http.MethodPost, "/api/v1/ptr/contrib/verify-post", strings.NewReader(tc.body)))
		if rec.Code != tc.status {
			t.Fatalf("metadata route: %d %s", rec.Code, rec.Body)
		}
		if rec.Code == http.StatusTooManyRequests && rec.Header().Get("Retry-After") == "" {
			t.Fatal("missing cooldown")
		}
	}
}

func TestBulkMetadataCooldownSurvivesAPIReopen(t *testing.T) {
	dir := t.TempDir()
	mapper, err := mapping.New(config.NewProvider(config.Default()), "")
	if err != nil {
		t.Fatal(err)
	}
	open := func(runner bulkMetadataRunner) (*Handler, *ptr.ContribStore) {
		t.Helper()
		store, err := ptr.OpenContribStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		return &Handler{ptr: &stubPTR{contrib: store}, runner: runner, mapper: mapper}, store
	}
	verify := func(h *Handler) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.verifyBulkPost(rec, httptest.NewRequest(http.MethodPost, "/api/v1/ptr/contrib/verify-post",
			strings.NewReader(`{"site":"danbooru","post_id":"1"}`)))
		if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
			t.Fatalf("missing source cooldown: %d, %s", rec.Code, rec.Body.String())
		}
	}
	h, store := open(bulkMetadataRunner{t: t, url: "https://danbooru.donmai.us/posts/1",
		err: &outcome.CodedError{Code: outcome.ErrCodeRateLimited}})
	verify(h)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// Any metadata call now will fail the empty URL expectation.
	h, store = open(bulkMetadataRunner{t: t})
	defer store.Close()
	verify(h)
}

func TestNative08DeclaredMD5(t *testing.T) {
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	for _, c := range []struct {
		site         string
		flat, nested any
		tags         bool
		problem      string
	}{
		{"e621", nil, a, true, ""}, {"e621", a, nil, true, ""}, {"gelbooru", a, nil, true, ""},
		{"e621", strings.ToUpper(a), a, true, ""}, {"e621", a, b, true, contract.SourceDigestConflict},
		{"e621", nil, nil, true, contract.SourceDigestMissing}, {"e621", a, 42, true, contract.SourceDigestInvalid},
		{"e621", "xyz", a, true, contract.SourceDigestInvalid}, {"e621", nil, a, false, contract.SourceCategoriesMissing},
		{"gelbooru", nil, a, true, contract.SourceDigestMissing},
	} {
		meta := map[string]any{"category": c.site, "id": "42", "filename": a, "tags": "cloud"}
		if c.flat != nil {
			meta["md5"] = c.flat
		}
		if c.nested != nil {
			meta["file"] = map[string]any{"md5": c.nested}
		}
		if c.tags {
			meta["tags_general"] = []any{"cloud"}
		}
		for _, key := range []string{"", a} {
			req := contract.VerifyBooruPostRequest{Site: c.site, MD5: key}
			if key == "" {
				req.PostID = "42"
			}
			out, err := verifiedBulkMetadata(req, []gdl.Item{{Meta: meta}})
			problem := c.problem
			if key != "" && problem == contract.SourceDigestMissing {
				problem = contract.SourcePostUnidentified
			}
			if problem == "" {
				if err != nil || len(out.Files) != 1 || out.Files[0].MD5 != a || out.PostID != "42" {
					t.Fatal(c, out, err)
				}
			} else if p, ok := err.(sourceMetadataProofError); !ok || p.code != problem {
				t.Fatal(c, key, err)
			}
		}
	}
}

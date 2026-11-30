package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/gdl"
	"github.com/monbooru/monloader/internal/mapping"
	"github.com/monbooru/monloader/internal/shared/apitoken"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/sitestate"
)

func TestBlacklistAPI(t *testing.T) {
	cfg := testCfg("")
	cfg.Auth.Tokens = append(cfg.Auth.Tokens, apitoken.Token{
		ID: "reader", TokenHash: apitoken.Hash("read-only"), Scopes: []string{config.ScopeRead},
	})
	cfg.Tags.Blacklist = []string{"# keep this comment", "existing", "multiple rating:e", "wild_*"}
	cfg.Sites = []config.Site{
		{Name: "danbooru", Gallery: "keep this setting"},
		{Name: "e621", Blacklist: []string{"unrelated"}},
		{Name: "gelbooru", Gallery: "keep this too"},
		{Name: config.SitePTR, Blacklist: []string{"ptr_only"}},
	}
	path := filepath.Join(t.TempDir(), "monloader.toml")
	if err := config.Save(cfg, path); err != nil {
		t.Fatal(err)
	}
	provider := config.NewProvider(cfg)
	provider.Persist(path, "")
	mapper, err := mapping.New(provider, "")
	if err != nil {
		t.Fatal(err)
	}
	tracker := sitestate.New()
	reached := time.Now().UTC().Truncate(time.Second)
	tracker.Reached("gelbooru", reached)
	handlers := PairHandlers{Request: http.NotFound, Status: http.NotFound, Teardown: http.NotFound}
	h := New(nil, nil, mapper, provider, gdl.NewCatalog("", "", false, nil, nil), "", tracker, nil, Host{Pair: handlers})
	mux := http.NewServeMux()
	h.Mount(mux)
	call := func(method, query, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/api/v1/blacklist"+query, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Content-Type", "application/json")
		out := httptest.NewRecorder()
		mux.ServeHTTP(out, req)
		return out
	}
	add := func(tag string, global bool, sites ...string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(contract.BlacklistAddRequest{Tag: tag, Global: global, Sites: sites})
		return call(http.MethodPost, "", apiTestToken, string(body))
	}
	options := func(tag string) contract.BlacklistOptions {
		t.Helper()
		w := call(http.MethodGet, "?tag="+url.QueryEscape(tag), "read-only", "")
		var result contract.BlacklistOptions
		if err := json.Unmarshal(w.Body.Bytes(), &result); w.Code != 200 || err != nil {
			t.Fatalf("options status %d: %s", w.Code, w.Body)
		}
		return result
	}

	if w := call(http.MethodGet, "?tag=existing", "", ""); w.Code != 401 {
		t.Fatalf("anonymous read = %d", w.Code)
	}
	body := `{"tag":"cannot_add","global":true}`
	if w := call(http.MethodPost, "", "", body); w.Code != 401 {
		t.Fatalf("anonymous write = %d", w.Code)
	}
	if w := call(http.MethodPost, "", "read-only", body); w.Code != 403 {
		t.Fatalf("read token write = %d", w.Code)
	}

	first := options("EXISTING")
	if !first.GlobalPresent || len(first.Sites) != 3 || first.Sites[0].ID != "gelbooru" ||
		first.Sites[0].LastReached == nil || !first.Sites[0].LastReached.Equal(reached) {
		t.Fatalf("options = %+v", first)
	}
	for _, tag := range []string{"", "a b", "a\nb", "#x", "*_x", "-x", "rating:e", "namespace:x"} {
		if w := add(tag, true); w.Code != 400 {
			t.Errorf("invalid tag %q = %d", tag, w.Code)
		}
	}
	for _, site := range []string{"missing", "ptr", "global", "aibooru"} {
		if w := add("must_not_write", true, "gelbooru", site); w.Code != 400 {
			t.Errorf("invalid site %q = %d", site, w.Code)
		}
	}
	if mapping.HasBlacklistTag(provider.Current().Tags.Blacklist, "must_not_write") ||
		mapping.HasBlacklistTag(provider.Current().FindSite("gelbooru").Blacklist, "must_not_write") {
		t.Fatal("invalid multisite request was partially applied")
	}

	for _, tc := range []struct {
		tag     string
		global  bool
		sites   []string
		added   []string
		present []string
	}{
		{"EXISTING", true, nil, nil, []string{"global"}},
		{"new_global", true, nil, []string{"global"}, nil},
		{"blue_(cosplay)", false, []string{"gelbooru"}, []string{"gelbooru"}, nil},
		{"BLUE_(COSPLAY)", false, []string{"gelbooru"}, nil, []string{"gelbooru"}},
		{"character:explicit_name", false, []string{"danbooru", "e621", "e621"}, []string{"danbooru", "e621"}, nil},
	} {
		w := add(tc.tag, tc.global, tc.sites...)
		var response contract.BlacklistAddResult
		if err := json.Unmarshal(w.Body.Bytes(), &response); w.Code != 200 || err != nil ||
			!slices.Equal(response.Added, tc.added) || !slices.Equal(response.Present, tc.present) {
			t.Errorf("%s response = %d %s", tc.tag, w.Code, w.Body)
		}
	}
	if found := options("blue_(cosplay)"); found.GlobalPresent || !found.Sites[0].Present || found.Sites[0].RuleCount != 1 {
		t.Fatalf("site membership = %+v", found)
	}
	for _, site := range []string{"gelbooru", "danbooru"} {
		_, hit := mapper.Blacklisted(map[string]any{
			"category": site, "tags_general": []any{"blue_(cosplay)"},
		})
		if hit != (site == "gelbooru") {
			t.Errorf("%s blacklist match = %t", site, hit)
		}
	}

	var work sync.WaitGroup
	for i := range 10 {
		work.Go(func() {
			for _, tag := range []string{"shared", fmt.Sprintf("concurrent_%d", i)} {
				if w := add(tag, false, "gelbooru"); w.Code != 200 {
					t.Errorf("concurrent add = %d %s", w.Code, w.Body)
				}
			}
		})
	}
	work.Wait()
	saved, err := config.LoadFromFileIn(path, "")
	if err != nil {
		t.Fatal(err)
	}
	rules := saved.FindSite("gelbooru").Blacklist
	if len(rules) != 12 || !slices.Contains(rules, "blue_(cosplay)") || !slices.Contains(rules, "shared") {
		t.Errorf("saved gelbooru blacklist = %q", rules)
	}
	if !slices.Equal(saved.Tags.Blacklist, append(cfg.Tags.Blacklist, "new_global")) ||
		saved.FindSite("gelbooru").Gallery != "keep this too" ||
		!slices.Equal(saved.FindSite(config.SitePTR).Blacklist, []string{"ptr_only"}) {
		t.Fatal("unrelated configuration changed")
	}
	for _, want := range []string{"unrelated", "character:explicit_name"} {
		if !slices.Contains(saved.FindSite("e621").Blacklist, want) {
			t.Errorf("saved e621 blacklist missing %s", want)
		}
	}
}

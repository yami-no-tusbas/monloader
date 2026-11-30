package api

import (
	"cmp"
	"errors"
	"net/http"
	"slices"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/mapping"
	"github.com/monbooru/monloader/internal/shared/contract"
)

const maxBlacklistSites = 256

var errBlacklistSite = errors.New("select only sites configured for downloads in MonLoader")
var errBlacklistUnchanged = errors.New("all selected lists already contain the tag")

func (h *Handler) blacklistSites(cfg *config.Config) []string {
	names := h.mapper.ConfiguredDownloadSites(cfg)
	return slices.DeleteFunc(names, func(name string) bool {
		// Unknown profiles and extractors cannot be used as download targets.
		_, profile := h.mapper.Lookup(name)
		_, extractor := h.catalog.Supported()[name]
		return !profile && !extractor
	})
}

func (h *Handler) blacklistOptions(w http.ResponseWriter, r *http.Request) {
	tag, err := mapping.LiteralBlacklistTag(r.URL.Query().Get("tag"))
	if err != nil {
		contract.WriteError(w, http.StatusBadRequest, errInvalidRequest, err.Error())
		return
	}
	cfg := h.cfg.Current()
	out := contract.BlacklistOptions{
		GlobalPresent: mapping.HasBlacklistTag(cfg.Tags.Blacklist, tag),
		Sites:         []contract.BlacklistSite{},
	}
	watches := map[string]int{}
	if h.queue != nil {
		for _, watch := range h.queue.Watches() {
			if watch.IntervalHours > 0 {
				watches[watch.Last.Site]++
			}
		}
	}
	for _, name := range h.blacklistSites(cfg) {
		row := contract.BlacklistSite{
			ID: name, Name: cmp.Or(h.catalog.Supported()[name].Name, name),
			ActiveWatches: watches[name],
		}
		if h.siteState != nil {
			if reached := h.siteState.LastReached(name); !reached.IsZero() {
				row.LastReached = &reached
			}
		}
		if site := cfg.FindSite(name); site != nil {
			row.RuleCount = len(mapping.BlacklistRuleLines(site.Blacklist))
			row.Present = mapping.HasBlacklistTag(site.Blacklist, tag)
		}
		out.Sites = append(out.Sites, row)
	}
	slices.SortStableFunc(out.Sites, func(a, b contract.BlacklistSite) int {
		if a.LastReached != nil && b.LastReached != nil {
			return b.LastReached.Compare(*a.LastReached)
		}
		if a.LastReached != nil {
			return -1
		}
		if b.LastReached != nil {
			return 1
		}
		return cmp.Compare(b.ActiveWatches, a.ActiveWatches)
	})
	w.Header().Set("Cache-Control", "no-store")
	contract.WriteJSON(w, http.StatusOK, out)
}

func (h *Handler) addBlacklistTag(w http.ResponseWriter, r *http.Request) {
	var req contract.BlacklistAddRequest
	if !contract.DecodeJSON(w, r, &req, 16<<10) {
		return
	}
	tag, err := mapping.LiteralBlacklistTag(req.Tag)
	if err != nil {
		contract.WriteError(w, http.StatusBadRequest, errInvalidRequest, err.Error())
		return
	}
	if len(req.Sites) > maxBlacklistSites || !req.Global && len(req.Sites) == 0 {
		contract.WriteError(w, http.StatusBadRequest, errInvalidRequest, "select at least one blacklist and at most 256 sites")
		return
	}
	req.Sites = slices.Compact(slices.Sorted(slices.Values(req.Sites)))

	// Update runs first against the live config and then against the file
	// layer. Report only the live pass, after the file has been saved.
	out := contract.BlacklistAddResult{Added: []string{}, Present: []string{}}
	live := true
	err = h.cfg.Update(func(cfg *config.Config) error {
		allowed := h.blacklistSites(cfg)
		for _, site := range req.Sites {
			if !slices.Contains(allowed, site) {
				return errBlacklistSite
			}
		}
		changed := false
		add := func(name string, lines *[]string) {
			present := mapping.HasBlacklistTag(*lines, tag)
			if live {
				if present {
					out.Present = append(out.Present, name)
				} else {
					out.Added = append(out.Added, name)
				}
			}
			if !present {
				*lines = append(*lines, tag)
				changed = true
			}
		}
		if req.Global {
			add(contract.ListGlobal, &cfg.Tags.Blacklist)
		}
		for _, name := range req.Sites {
			site := cfg.FindSite(name)
			if site == nil {
				cfg.Sites = append(cfg.Sites, config.Site{Name: name})
				site = &cfg.Sites[len(cfg.Sites)-1]
			}
			add(name, &site.Blacklist)
		}
		if live && !changed {
			return errBlacklistUnchanged
		}
		live = false
		return nil
	})
	switch {
	case errors.Is(err, errBlacklistSite):
		contract.WriteError(w, http.StatusBadRequest, errInvalidRequest, err.Error())
	case err != nil && !errors.Is(err, errBlacklistUnchanged):
		contract.WriteError(w, http.StatusInternalServerError, errInternal, "could not save the blacklist")
	default:
		contract.WriteJSON(w, http.StatusOK, out)
	}
}

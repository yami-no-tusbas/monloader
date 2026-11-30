package mapping

import (
	"maps"
	"slices"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/shared/contract"
)

// ConfiguredDownloadSites is the set used by Settings > Sites and the
// download blacklist. PTR and lookup services have separate controls.
func (m *Mapper) ConfiguredDownloadSites(cfg *config.Config) []string {
	names := map[string]bool{}
	for _, site := range cfg.Sites {
		if site.HasUserData() {
			names[site.Name] = true
		}
	}
	for _, name := range m.CustomCategories() {
		names[name] = true
	}
	delete(names, "")
	delete(names, config.SitePTR)
	delete(names, contract.ListGlobal)
	return slices.DeleteFunc(slices.Sorted(maps.Keys(names)), func(name string) bool {
		profile, ok := m.Lookup(name)
		return ok && profile.Kind == contract.KindLookup
	})
}

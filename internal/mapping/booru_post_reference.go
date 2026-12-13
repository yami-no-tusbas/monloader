package mapping

import (
	"net/url"
	"regexp"
	"strings"
)

var booruPostPath = regexp.MustCompile(`^/(posts?|post/(show|view))/[0-9]+/?$`)

// BooruPostReference narrows the native similarity URL resolver to known
// post forms. A file host, user profile or search URL cannot identify a post.
func (m *Mapper) BooruPostReference(raw string) (site, id string, conflict bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.Host == "" {
		return "", "", false
	}
	site = m.view().hostSite[normalizeHost(u.Host)]
	if site == "" || m.KindOf(site) != KindBooru {
		return "", "", false
	}
	profile := m.view().profiles[site]
	query := u.Query()
	if booruPostPath.MatchString(u.Path) {
		id = postIDFromPath(u.Path, profile.PostURL)
		if ids := query["id"]; len(ids) != 0 && (len(ids) != 1 || ids[0] != id) {
			return site, "", true
		}
	} else if u.Path == "/index.php" && query.Get("page") == "post" && query.Get("s") == "view" {
		template, err := url.Parse(profile.PostURL)
		if err != nil || template.Path != "/index.php" {
			return "", "", false
		}
		ids := query["id"]
		if len(ids) > 1 {
			return site, "", true
		}
		id = query.Get("id")
	}
	if id == "" || len(id) > 32 || !allDigits(id) {
		return "", "", false
	}
	resolvedSite, _, ok := m.CanonicalPostURL(raw)
	if !ok || resolvedSite != site {
		return "", "", false
	}
	return site, id, false
}

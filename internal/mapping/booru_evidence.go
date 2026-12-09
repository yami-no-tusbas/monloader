package mapping

import (
	"cmp"
	"slices"
	"strings"
	"unicode"

	"github.com/monbooru/monloader/internal/shared/contract"
)

// OriginalBooruTags keeps only the extractor's categorized fields and uses
// the built-in category mapping. Site overrides and tag rules are bypassed.
func OriginalBooruTags(meta map[string]any) []contract.VerifiedBooruTag {
	var out []contract.VerifiedBooruTag
	for _, suffix := range tagSuffixes(meta) {
		category, known := baseCategories[suffix]
		if !known && slices.Contains(contract.BuiltinCategories, suffix) {
			category = suffix
		}
		if category == "" || category == "rating" || extraTagSuffixes[suffix] {
			continue
		}
		for _, raw := range parseTagField(meta["tags_"+suffix]) {
			// Keep format folding but discard spellings that would lose characters.
			if strings.ContainsAny(raw, `"*`) || strings.ContainsFunc(raw, func(r rune) bool {
				return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Co)
			}) {
				continue
			}
			name := normalizeName(raw)
			if name != "" && !strings.HasPrefix(raw, "_") && !strings.HasSuffix(raw, "_") {
				out = append(out, contract.VerifiedBooruTag{Category: category, Name: name})
			}
		}
	}
	slices.SortFunc(out, func(a, b contract.VerifiedBooruTag) int {
		return cmp.Or(cmp.Compare(a.Category, b.Category), cmp.Compare(a.Name, b.Name))
	})
	return slices.Compact(out)
}

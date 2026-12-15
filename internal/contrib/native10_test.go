package contrib

import (
	"errors"
	"github.com/monbooru/monloader/internal/ptr"
	"strings"
	"testing"
)

type snapshot10 struct {
	bulkTestService
	found, fail, partial bool
}

func (s snapshot10) CaughtUp() bool { return !s.partial }
func (s snapshot10) IndexedSpelling(string) (bool, error) {
	if s.fail {
		return false, errors.New("fixture")
	}
	return s.found, nil
}
func TestNative10Snapshot(t *testing.T) {
	for _, x := range []struct {
		found, fail, partial bool
		due                  int64
		want                 string
	}{
		{false, false, false, 0, "ptr_spelling_not_indexed"}, {true, false, false, 0, "ptr_ideal_missing"},
		{false, true, false, 0, "ptr_lookup_unavailable"}, {false, false, true, 0, "ptr_snapshot_incomplete"},
		{false, false, false, 1, "ptr_snapshot_possibly_stale"},
	} {
		svc := snapshot10{bulkTestService: bulkTestService{status: ptr.Status{NextUpdateDue: x.due}}, found: x.found, fail: x.fail, partial: x.partial}
		result, err := Preview(svc, strings.Repeat("a", 64), []string{"oak", "gender:oak", "dislike:oak"}, nil)
		if err != nil || len(result.ToAdd) != 3 {
			t.Fatal(err, result)
		}
		row := result.ToAdd[0]
		if row.DiagnosticCode != x.want || row.Status != "new" || !row.UnknownTag || row.PTR != "oak" {
			t.Fatal(x, row)
		}
		for _, other := range result.ToAdd[1:] {
			if other.DiagnosticCode != "ptr_category_unmapped" || other.Status != "ineligible" {
				t.Fatal(other)
			}
		}
	}
}

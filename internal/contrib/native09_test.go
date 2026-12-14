package contrib

import (
	"bytes"
	"errors"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
	"strings"
	"testing"
)

type sim09 struct {
	bulkTestService
	filter *ptr.TagFilter
	fault  bool
}

func (s sim09) TagFilterCached() *ptr.TagFilter { return s.filter }
func (s sim09) IdealTag(tag string) (string, bool, error) {
	if s.fault {
		return "", false, errors.New("simulated index failure")
	}
	return s.bulkTestService.IdealTag(tag)
}
func TestNative09Decisions(t *testing.T) {
	store, e := ptr.OpenContribStore(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	s := sim09{bulkTestService: bulkTestService{store: store, ideals: map[string]string{"cloud": "cloud", "tree": "tree", "oak": "tree", "sky_blue": "sky_blue", "species:pine": "species:pine"}, displayed: map[string]bool{"cloud": true}}}
	hash := strings.Repeat("a", 64)
	for _, x := range []struct {
		name, want string
		unknown    bool
		rules      map[string]int
	}{
		{"dislike:sky", "ineligible", false, nil}, {"clothes:sky", "ineligible", false, nil}, {"gender:sky", "ineligible", false, nil}, {"year:2000", "ineligible", false, nil}, {"Bad", "ineligible", false, nil},
		{"cloud", "present", false, nil}, {"tree", "candidate", false, nil}, {"oak", "candidate", false, nil}, {"sky_blue", "unknown", true, nil}, {"mist", "unknown", true, nil},
		{"tree", "filtered", false, map[string]int{"": 1}}, {"tree", "filtered", false, map[string]int{"tree": 1}},
		{"species:pine", "filtered", false, map[string]int{":": 1}}, {"species:pine", "filtered", false, map[string]int{"species:": 1}}, {"species:pine", "candidate", false, map[string]int{"species:pine": 0, "species:": 1}},
	} {
		s.filter = ptr.NewTagFilter(x.rules)
		tags := []string{x.name}
		p, e := Preview(s, hash, tags, nil)
		if e != nil {
			t.Fatal(e)
		}
		v, e := BulkPreview(t.Context(), s, contract.BulkContribPreviewRequest{SHA256: hash, Tags: tags})
		if e != nil {
			t.Fatal(e)
		}
		t.Logf("%s rules=%v manual=%+v bulk=%+v", x.name, x.rules, p.ToAdd, v.Mappings)
		if p.ToAdd[0].DiagnosticCode == "" || p.ToAdd[0].DiagnosticCode != v.Mappings[0].DiagnosticCode {
			t.Fatal(p.ToAdd, v.Mappings)
		}
		if p.ToAdd[0].UnknownTag != x.unknown || v.Mappings[0].State != x.want {
			t.Fatal(x)
		}
	}
	s.filter = nil
	s.fault = true
	_, a := Preview(s, hash, []string{"tree"}, nil)
	_, b := BulkPreview(t.Context(), s, contract.BulkContribPreviewRequest{SHA256: hash, Tags: []string{"tree"}})
	if a == nil || b == nil {
		t.Fatal(a, b)
	}
	t.Log("index errors", a, b)
	for _, state := range []string{"ineligible", "unknown", "sent", "queued"} {
		m, e := bulkBlocked([]ptr.BulkAddState{{Tag: "tree", State: "ineligible"}, {Tag: "oak", State: state}}, s.bulkTestService.IdealTag)
		if e != nil || m["tree"] != state {
			t.Fatal(e, m)
		}
		t.Log("canonical priority", m)
	}
}
func TestNative09Register(t *testing.T) {
	store, e := ptr.OpenContribStore(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	s := bulkTestService{store: store, ideals: map[string]string{"oak": "tree", "tree": "tree"}}
	id, _, e := store.Stage(ptr.ContribItem{Kind: ptr.ContribMappingAdd, Tag: "oak", Hash: bytes.Repeat([]byte{0xaa}, 32)})
	if e != nil {
		t.Fatal(e)
	}
	items, e := store.ClaimIDs([]int64{id})
	if e != nil {
		t.Fatal(e)
	}
	logID, e := store.Complete(items[0])
	if e != nil {
		t.Fatal(e)
	}
	s.status.CoveredThrough = 1 << 40
	for _, outcome := range []string{ptr.OutcomeNotTaken, ptr.OutcomeRescinded} {
		if e = store.SetOutcome(logID, outcome); e != nil {
			t.Fatal(e)
		}
		req := contract.BulkContribPreviewRequest{SHA256: strings.Repeat("a", 64), Tags: []string{"tree", "oak"}}
		manual, e := Preview(s, req.SHA256, req.Tags, nil)
		if e != nil {
			t.Fatal(e)
		}
		batch, e := BulkPreview(t.Context(), s, req)
		if e != nil {
			t.Fatal(e)
		}
		t.Log(outcome, manual.ToAdd, batch.Mappings)
		if batch.Mappings[0].DiagnosticCode != "prior_"+outcome {
			t.Fatal(batch.Mappings)
		}
		if batch.Mappings[0].State != "ineligible" || batch.Mappings[1].State != "ineligible" {
			t.Fail()
		}
	}
}

func TestNative09FilterCodes(t *testing.T) {
	for _, x := range []struct{ tag, rule, code string }{
		{"tree", "tree", "ptr_filter_exact"}, {"tree", "", "ptr_filter_bare"},
		{"species:pine", ":", "ptr_filter_namespaced"}, {"species:pine", "species:", "ptr_filter_namespace"},
		{"gender:sky", "", "ptr_category_unmapped"}, {"year:2000", "", "ptr_namespace_denied"}, {"Bad", "", "ptr_spelling_unstable"},
	} {
		entry := prepareAddition(x.tag, ptr.NewTagFilter(map[string]int{x.rule: 1}))
		if entry.DiagnosticCode != x.code {
			t.Fatal(x, entry)
		}
	}
}

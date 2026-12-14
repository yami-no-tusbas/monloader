package pipeline

import (
	"github.com/monbooru/monloader/internal/shared/contract"
	"testing"
)

func TestNative09HistoricalSpelling(t *testing.T) {
	for _, x := range []struct {
		tag, spelling string
		ok            bool
	}{{"azure", "sky", false}, {"azure", "azure", true}, {"blue_sky", "blue sky", true}, {"dislike:sky", "sky", false}, {"gender:sky", "sky", false}} {
		if nativeSpellingMatches(contract.PTRBatchMember{LocalTag: x.tag, Spelling: x.spelling}) != x.ok {
			t.Fatal(x)
		}
	}
}

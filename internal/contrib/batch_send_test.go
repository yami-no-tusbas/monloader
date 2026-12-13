package contrib

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func TestBatchSendDistinguishesReceiptRefusalPresenceAndLostReply(t *testing.T) {
	for _, tc := range []struct {
		name    string
		state   string
		resolve bool
	}{
		{"acknowledged", ptr.BatchAccepted, true},
		{"refused", ptr.BatchRejected, true},
		{"present", ptr.BatchPresent, true},
		{"lost_reply", ptr.BatchUnknown, false},
		{"throttled", ptr.BatchUnknown, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := tc.state
			ctx := context.Background()
			store, err := ptr.OpenContribStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			verified := time.Now().UTC()
			target := contract.PTRBatchTarget{Repository: "http://127.0.0.1:1", Account: "account"}
			evidence := &contract.PTRSourceEvidence{MD5: strings.Repeat("b", 32), VerifiedAt: verified,
				Original: contract.VerifiedBooruTag{Category: "general", Name: "square"}}
			m := contract.PTRBatchMember{Operation: "member", ImageID: 1, SHA256: strings.Repeat("a", 64), LocalTag: "square",
				Site: "gelbooru", PostID: "1", Spelling: "square", Ideal: "square", Evidence: evidence}
			req := contract.PTRBatchMappingRequest{Operation: m.Operation, Scope: "scope", Target: target, SHA256: m.SHA256,
				MD5: evidence.MD5, Spelling: m.Spelling, Ideal: m.Ideal, Site: m.Site, PostID: m.PostID, VerifiedAt: verified}
			manifest := contract.PTRBatchManifest{Version: 2, Scope: req.Scope, JobID: 1, ConfirmedAt: verified.Unix(),
				Target: target, Members: []contract.PTRBatchMember{m}}
			if err := store.AcceptDelegatedBatch(ctx, "pair", manifest); err != nil {
				t.Fatal(err)
			}
			if err := store.StampNativeAcceptance(ctx, manifest.Scope); err != nil {
				t.Fatal(err)
			}
			revision, err := store.Revision(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if state == ptr.BatchPresent {
				if err := store.RecordBatchPresence(ctx, revision, req); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := store.BeginNativeBlock(ctx, revision, "block", []contract.PTRBatchMappingRequest{req}); err != nil {
					t.Fatal(err)
				}
				if tc.resolve {
					if err := store.ResolveBatchMapping(ctx, m.Operation, state, "test outcome"); err != nil {
						t.Fatal(err)
					}
				}
			}
			if got, err := store.RecordedBatchMapping(ctx, m.Operation, req.Scope, target); err != nil || got != state {
				t.Fatalf("got %s, err=%v", got, err)
			}
			scopes, err := store.NativeReadyScopes(ctx)
			if err != nil || len(scopes) != 0 {
				t.Fatalf("settled or ambiguous operation scheduled %+v, %v", scopes, err)
			}
			if state == ptr.BatchUnknown && ptr.CertainContribRejection(errors.New("lost acknowledgement")) {
				t.Fatal("transport error classified as refusal")
			}
		})
	}
}

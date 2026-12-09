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

type testBatchSender struct {
	bulkTestService
	send func(context.Context, *ptr.C2SUpdate) error
}

func (s testBatchSender) PrepareBatchSender(context.Context, contract.PTRBatchTarget) (*ptr.TagFilter, func(context.Context, *ptr.C2SUpdate) error, error) {
	return nil, s.send, nil
}

func TestBatchSendDistinguishesReceiptRefusalPresenceAndLostReply(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		reply      error
	}{
		{"acknowledged", ptr.BatchAccepted, nil},
		{"refused", ptr.BatchRejected, &ptr.ServerError{Status: 403, ExceptionType: "InsufficientCredentialsException"}},
		{"lost reply", ptr.BatchUnknown, errors.New("connection closed after accepting the update")},
		{"throttled", ptr.BatchUnknown, &ptr.ServerError{Status: 429, RetryAfter: time.Minute}},
		{"present", "present", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			open := func() *ptr.ContribStore {
				t.Helper()
				store, err := ptr.OpenContribStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				return store
			}
			store := open()
			req := contract.PTRBatchMappingRequest{Operation: "attempt", Scope: "confirmed scope", SHA256: strings.Repeat("a", 64),
				MD5: strings.Repeat("b", 32), Spelling: "red hair", Ideal: "red hair", VerifiedAt: time.Now(),
				Site: "danbooru", PostID: "123", Target: contract.PTRBatchTarget{Repository: "https://fixture.invalid", Account: "a"}}
			if err := store.RecordBatchAuthorization(ctx, req, req); err != nil {
				t.Fatal(err)
			}
			var posts int
			sender := testBatchSender{bulkTestService: bulkTestService{store: store, ideals: map[string]string{req.Spelling: req.Ideal},
				displayed: map[string]bool{req.Spelling: tc.want == "present"}}}
			sender.send = func(ctx context.Context, _ *ptr.C2SUpdate) error {
				posts++
				state, err := sender.store.MatchBatchMapping(ctx, req)
				if err != nil || state != ptr.BatchUnknown {
					t.Fatalf("POST preceded its durable intent: %s, %v", state, err)
				}
				return tc.reply
			}
			out, err := SendBatchMapping(ctx, sender, req, 0)
			if err != nil || out.State != tc.want {
				t.Fatalf("result: %+v, %v", out, err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			sender.store = open()
			defer sender.store.Close()
			sender.status.CoveredThrough = time.Now().Add(time.Hour).Unix()
			sender.displayed = nil // A later, potentially stale snapshot does not erase an observed result.
			out, err = SendBatchMapping(ctx, sender, req, 0)
			expectedPosts := 1
			if tc.want == "present" {
				expectedPosts = 0
			}
			if err != nil || out.State != tc.want || posts != expectedPosts {
				t.Fatalf("restart: %+v, %v, %d posts", out, err, posts)
			}
			if tc.name == "throttled" {
				wait, err := sender.store.TakeContributionSlot(ctx, req.Target.Repository, 0)
				if err != nil || wait < 50*time.Second {
					t.Fatalf("lost repository cooldown: %v, %v", wait, err)
				}
			}
		})
	}
}

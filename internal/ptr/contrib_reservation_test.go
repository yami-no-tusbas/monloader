package ptr

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestCanonicalReservationPersistsAndExpiresAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir()
	open := func() *ContribStore {
		store, err := OpenContribStore(path)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	hash := bytes.Repeat([]byte{0xaa}, 32)
	store := open()
	revision, err := store.Revision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveMapping(ctx, revision, hash, "01boy", "1boy", "interrupted", time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = open()
	defer store.Close()
	holds, err := store.Reservations(ctx, hash)
	if err != nil || len(holds) != 1 || holds[0].Ideal != "01boy" {
		t.Fatalf("reservation missing after reopening: %+v, %v", holds, err)
	}
	if _, err := store.db.Exec("UPDATE contrib_reservations SET expires=0 WHERE owner='interrupted'"); err != nil {
		t.Fatal(err)
	}
	revision, err = store.Revision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveMapping(ctx, revision, hash, "01boy", "01boy", "new-attempt", time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("expired reservation still blocks: %v", err)
	}
}

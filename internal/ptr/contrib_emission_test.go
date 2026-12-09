package ptr

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestContribLegacyQueueIsNotReplayedOnUpgrade(t *testing.T) {
	path := t.TempDir()
	db, err := sql.Open("sqlite", dsn(filepath.Join(path, contribFile), 1024))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(contribSchema + `
		DROP TABLE contrib_emission;
		INSERT INTO contrib_items(kind,tag,status,created_at) VALUES
		('mapping_add','x','staged',1),('mapping_add','y','sending',1),('mapping_add','z','failed',1);
	`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := checkContribRemoval(path); err == nil {
		t.Fatal("unclassified legacy rows should also protect the database from reset")
	}
	s, err := OpenContribStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if items, err := s.ClaimBacklog(); err != nil || len(items) != 0 {
		t.Fatalf("migration made legacy rows replayable: %+v, %v", items, err)
	}
	items, err := s.Unsent()
	if err != nil || len(items) != 3 {
		t.Fatalf("legacy work lost: %+v, %v", items, err)
	}
	for _, it := range items {
		if it.Status != "uncertain" {
			t.Fatalf("migration left an actionable legacy state: %+v", it)
		}
	}
}

func TestContribAmbiguousIntentSurvivesProcessExit(t *testing.T) {
	ctx := context.Background()
	if path := os.Getenv("FEAT003_EMISSION_TEST_DB"); path != "" {
		s, err := OpenContribStore(path)
		if err != nil {
			t.Fatal(err)
		}
		id, _, err := s.Stage(ContribItem{Kind: ContribMappingAdd, Tag: "test", Hash: bytes.Repeat([]byte{1}, 32)})
		if err != nil {
			t.Fatal(err)
		}
		items, err := s.ClaimIDs([]int64{id})
		if err != nil || len(items) != 1 {
			t.Fatalf("claim: %v %v", items, err)
		}
		rev, err := s.Revision(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.BeginEmission(ctx, rev, items, "https://fixture.invalid"); err != nil {
			t.Fatal(err)
		}
		os.Exit(37)
	}
	path := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestContribAmbiguousIntentSurvivesProcessExit$")
	cmd.Env = append(os.Environ(), "FEAT003_EMISSION_TEST_DB="+path)
	if out, err := cmd.CombinedOutput(); cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 37 {
		t.Fatalf("child: %v\n%s", err, out)
	}
	s, err := OpenContribStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if items, err := s.ClaimBacklog(); err != nil || len(items) != 0 {
		t.Fatalf("in-flight contribution was replayable: %+v %v", items, err)
	}
	var destination, attempt string
	if err := s.db.QueryRow("SELECT destination,attempt FROM contrib_emission").Scan(&destination, &attempt); err != nil || destination != "https://fixture.invalid" || attempt == "" {
		t.Fatalf("attempt evidence: %q %q %v", destination, attempt, err)
	}
	if err := checkContribRemoval(path); err == nil {
		t.Fatal("index reset would erase the unresolved emission")
	}
}

func TestContribEmissionRecoveryCheckpoints(t *testing.T) {
	for _, point := range []string{"before intent", "in flight", "after acknowledgement", "known rejection"} {
		t.Run(point, func(t *testing.T) {
			ctx := context.Background()
			path := t.TempDir()
			open := func() *ContribStore {
				s, err := OpenContribStore(path)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			s := open()
			id, _, err := s.Stage(ContribItem{Kind: ContribMappingAdd, Tag: "test", Hash: bytes.Repeat([]byte{1}, 32)})
			if err != nil {
				t.Fatal(err)
			}
			items, err := s.ClaimIDs([]int64{id})
			if err != nil || len(items) != 1 {
				t.Fatalf("claim: %v %v", items, err)
			}
			if point != "before intent" {
				rev, err := s.Revision(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err = s.BeginEmission(ctx, rev, items, "https://fixture.invalid"); err != nil {
					t.Fatal(err)
				}
			}
			switch point {
			case "after acknowledgement":
				if _, err = s.Complete(items[0]); err != nil {
					t.Fatal(err)
				}
				if _, err = s.Complete(items[0]); err == nil {
					t.Fatal("duplicate acknowledgement added another ledger row")
				}
			case "known rejection":
				if err = s.RejectEmission(id, "refused"); err != nil {
					t.Fatal(err)
				}
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s = open()
			defer s.Close()
			rows, err := s.Unsent()
			if err != nil {
				t.Fatal(err)
			}
			switch point {
			case "in flight":
				if len(rows) != 1 || rows[0].Status != "uncertain" {
					t.Fatalf("retained: %+v", rows)
				}
				if n, err := s.RescindAll(); err != nil || n != 0 {
					t.Fatalf("cancelled unknown outcome: %d %v", n, err)
				}
				if found, err := s.Rescind(id); err != nil || found {
					t.Fatalf("deleted unknown outcome: %v %v", found, err)
				}
				if retried, err := s.ClaimBacklog(); err != nil || len(retried) != 0 {
					t.Fatalf("unconfirmed send reclaimed: %v %v", retried, err)
				}
				var addr string
				if err = s.db.QueryRow("SELECT destination FROM contrib_emission WHERE item_id=?", id).Scan(&addr); err != nil || addr != "https://fixture.invalid" {
					t.Fatalf("destination %q: %v", addr, err)
				}
			case "after acknowledgement":
				n, err := s.LogCount()
				if err != nil || n != 1 || len(rows) != 0 {
					t.Fatalf("settled: %d %+v %v", n, rows, err)
				}
			default:
				retried, err := s.ClaimBacklog()
				if err != nil || len(retried) != 1 {
					t.Fatalf("recovery: %v %v", retried, err)
				}
			}
		})
	}
}

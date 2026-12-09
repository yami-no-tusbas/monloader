package contrib

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

func BulkPreview(ctx context.Context, svc Service, req contract.BulkContribPreviewRequest) (contract.BulkContribPreviewResponse, error) {
	if !ValidHash(req.SHA256) || len(req.Tags) == 0 {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("invalid hash or empty tags")
	}
	if !svc.CaughtUp() || svc.Provisional() {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("PTR is not ready")
	}
	store := svc.Contrib()
	if store == nil {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("contribution store unavailable")
	}
	start := svc.Status()
	hash, _ := hex.DecodeString(req.SHA256)
	states, err := store.BulkAddStates(ctx, hash, start.CoveredThrough)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, err
	}
	resolve := func(tag string) (string, bool, error) {
		if err := ctx.Err(); err != nil {
			return "", false, err
		}
		return svc.IdealTag(tag)
	}
	blocked, err := bulkBlocked(states, resolve)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, err
	}

	holds, err := store.Reservations(ctx, hash)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, err
	}
	for _, hold := range holds {
		ideal, known, err := resolve(hold.Spelling)
		if err != nil || !known {
			return contract.BulkContribPreviewResponse{}, fmt.Errorf("cannot canonicalize active PTR reservation")
		}
		for _, key := range []string{ideal, hold.Ideal} {
			if blocked[key] == "" {
				blocked[key] = "unknown"
			}
		}
	}
	p, err := newPreview(svc, req.SHA256, req.Tags)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, err
	}
	out := contract.BulkContribPreviewResponse{Mappings: make([]contract.BulkContribVerdict, 0, len(req.Tags))}
	for _, tag := range req.Tags {
		entry := prepareAddition(tag, p.filter)
		row := contract.BulkContribVerdict{Tag: tag, PTR: entry.PTR}
		switch entry.Status {
		case contract.PreviewIneligible, contract.PreviewFiltered:
			row.State = string(entry.Status)
		default:
			ideal, known, err := resolve(entry.PTR)
			if err != nil {
				return contract.BulkContribPreviewResponse{}, err
			}
			row.State = "unknown"
			if known && ideal != "" {
				row.Ideal = ideal
				switch {
				case p.displayed[entry.PTR] || p.carried[tag]:
					row.State = "present"
				case blocked[ideal] != "":
					row.State = blocked[ideal]
				default:
					row.State = "candidate"
				}
			}
		}
		out.Mappings = append(out.Mappings, row)
	}
	end := svc.Status()
	if !svc.CaughtUp() || svc.Provisional() || svc.Contrib() != store ||
		end.CoveredThrough != start.CoveredThrough || end.Progress.UpdateIndex != start.Progress.UpdateIndex ||
		end.Progress.LastAppliedAt != start.Progress.LastAppliedAt {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("PTR snapshot changed during preview")
	}
	return out, ctx.Err()
}

func bulkBlocked(states []ptr.BulkAddState, resolve func(string) (string, bool, error)) (map[string]string, error) {
	blocked := map[string]string{}
	priority := map[string]int{"ineligible": 1, "unknown": 2, "sent": 3, "queued": 4}
	for _, row := range states {
		ideal, ok, err := resolve(row.Tag)
		if err != nil {
			return nil, err
		}
		if !ok || ideal == "" {
			return nil, fmt.Errorf("cannot canonicalize recorded mapping %q", row.Tag)
		}
		if priority[row.State] > priority[blocked[ideal]] {
			blocked[ideal] = row.State
		}
	}
	return blocked, nil
}

// ReserveBulkAdd revalidates a candidate and acquires a short canonical
// reservation in the native contribution store. It queues and sends nothing.
func ReserveBulkAdd(ctx context.Context, svc Service, sha, tag, owner string) (string, error) {
	store := svc.Contrib()
	if store == nil {
		return "", fmt.Errorf("contribution register unavailable")
	}
	hash, err := hex.DecodeString(sha)
	if err != nil {
		return "", err
	}
	for range 8 {
		revision, err := store.Revision(ctx)
		if err != nil {
			return "", err
		}
		start := svc.Status()
		out, err := BulkPreview(ctx, svc, contract.BulkContribPreviewRequest{SHA256: sha, Tags: []string{tag}})
		if err != nil {
			return "", err
		}
		verdict := out.Mappings[0]
		if verdict.State != "candidate" {
			return "", fmt.Errorf("mapping is %s", verdict.State)
		}
		holds, err := store.Reservations(ctx, hash)
		if err != nil {
			return "", err
		}
		if err := checkReservations(svc, verdict.PTR, holds); err != nil {
			return "", err
		}
		err = store.ReserveMapping(ctx, revision, hash, verdict.Ideal, verdict.PTR, owner, time.Now().Add(2*time.Minute))
		if errors.Is(err, ptr.ErrContribRevision) {
			continue
		}
		if err != nil {
			return "", err
		}
		end := svc.Status()
		if !svc.CaughtUp() || svc.Provisional() || svc.Contrib() != store || start.CoveredThrough != end.CoveredThrough ||
			start.Progress.UpdateIndex != end.Progress.UpdateIndex || start.Progress.LastAppliedAt != end.Progress.LastAppliedAt {
			_ = store.ReleaseMapping(context.WithoutCancel(ctx), hash, verdict.Ideal, owner)
			return "", fmt.Errorf("snapshot changed during mapping reservation")
		}
		return verdict.Ideal, nil
	}
	return "", ptr.ErrContribRevision
}

func checkReservations(svc Service, spelling string, holds []ptr.MappingReservation) error {
	if len(holds) == 0 {
		return nil
	}
	ideal, known, err := svc.IdealTag(spelling)
	if err != nil {
		return err
	}
	for _, hold := range holds {
		if hold.Spelling == spelling || (known && hold.Ideal == ideal) {
			return ptr.ErrContribReserved
		}
		current, ok, err := svc.IdealTag(hold.Spelling)
		if err != nil {
			return err
		}
		if !ok || !known {
			return fmt.Errorf("canonical reservation state is indeterminate")
		}
		if current == ideal {
			return ptr.ErrContribReserved
		}
	}
	return nil
}

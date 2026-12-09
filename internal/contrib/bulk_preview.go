package contrib

import (
	"context"
	"encoding/hex"
	"fmt"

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

package contrib

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

var (
	ErrPreviewSnapshotChanged = errors.New("PTR snapshot changed during preview")
	ErrPreviewRegistry        = errors.New("PTR contribution registry could not be resolved")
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
		return contract.BulkContribPreviewResponse{}, ErrPreviewRegistry
	}
	start := svc.Status()
	hash, _ := hex.DecodeString(req.SHA256)
	states, err := store.BulkAddStates(ctx, hash, start.CoveredThrough)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("%w: %w", ErrPreviewRegistry, err)
	}
	resolve := func(tag string) (string, bool, error) {
		if err := ctx.Err(); err != nil {
			return "", false, err
		}
		return svc.IdealTag(tag)
	}
	reasons := map[string]string{}
	blocked, err := bulkBlockedReasons(states, resolve, reasons)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("%w: %w", ErrPreviewRegistry, err)
	}

	holds, err := store.Reservations(ctx, hash)
	if err != nil {
		return contract.BulkContribPreviewResponse{}, fmt.Errorf("%w: %w", ErrPreviewRegistry, err)
	}
	for _, hold := range holds {
		ideal, known, err := resolve(hold.Spelling)
		if err != nil || !known {
			return contract.BulkContribPreviewResponse{}, ErrPreviewRegistry
		}
		for _, key := range []string{ideal, hold.Ideal} {
			if blocked[key] == "" {
				blocked[key] = "unknown"
				reasons[key] = "reservation_active"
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
			row.DiagnosticCode, row.Note = entry.DiagnosticCode, entry.Note
		default:
			ideal, known, err := resolve(entry.PTR)
			if err != nil {
				return contract.BulkContribPreviewResponse{}, err
			}
			row.State = "unknown"
			row.DiagnosticCode = "ptr_spelling_not_indexed"
			if known {
				row.DiagnosticCode = "ptr_ideal_missing"
			}
			if known && ideal != "" {
				row.Ideal = ideal
				switch {
				case p.displayed[entry.PTR] || p.carried[tag]:
					row.State = "present"
					row.DiagnosticCode = "ptr_raw_projected"
					if p.displayed[entry.PTR] {
						row.DiagnosticCode = "ptr_display_present"
					}
				case blocked[ideal] != "":
					row.State = blocked[ideal]
					row.DiagnosticCode = reasons[ideal]
				default:
					row.State = "candidate"
					row.DiagnosticCode = "eligible_for_review"
				}
			}
		}
		if row.Note == "" {
			row.Note = bulkReasonText[row.DiagnosticCode]
		}
		out.Mappings = append(out.Mappings, row)
	}
	end := svc.Status()
	if !svc.CaughtUp() || svc.Provisional() || svc.Contrib() != store ||
		end.CoveredThrough != start.CoveredThrough || end.Progress.UpdateIndex != start.Progress.UpdateIndex ||
		end.Progress.LastAppliedAt != start.Progress.LastAppliedAt {
		return contract.BulkContribPreviewResponse{}, ErrPreviewSnapshotChanged
	}
	return out, ctx.Err()
}

func bulkBlocked(states []ptr.BulkAddState, resolve func(string) (string, bool, error)) (map[string]string, error) {
	return bulkBlockedReasons(states, resolve, map[string]string{})
}

var bulkReasonText = map[string]string{
	"ptr_spelling_not_indexed": "Spelling not found in the local PTR snapshot",
	"ptr_ideal_missing":        "No canonical PTR spelling could be resolved",
	"prior_not_taken":          "The repository did not take this add earlier",
	"prior_rescinded":          "A previous contribution was rescinded",
	"reservation_active":       "Another contribution holds this mapping",
	"prior_indeterminate":      "A previous submission awaits reconciliation",
	"prior_receipt_unresolved": "Receipt confirmed, application not established",
	"registry_unresolved":      "The local contribution history is unresolved",
	"registry_queued":          "Already queued",
	"registry_ahead_of_index":  "Submitted since the last local PTR snapshot",
}

func bulkBlockedReasons(states []ptr.BulkAddState, resolve func(string) (string, bool, error), reasons map[string]string) (map[string]string, error) {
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
			reasons[ideal] = row.Reason
			if row.State == "sent" {
				reasons[ideal] = "registry_ahead_of_index"
			}
		}
	}
	return blocked, nil
}

// ReserveBulkAdd revalidates a candidate and acquires a short canonical
// reservation in the native contribution store. The release function must be
// called when the attempt finishes. Cancellation also releases the reservation.
func ReserveBulkAdd(ctx context.Context, svc Service, sha, tag, owner string) (release func() error, err error) {
	store := svc.Contrib()
	if store == nil {
		return nil, fmt.Errorf("contribution register unavailable")
	}
	hash, err := hex.DecodeString(sha)
	if err != nil {
		return nil, err
	}
	owner += ":" + rand.Text()
	for range 8 {
		revision, err := store.Revision(ctx)
		if err != nil {
			return nil, err
		}
		start := svc.Status()
		out, err := BulkPreview(ctx, svc, contract.BulkContribPreviewRequest{SHA256: sha, Tags: []string{tag}})
		if err != nil {
			return nil, err
		}
		verdict := out.Mappings[0]
		if verdict.State != "candidate" {
			return nil, fmt.Errorf("mapping is %s", verdict.State)
		}
		holds, err := store.Reservations(ctx, hash)
		if err != nil {
			return nil, err
		}
		if err := checkReservations(svc, verdict.PTR, holds); err != nil {
			return nil, err
		}
		err = store.ReserveMapping(ctx, revision, hash, verdict.Ideal, verdict.PTR, owner, time.Now().Add(2*time.Minute))
		if errors.Is(err, ptr.ErrContribRevision) {
			continue
		}
		if err != nil {
			return nil, err
		}
		release := sync.OnceValue(func() error {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			return store.ReleaseMapping(cleanup, hash, verdict.Ideal, owner)
		})
		stopRelease := context.AfterFunc(ctx, func() { _ = release() })
		finish := func() error {
			stopRelease()
			return release()
		}
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, finish())
		}
		end := svc.Status()
		if !svc.CaughtUp() || svc.Provisional() || svc.Contrib() != store || start.CoveredThrough != end.CoveredThrough ||
			start.Progress.UpdateIndex != end.Progress.UpdateIndex || start.Progress.LastAppliedAt != end.Progress.LastAppliedAt {
			return nil, errors.Join(fmt.Errorf("snapshot changed during mapping reservation"), finish())
		}
		return finish, nil
	}
	return nil, ptr.ErrContribRevision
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

package contrib

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
)

type BatchSender interface {
	Service
	PrepareBatchSender(context.Context, contract.PTRBatchTarget) (*ptr.TagFilter, func(context.Context, *ptr.C2SUpdate) error, error)
}

// SendBatchMapping handles one addition. Transport uncertainty never falls
// back to the manual queue, and repeating a local operation reads its state.
func SendBatchMapping(ctx context.Context, svc BatchSender, req contract.PTRBatchMappingRequest, interval time.Duration) (contract.PTRBatchMappingResponse, error) {
	result := func(state string) contract.PTRBatchMappingResponse {
		return contract.PTRBatchMappingResponse{State: state}
	}
	store := svc.Contrib()
	if store == nil {
		return result("excluded"), nil
	}
	if err := store.CheckBatchAuthorization(ctx, req); err != nil {
		return result("excluded"), err
	}
	state, err := store.MatchBatchMapping(ctx, req)
	if err == nil {
		return result(state), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return result("excluded"), err
	}
	if !svc.CaughtUp() || svc.Provisional() {
		return result("excluded"), nil
	}
	filter, post, err := svc.PrepareBatchSender(ctx, req.Target)
	if err != nil {
		return result("excluded"), nil
	}
	if blocked, _ := filter.Blocks(req.Spelling); blocked {
		return result("excluded"), nil
	}
	// Take the revision before reading either the canonical ledger or
	// reservations so another manual or bulk operation invalidates this intent.
	revision, err := store.Revision(ctx)
	if err != nil {
		return result("excluded"), err
	}
	before := svc.Status()
	verdicts, err := BulkPreview(ctx, svc, contract.BulkContribPreviewRequest{SHA256: req.SHA256, Tags: []string{req.Spelling}})
	if err != nil {
		return result("excluded"), err
	}
	verdict := verdicts.Mappings[0]
	if verdict.PTR != req.Spelling || verdict.Ideal != req.Ideal {
		return result("excluded"), nil
	}
	after := svc.Status()
	if !svc.CaughtUp() || svc.Provisional() || svc.Contrib() != store ||
		after.CoveredThrough != before.CoveredThrough || after.Progress.UpdateIndex != before.Progress.UpdateIndex ||
		after.Progress.LastAppliedAt != before.Progress.LastAppliedAt {
		return result("excluded"), nil
	}
	switch verdict.State {
	case "present":
		if err := store.RecordBatchPresence(ctx, revision, req); err != nil {
			return result("excluded"), err
		}
		return result(ptr.BatchPresent), nil
	case "candidate":
	default:
		return result("excluded"), nil
	}
	wait, err := store.TakeContributionSlot(ctx, req.Target.Repository, interval)
	if err != nil {
		return result("excluded"), err
	}
	if wait > 0 {
		return contract.PTRBatchMappingResponse{State: "deferred", RetryAfter: int64((wait + time.Second - 1) / time.Second)}, nil
	}
	a := ptr.BatchMappingAttempt{ID: req.Operation, Scope: req.Scope, Target: req.Target, SHA256: req.SHA256,
		MD5: req.MD5, Spelling: req.Spelling, Ideal: req.Ideal, Site: req.Site, PostID: req.PostID, VerifiedAt: req.VerifiedAt}
	if err := store.BeginBatchMapping(ctx, revision, a); err != nil {
		if state, stateErr := store.MatchBatchMapping(ctx, req); stateErr == nil {
			return result(state), nil
		}
		return result("excluded"), err
	}
	hash, _ := hex.DecodeString(req.SHA256)
	update := &ptr.C2SUpdate{}
	update.AddMappings(ptr.ActionPend, req.Spelling, [][]byte{hash}, "")
	state, diagnostic := ptr.BatchAccepted, ""
	err = ctx.Err()
	if err != nil {
		state, diagnostic = ptr.BatchRejected, "request stopped before sending"
	} else {
		err = post(ctx, update)
	}
	// The caller's HTTP connection may be gone. Preserve the outcome even
	// after cancellation, or leave the already committed indeterminate state.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if delay := ptr.ContributionCooldown(err); delay > 0 {
		if saveErr := store.PostponeContributionSlot(persistCtx, req.Target.Repository, time.Now().Add(delay)); saveErr != nil {
			logx.Warnf("PTR batch: saving repository cooldown: %v", saveErr)
		}
	}
	if err != nil && state != ptr.BatchRejected {
		if !ptr.CertainContribRejection(err) {
			return result(ptr.BatchUnknown), nil
		}
		state, diagnostic = ptr.BatchRejected, err.Error()
	}
	if err := store.ResolveBatchMapping(persistCtx, a.ID, state, diagnostic); err != nil {
		return result(ptr.BatchUnknown), nil
	}
	return result(state), nil
}

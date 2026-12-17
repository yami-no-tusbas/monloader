package pipeline

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/monbooru/monloader/internal/contrib"
	"github.com/monbooru/monloader/internal/mapping"
	"github.com/monbooru/monloader/internal/outcome"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/queue"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
)

type nativeContrib struct {
	acceptedAt                        int64
	renewable                         bool
	blocked, expired, excluded, known int
	rejected, indeterminate           int
	reqs                              map[int64]contract.PTRBatchMappingRequest
	service                           contrib.BatchSender
	post                              func(context.Context, *ptr.C2SUpdate) error
}

func (p *Processor) processNativeContrib(ctx context.Context, job *queue.Job, sender ContribSender, store *ptr.ContribStore, scope string) error {
	work, err := store.NativeBatchWork(ctx, scope)
	if errors.Is(err, sql.ErrNoRows) || err == nil && len(work.Members) == 0 {
		blocked, err := store.NativeBlockedCount(ctx, scope)
		if err != nil {
			return err
		}
		if blocked > 0 {
			setNativeSummary(job, &nativeContrib{blocked: blocked}, 0, 0)
		} else {
			job.SetNote("No mapping ready to process")
		}
		return nil
	}
	if err != nil {
		return err
	}
	paired := false
	for _, token := range p.cfg.Current().Auth.Tokens {
		paired = paired || token.ID == work.Peer && token.Paired == contract.AppMonbooru
	}
	deferMembers := func(reason string) error {
		for _, m := range work.Members {
			if err := store.RecordNativeCheck(ctx, m.Operation, contract.PTRProofUnavailable, reason); err != nil {
				return err
			}
		}
		job.SetNote(fmt.Sprintf("%d mappings waiting · %s", len(work.Members), reason))
		job.Fail(outcome.ErrCodePTRUnavailable, reason, time.Now())
		return nil
	}
	if !paired || p.client == nil {
		return deferMembers("Original pairing unavailable")
	}
	service, ok := sender.(contrib.BatchSender)
	if !ok || !service.CaughtUp() || service.Provisional() {
		return deferMembers("PTR index unavailable")
	}
	var items []ptr.ContribItem
	native := &nativeContrib{reqs: make(map[int64]contract.PTRBatchMappingRequest), service: service, acceptedAt: work.AcceptedAt, renewable: work.Version == contract.PTRRenewableManifest}
	for pos, member := range work.Members {
		hash, err := hex.DecodeString(member.SHA256)
		code := member.Evidence.Issue(time.Now())
		if err != nil || len(hash) != 32 {
			code = contract.PTRProofInvalid
		}
		if code != "" && !(native.renewable && code == contract.PTRProofExpired) {
			native.blocked++
			if code == contract.PTRProofExpired {
				native.expired++
			}
			if err := store.RecordNativeCheck(ctx, member.Operation, code, contract.PTRProofMessage(code)); err != nil {
				return err
			}
			continue
		}

		// Older confirmations could use an unrelated gallery alias.
		if !nativeSpellingMatches(member) {
			if err := store.FinishDelegatedBatchItem(ctx, member.Operation, "excluded", "Confirmed spelling is not the native conversion of the local tag", 0); err != nil {
				return err
			}
			native.excluded++
			continue
		}
		id := int64(pos + 1)
		native.reqs[id] = contract.PTRBatchMappingRequest{
			Operation: member.Operation, Scope: scope, Target: work.Target, SHA256: member.SHA256, MD5: member.Evidence.MD5,
			Spelling: member.Spelling, Ideal: member.Ideal, Site: member.Site, PostID: member.PostID, VerifiedAt: member.Evidence.VerifiedAt,
		}
		items = append(items, ptr.ContribItem{ID: id, Kind: ptr.ContribMappingAdd, Tag: member.Spelling, Hash: hash, Origin: "confirmed PTR batch"})
	}
	if len(items) == 0 {
		setNativeSummary(job, native, 0, 0)
		return nil
	}
	filter, post, err := service.PrepareBatchSender(ctx, work.Target)
	if err != nil {
		return deferMembers("Confirmed PTR destination or account unavailable")
	}
	native.post = post
	// Apply the repository filter before packing. The same checked account
	// supplies the POST closure for each chunk of this native job.
	eligible := items[:0]
	for _, item := range items {
		if blocked, rule := filter.Blocks(item.Tag); blocked {
			native.excluded++
			if err := store.FinishDelegatedBatchItem(ctx, native.reqs[item.ID].Operation, "excluded", "Filtered by PTR rule "+rule, 0); err != nil {
				return err
			}
		} else {
			eligible = append(eligible, item)
		}
	}
	if len(eligible) == 0 {
		setNativeSummary(job, native, 0, 0)
		return nil
	}
	up := p.newContribUpload(job, sender, store, packContribChunks(eligible), nil)
	up.native = native
	sent, failed, err := up.run(ctx)
	if err == nil {
		operations := make([]string, 0, len(native.reqs))
		for _, req := range native.reqs {
			operations = append(operations, req.Operation)
		}
		rejected, indeterminate, countErr := store.NativeRemoteOutcomes(ctx, operations)
		if countErr == nil {
			native.rejected, native.indeterminate = rejected, indeterminate
			failed = max(0, failed-rejected-indeterminate)
		}
		setNativeSummary(job, native, sent[ptr.ContribMappingAdd], failed)
	}
	return err
}

func setNativeSummary(job *queue.Job, n *nativeContrib, accepted, unresolved int) {
	job.SetNote(fmt.Sprintf("%d acknowledged · %d already known · %d excluded · %d waiting for source verification (%d expired) · %d rejected · %d indeterminate · %d other failures",
		accepted, n.known, n.excluded, n.blocked, n.expired, n.rejected, n.indeterminate, unresolved))
	if accepted == 0 && n.blocked > 0 {
		job.Fail(outcome.ErrCodePTRUnavailable, "Source verification incomplete", time.Now())
	}
}

// Revalidate against a single revision, narrow the exact native fragment
// and commit every member's intent before handing it to the shared transport.
func (up *contribUpload) prepareNativeEmission(ctx context.Context, chunk contribChunk) (contribChunk, error) {
	n := up.native
	if len(chunk.items) == 0 {
		return contribChunk{}, nil
	}
	scope := n.reqs[chunk.items[0].ID].Scope
	operations := make([]string, 0, len(chunk.items))
	for _, it := range chunk.items {
		operations = append(operations, n.reqs[it.ID].Operation)
	}
	up.store.MarkNativeChecking(operations, true)
	defer up.store.MarkNativeChecking(operations, false)
	check, err := up.p.client.PTRNativeReadiness(ctx, scope, operations)
	if err != nil || check.Scope != scope {
		return contribChunk{}, errors.New("MonBooru validity check unavailable")
	}
	ready := make([]ptr.ContribItem, 0, len(chunk.items))
	for _, it := range chunk.items {
		r := n.reqs[it.ID]
		s := check.Operations[r.Operation]
		switch {
		case s.State == "ready" || s.State == "removed" && s.DeletedAt > n.acceptedAt:
			if n.renewable {
				if s.VerifiedAt == nil || s.ProofCode != contract.PTRProofValid ||
					s.VerifiedAt.Before(r.VerifiedAt) || s.VerifiedAt.Before(time.Now().Add(-contract.PTRSourceLifetime)) ||
					s.VerifiedAt.After(time.Now().Add(time.Minute)) {
					n.blocked++
					if err := up.store.RecordNativeCheck(ctx, r.Operation, contract.PTRProofUnavailable, "Fresh source verification was not returned for this operation."); err != nil {
						return contribChunk{}, err
					}
					continue
				}
				r.VerifiedAt = *s.VerifiedAt
				n.reqs[it.ID] = r
			}
			ready = append(ready, it)
		case s.State == "excluded":
			n.excluded++
			note := s.Diagnostic
			if note == "" {
				note = "Local file or source association changed"
			}
			if err := up.store.FinishDelegatedBatchItem(ctx, r.Operation, "excluded", note, 0); err != nil {
				return contribChunk{}, err
			}
		default:
			n.blocked++
			code, note := s.ProofCode, s.Diagnostic
			if code == contract.PTRProofExpired {
				n.expired++
			}
			if code != contract.PTRProofExpired && code != contract.PTRProofMissing && code != contract.PTRProofInvalid {
				code = contract.PTRProofUnavailable
			}
			if note == "" {
				note = "File absence unexplained or source verification unavailable"
			}
			if err := up.store.RecordNativeCheck(ctx, r.Operation, code, note); err != nil {
				return contribChunk{}, err
			}
		}
	}
	if len(ready) == 0 {
		return contribChunk{}, nil
	}
	chunk.items = ready
	revision, err := up.store.Revision(ctx)
	if err != nil {
		return contribChunk{}, err
	}
	if n.service.Contrib() != up.store || !n.service.CaughtUp() || n.service.Provisional() {
		return contribChunk{}, ptr.ErrContribRevision
	}
	before := n.service.Status()
	byHash := map[string][]string{}
	for _, item := range chunk.items {
		r := n.reqs[item.ID]
		byHash[r.SHA256] = append(byHash[r.SHA256], r.Spelling)
	}
	verdicts := map[[2]string]contract.BulkContribVerdict{}
	for _, hash := range slices.Sorted(maps.Keys(byHash)) {
		out, err := contrib.BulkPreview(ctx, n.service, contract.BulkContribPreviewRequest{SHA256: hash, Tags: byHash[hash]})
		if err != nil {
			return contribChunk{}, err
		}
		for _, v := range out.Mappings {
			verdicts[[2]string{hash, v.Tag}] = v
		}
	}
	after := n.service.Status()
	if n.service.Contrib() != up.store || !n.service.CaughtUp() || n.service.Provisional() || before.CoveredThrough != after.CoveredThrough ||
		before.Progress.UpdateIndex != after.Progress.UpdateIndex || before.Progress.LastAppliedAt != after.Progress.LastAppliedAt {
		return contribChunk{}, ptr.ErrContribRevision
	}
	var items []ptr.ContribItem
	var reqs, present []contract.PTRBatchMappingRequest
	for _, it := range chunk.items {
		req := n.reqs[it.ID]
		v := verdicts[[2]string{req.SHA256, req.Spelling}]
		if v.PTR == req.Spelling && v.Ideal == req.Ideal {
			switch v.State {
			case "candidate":
				items = append(items, it)
				reqs = append(reqs, req)
				continue
			case "present":
				n.known++
				present = append(present, req)
				continue
			}
		}
		n.excluded++
		state, reason := "excluded", "PTR mapping is no longer admissible"
		if v.Note != "" {
			reason = v.Note
		}
		if err := up.store.FinishDelegatedBatchItem(ctx, req.Operation, state, reason, 0); err != nil {
			return contribChunk{}, err
		}
	}
	for _, req := range present {
		if err := up.store.RecordBatchPresence(ctx, revision, req); err != nil {
			return contribChunk{}, err
		}
	}
	if len(items) == 0 {
		return contribChunk{}, nil
	}
	chunks := packContribChunks(items)
	if len(chunks) != 1 {
		return contribChunk{}, errors.New("narrowed native block does not fit")
	}
	if err := up.store.BeginNativeBlock(ctx, revision, rand.Text(), reqs); err != nil {
		return contribChunk{}, err
	}
	return chunks[0], nil
}

func (up *contribUpload) finishNative(ctx context.Context, chunk contribChunk, state, note string) (failed int) {
	ids := make([]string, len(chunk.items))
	for i, it := range chunk.items {
		ids[i] = up.native.reqs[it.ID].Operation
	}
	if err := up.store.ResolveNativeBlock(ctx, ids, state, note); err != nil {
		logx.Warnf("contrib: local persistence failed for %d native results (%s), no repost: %v", len(ids), state, err)
		return len(ids)
	}
	return 0
}

func nativeSpellingMatches(m contract.PTRBatchMember) bool {
	converted := mapping.ContribTagFor(m.LocalTag)
	return converted.Eligible() && converted.PTR == m.Spelling
}

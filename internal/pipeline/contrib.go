package pipeline

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"time"

	"github.com/monbooru/monloader/internal/contrib"
	"github.com/monbooru/monloader/internal/outcome"
	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/queue"
	"github.com/monbooru/monloader/internal/shared/contract"
	"github.com/monbooru/monloader/internal/shared/logx"
)

type ContribSender interface {
	contrib.CurrentReader
	HasPersonalKey() bool
	CaughtUp() bool
	RefreshAccount(ctx context.Context) (*ptr.Account, error)
	RefreshTagFilter(ctx context.Context) (*ptr.TagFilter, error)
	PostUpdateTo(ctx context.Context, destination string, u *ptr.C2SUpdate) error
	IdealTag(string) (string, bool, error)
	Contrib() *ptr.ContribStore
	Status() ptr.Status
}

// Rows per POST, matching the hydrus client's upload cadence; a pair
// counts as one row.
const contribChunkWeight = 100

const errContribDenied = "the account has no permission to send this"

type contribChunk struct {
	update *ptr.C2SUpdate
	items  []ptr.ContribItem
}

func (p *Processor) processContrib(ctx context.Context, job, snap *queue.Job) error {
	sender, ok := p.ptr.(ContribSender)
	if !ok || sender.Contrib() == nil {
		job.Fail(outcome.ErrCodePTRUnavailable, "the ptr backend is not available", time.Now())
		return nil
	}
	store := sender.Contrib()
	if snap.ContribScope != "" {
		return p.processNativeContrib(ctx, job, sender, store, snap.ContribScope)
	}

	var items []ptr.ContribItem
	var err error
	if snap.ContribBacklog {
		items, err = store.ClaimBacklog()
	} else {
		items, err = store.ClaimIDs(snap.ContribIDs)
	}
	if err != nil {
		job.Fail(outcome.ErrCodePTRUnavailable, "claiming staged items: "+err.Error(), time.Now())
		return nil
	}
	if len(items) == 0 {
		job.SetNote("nothing to send")
		return nil
	}
	failStore := func(msg string) {
		for _, it := range items {
			if err := store.FailItem(it.ID, msg); err != nil {
				logx.Warnf("contrib: marking item %d failed: %v", it.ID, err)
			}
		}
	}
	failAll := func(code, msg string) {
		failStore(msg)
		job.Fail(code, msg, time.Now())
	}

	if !sender.HasPersonalKey() {
		failAll(outcome.ErrCodePTRAccountRequired, "no personal account key is set")
		return nil
	}
	if !sender.CaughtUp() {
		failAll(outcome.ErrCodePTRSyncing, "the ptr index is not fully synced yet")
		return nil
	}
	var boundTransport func(context.Context, *ptr.C2SUpdate) error
	if binder, ok := sender.(interface {
		BindContributionTransport(string) func(context.Context, *ptr.C2SUpdate) error
	}); ok {
		boundTransport = binder.BindContributionTransport(p.cfg.Current().PTR.Address)
	}
	acc, err := sender.RefreshAccount(ctx)
	if err != nil {
		// A cancel reads as canceled, but the claimed rows are still
		// released so none strand in 'sending'.
		if ctx.Err() != nil {
			failStore("job canceled")
			return ctx.Err()
		}
		code := outcome.ErrCodePTRAccountRequired
		if ptr.IsRetryable(err) {
			code = outcome.ErrCodePTRUnavailable
		}
		failAll(code, "reading the account: "+err.Error())
		return nil
	}
	if acc.Banned {
		failAll(outcome.ErrCodePTRBanned, "the account is banned: "+acc.BanReason)
		return nil
	}
	var denied []ptr.ContribItem
	items = slices.DeleteFunc(items, func(it ptr.ContribItem) bool {
		if acc.Type.CanSend(it.Kind) {
			return false
		}
		denied = append(denied, it)
		if err := store.FailItem(it.ID, errContribDenied); err != nil {
			logx.Warnf("contrib: marking item %d failed: %v", it.ID, err)
		}
		return true
	})
	if len(items) == 0 {
		job.Fail(outcome.ErrCodePTRAccountRequired, errContribDenied, time.Now())
		return nil
	}
	filter, err := sender.RefreshTagFilter(ctx)
	if err != nil {
		if ctx.Err() != nil {
			failStore("job canceled")
			return ctx.Err()
		}
		failAll(outcome.ErrCodePTRUnavailable, "fetching the tag filter: "+err.Error())
		return nil
	}

	survivors, droppedKnown, droppedFiltered, derr := p.reDiffContrib(sender, store, items, filter, sender.Status().CoveredThrough)
	if derr != nil {
		failAll(outcome.ErrCodePTRUnavailable, "re-checking against the index: "+derr.Error())
		return nil
	}

	up := p.newContribUpload(job, sender, store, packContribChunks(survivors), denied)
	up.boundPost = boundTransport
	sent, failedCount, uerr := up.run(ctx)
	if perr := store.PruneLog(); perr != nil {
		logx.Warnf("contrib: pruning the ledger: %v", perr)
	}
	if uerr != nil {
		return uerr
	}
	job.SetNote(contribSummary(sent, droppedKnown, droppedFiltered, failedCount+len(denied)))
	return nil
}

// The server's tag filter drops silently, so it is applied here where the
// drop is counted.
func (p *Processor) reDiffContrib(sender ContribSender, store *ptr.ContribStore, items []ptr.ContribItem, filter *ptr.TagFilter, covered int64) (survivors []ptr.ContribItem, droppedKnown, droppedFiltered int, err error) {
	for _, it := range items {
		resolved, derr := contrib.Resolved(sender, store, it, covered)
		if derr != nil {
			return nil, 0, 0, derr
		}
		if resolved {
			droppedKnown++
			dropContrib(store, it.ID)
			continue
		}
		if it.Kind == ptr.ContribMappingAdd {
			if blocked, rule := filter.Blocks(it.Tag); blocked {
				droppedFiltered++
				logx.Infof("contrib: %q dropped by the server tag filter (%s)", it.Tag, rule)
				dropContrib(store, it.ID)
				continue
			}
		}
		survivors = append(survivors, it)
	}
	return survivors, droppedKnown, droppedFiltered, nil
}

// Log only: a failed drop leaves the row claimed until the boot reset re-diffs it.
func dropContrib(store *ptr.ContribStore, id int64) {
	if err := store.Drop(id); err != nil {
		logx.Warnf("contrib: dropping item %d: %v", id, err)
	}
}

type contribUpload struct {
	boundPost func(context.Context, *ptr.C2SUpdate) error
	native    *nativeContrib
	p         *Processor
	job       *queue.Job
	sender    ContribSender
	store     *ptr.ContribStore
	chunks    []contribChunk
	// spans[ci] is the [start, end) range of queue items chunk ci owns.
	spans [][2]int
}

func (p *Processor) newContribUpload(job *queue.Job, sender ContribSender, store *ptr.ContribStore, chunks []contribChunk, denied []ptr.ContribItem) *contribUpload {
	up := &contribUpload{p: p, job: job, sender: sender, store: store, chunks: chunks, spans: make([][2]int, len(chunks))}
	base := p.cfg.Current().MonbooruWebBase()
	var jobItems []queue.Item
	for ci, c := range chunks {
		up.spans[ci][0] = len(jobItems)
		for _, cit := range c.items {
			jobItems = append(jobItems, queue.Item{
				PostID: ptr.ContribQueueLabel(cit.Kind, cit.Tag, cit.Tag2),
				URL:    ptr.ContribItemLink(base, cit.Kind, cit.Tag, cit.Hash),
				Status: queue.ItemPending,
			})
		}
		up.spans[ci][1] = len(jobItems)
	}
	for _, it := range denied {
		jobItems = append(jobItems, queue.Item{
			PostID: ptr.ContribQueueLabel(it.Kind, it.Tag, it.Tag2),
			URL:    ptr.ContribItemLink(base, it.Kind, it.Tag, it.Hash),
			Status: queue.ItemFailed, Outcome: outcome.Failed,
			ErrorCode: outcome.ErrCodePTRAccountRequired, Error: errContribDenied,
		})
	}
	job.SetItems(jobItems)
	return up
}

// An accepted chunk stays committed whatever happens later: the ledger
// must match what the server took.
func (up *contribUpload) run(ctx context.Context) (sent map[string]int, failed int, err error) {
	cfg := up.p.cfg.Current().PTR
	sleep := time.Duration(cfg.CommitSleep * float64(time.Second))
	destination := cfg.Address
	if target, err := url.Parse(destination); err == nil {
		destination = target.Scheme + "://" + target.Host + target.EscapedPath()
	} else {
		destination = ""
	}
	sent = map[string]int{}
	for i, chunk := range up.chunks {
		original := chunk
		if i > 0 && sleep > 0 {
			select {
			case <-time.After(sleep):
			case <-ctx.Done():
				failed += up.failRemainder(i, outcome.ErrCodeCanceled, "job canceled before sending")
				return sent, failed, ctx.Err()
			}
		}
		if ctx.Err() != nil {
			failed += up.failRemainder(i, outcome.ErrCodeCanceled, "job canceled before sending")
			return sent, failed, ctx.Err()
		}
		if up.p.cfg.Current().PTR.Address != cfg.Address || !up.sender.CaughtUp() {
			failed += up.failRemainder(i, outcome.ErrCodePTRUnavailable, "destination or PTR snapshot changed before sending")
			break
		}
		if err := up.waitForContributionSlot(ctx, cfg.Address, sleep); err != nil {
			failed += up.failRemainder(i, outcome.ErrCodePTRUnavailable, "could not reserve a send slot: "+err.Error())
			break
		}
		var intentErr error
		if up.native != nil {
			chunk, intentErr = up.prepareNativeEmission(ctx, chunk)
		} else {
			intentErr = up.prepareEmission(ctx, chunk.items, destination)
		}
		if intentErr != nil {
			err := intentErr
			failed += up.failRemainder(i, outcome.ErrCodePTRUnavailable, "could not persist send intent: "+err.Error())
			break
		}
		if len(chunk.items) == 0 {
			if up.native != nil {
				up.updateNativeJob(i, original, chunk, 0)
			}
			continue
		}
		if err := ctx.Err(); err != nil {
			if up.native != nil {
				up.finishNative(ctx, chunk, ptr.BatchRejected, "job canceled before sending")
			} else {
				up.rejectChunk(chunk, "job canceled before sending")
			}
			failed += up.failRemainder(i, outcome.ErrCodeCanceled, "job canceled before sending")
			return sent, failed, err
		}
		post := func(ctx context.Context, u *ptr.C2SUpdate) error { return up.sender.PostUpdateTo(ctx, cfg.Address, u) }
		if up.boundPost != nil {
			post = up.boundPost
		}
		if up.native != nil {
			post = up.native.post
		}
		if up.native != nil {
			for _, item := range chunk.items {
				up.store.MarkNativeSending(up.native.reqs[item.ID].Operation, true)
			}
		}
		perr := post(ctx, chunk.update)
		if up.native != nil {
			for _, item := range chunk.items {
				up.store.MarkNativeSending(up.native.reqs[item.ID].Operation, false)
			}
		}
		if perr != nil {
			note := "remote acceptance is unknown; reconcile before retrying"
			if delay := ptr.ContributionCooldown(perr); delay > 0 {
				cooldownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				if err := up.store.PostponeContributionSlot(cooldownCtx, cfg.Address, time.Now().Add(delay)); err != nil {
					logx.Warnf("contrib: recording repository cooldown: %v", err)
				}
				cancel()
			}
			if ptr.CertainContribRejection(perr) {
				note = perr.Error()
				if up.native != nil {
					up.finishNative(ctx, chunk, ptr.BatchRejected, note)
				} else {
					up.rejectChunk(chunk, note)
				}
			}
			failed += up.failChunks(i, i+1, outcome.ErrCodePTRUnavailable, note)
			if i+1 < len(up.chunks) {
				failed += up.failRemainder(i+1, outcome.ErrCodePTRUnavailable, "not sent after an earlier chunk failed")
			}
			if ctx.Err() != nil {
				return sent, failed, ctx.Err()
			}
			break
		}
		if up.native != nil {
			n := up.finishNative(ctx, chunk, ptr.BatchAccepted, "")
			failed += n
			sent[ptr.ContribMappingAdd] += len(chunk.items) - n
			up.updateNativeJob(i, original, chunk, n)
		} else {
			failed += up.commit(i, chunk, sent, destination)
		}
	}
	return sent, failed, nil
}

func (up *contribUpload) waitForContributionSlot(ctx context.Context, address string, interval time.Duration) error {
	for {
		wait, err := up.store.TakeContributionSlot(ctx, address, interval)
		if err != nil || wait <= 0 {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (up *contribUpload) rejectChunk(chunk contribChunk, reason string) {
	for _, item := range chunk.items {
		if err := up.store.RejectEmission(item.ID, reason); err != nil {
			logx.Warnf("contrib: recording explicit rejection for item %d: %v", item.ID, err)
		}
	}
}

func (up *contribUpload) prepareEmission(ctx context.Context, items []ptr.ContribItem, destination string) error {
	revision, err := up.store.Revision(ctx)
	if err != nil {
		return err
	}
	before := up.sender.Status()
	for _, it := range items {
		known, err := contrib.Resolved(up.sender, up.store, it, before.CoveredThrough)
		if err != nil {
			return err
		}
		if known {
			return fmt.Errorf("contribution %d became obsolete before sending", it.ID)
		}
		if it.Kind != ptr.ContribMappingAdd {
			continue
		}
		states, err := up.store.BulkAddStates(ctx, it.Hash, before.CoveredThrough)
		if err != nil {
			return err
		}
		if err := contrib.CheckRecordedMapping(up.sender.IdealTag, it.Tag, states); err != nil {
			return err
		}
	}
	after := up.sender.Status()
	if !up.sender.CaughtUp() || up.sender.Contrib() != up.store || before.CoveredThrough != after.CoveredThrough ||
		before.Progress.UpdateIndex != after.Progress.UpdateIndex || before.Progress.LastAppliedAt != after.Progress.LastAppliedAt {
		return fmt.Errorf("PTR snapshot changed during send preparation")
	}
	return up.store.BeginEmission(ctx, revision, items, destination)
}

func (up *contribUpload) commit(i int, chunk contribChunk, sent map[string]int, destination string) (failed int) {
	for j, it := range chunk.items {
		k := up.spans[i][0] + j
		if _, cerr := up.store.CompleteAcknowledged(it, destination); cerr != nil {
			logx.Warnf("contrib: recording item %d in the ledger: %v", it.ID, cerr)
			up.job.UpdateItem(k, func(item *queue.Item) {
				item.Status, item.Outcome = queue.ItemFailed, outcome.Failed
				item.ErrorCode, item.Error = outcome.ErrCodePTRUnavailable, "remote acknowledgement could not be recorded; reconcile before retrying"
			})
			failed++
			continue
		}
		sent[it.Kind]++
		up.job.UpdateItem(k, func(it *queue.Item) { it.Status = queue.ItemDownloaded })
		up.job.UpdateItem(k, func(it *queue.Item) { it.Status = queue.ItemUploaded })
		up.job.UpdateItem(k, func(it *queue.Item) {
			it.Status = queue.ItemDone
			it.Outcome = outcome.Created
		})
	}
	return failed
}

// Both a failed post and a cancel end here, so no claimed row strands in
// 'sending', where retry and rescind cannot reach it.
func (up *contribUpload) failRemainder(i int, code, reason string) int {
	return up.failChunks(i, len(up.chunks), code, reason)
}

func (up *contribUpload) failChunks(first, end int, code, reason string) int {
	failed := 0
	for _, c := range up.chunks[first:end] {
		for _, it := range c.items {
			if up.native != nil {
				req := up.native.reqs[it.ID]
				err := up.store.RecordNativeCheck(context.Background(), req.Operation, contract.PTRProofUnavailable, reason)
				if err != nil {
					logx.Warnf("contrib: saving delegated diagnostic: %v", err)
				}
				failed++
				continue
			}
			if ferr := up.store.FailItem(it.ID, reason); ferr != nil {
				logx.Warnf("contrib: marking item %d failed: %v", it.ID, ferr)
			}
			failed++
		}
	}
	for k := up.spans[first][0]; k < up.spans[end-1][1]; k++ {
		up.job.UpdateItem(k, func(it *queue.Item) {
			it.Status = queue.ItemFailed
			it.Outcome = outcome.Failed
			it.ErrorCode = code
			it.Error = reason
		})
	}
	return failed
}

type contribUnit struct {
	kind   string
	tag    string
	tag2   string
	reason string
	hashes [][]byte
	items  []ptr.ContribItem
}

// Petitions go before pends and mapping rows group per tag, as the hydrus
// client uploads them.
func packContribChunks(items []ptr.ContribItem) []contribChunk {
	var petitions, pends []ptr.ContribItem
	for _, it := range items {
		switch it.Kind {
		case ptr.ContribMappingPetition, ptr.ContribSiblingPetition, ptr.ContribParentPetition:
			petitions = append(petitions, it)
		default:
			pends = append(pends, it)
		}
	}

	var units []*contribUnit
	mappingUnits := map[string]*contribUnit{}
	addItem := func(it ptr.ContribItem) {
		switch it.Kind {
		case ptr.ContribMappingAdd, ptr.ContribMappingPetition:
			key := it.Kind + "\x00" + it.Tag + "\x00" + it.Reason
			u, ok := mappingUnits[key]
			if !ok {
				u = &contribUnit{kind: it.Kind, tag: it.Tag, reason: it.Reason}
				mappingUnits[key] = u
				units = append(units, u)
			}
			u.hashes = append(u.hashes, it.Hash)
			u.items = append(u.items, it)
		default:
			units = append(units, &contribUnit{
				kind: it.Kind, tag: it.Tag, tag2: it.Tag2, reason: it.Reason,
				items: []ptr.ContribItem{it},
			})
		}
	}
	for _, it := range petitions {
		addItem(it)
	}
	for _, it := range pends {
		addItem(it)
	}

	var chunks []contribChunk
	cur := contribChunk{update: &ptr.C2SUpdate{}}
	weight := 0
	cut := func() {
		if !cur.update.Empty() {
			chunks = append(chunks, cur)
		}
		cur = contribChunk{update: &ptr.C2SUpdate{}}
		weight = 0
	}
	emitMapping := func(u *contribUnit, hashes [][]byte, its []ptr.ContribItem) {
		action := ptr.ActionPend
		if u.kind == ptr.ContribMappingPetition {
			action = ptr.ActionPetition
		}
		cur.update.AddMappings(action, u.tag, hashes, u.reason)
		cur.items = append(cur.items, its...)
		weight += len(hashes)
	}
	for _, u := range units {
		switch u.kind {
		case ptr.ContribMappingAdd, ptr.ContribMappingPetition:
			rest, restItems := u.hashes, u.items
			for len(rest) > 0 {
				if weight >= contribChunkWeight {
					cut()
				}
				room := contribChunkWeight - weight
				n := min(room, len(rest))
				emitMapping(u, rest[:n], restItems[:n])
				rest, restItems = rest[n:], restItems[n:]
			}
		default:
			if weight >= contribChunkWeight {
				cut()
			}
			action := ptr.ActionPend
			if u.kind == ptr.ContribSiblingPetition || u.kind == ptr.ContribParentPetition {
				action = ptr.ActionPetition
			}
			if u.kind == ptr.ContribSibling || u.kind == ptr.ContribSiblingPetition {
				cur.update.AddSibling(action, u.tag, u.tag2, u.reason)
			} else {
				cur.update.AddParent(action, u.tag, u.tag2, u.reason)
			}
			cur.items = append(cur.items, u.items...)
			weight++
		}
	}
	cut()
	return chunks
}

func contribSummary(sent map[string]int, droppedKnown, droppedFiltered, failed int) string {
	line := fmt.Sprintf("committed %d tag adds, %d removal petitions, %d alias and %d implication suggestions",
		sent[ptr.ContribMappingAdd],
		sent[ptr.ContribMappingPetition]+sent[ptr.ContribSiblingPetition]+sent[ptr.ContribParentPetition],
		sent[ptr.ContribSibling], sent[ptr.ContribParent])
	if droppedKnown > 0 || droppedFiltered > 0 {
		line += fmt.Sprintf("; dropped %d (already on the PTR), %d (server tag filter)", droppedKnown, droppedFiltered)
	}
	if failed > 0 {
		line += fmt.Sprintf("; %d failed or awaiting reconciliation", failed)
	}
	return line
}

func (up *contribUpload) updateNativeJob(index int, original, actual contribChunk, persistFailed int) {
	delivered := map[int64]bool{}
	for _, item := range actual.items {
		delivered[item.ID] = true
	}
	for i, it := range original.items {
		if delivered[it.ID] && persistFailed == 0 {
			k := up.spans[index][0] + i
			up.job.UpdateItem(k, func(row *queue.Item) { row.Status = queue.ItemDownloaded })
			up.job.UpdateItem(k, func(row *queue.Item) { row.Status = queue.ItemUploaded })
		}
		up.job.UpdateItem(up.spans[index][0]+i, func(row *queue.Item) {
			switch {
			case !delivered[it.ID]:
				row.Status, row.Outcome = queue.ItemSkipped, outcome.Duplicate
			case persistFailed > 0:
				row.Status, row.Outcome = queue.ItemFailed, outcome.Failed
				row.Error = "see PTR batch for the per-mapping acknowledgement"
			default:
				row.Status, row.Outcome = queue.ItemDone, outcome.Created
			}
		})
	}
}

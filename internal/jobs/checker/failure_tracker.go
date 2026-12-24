package checker

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
)

const (
	failureBatchWindow       = 50 * time.Millisecond
	failureBatchMaxItems     = 8192
	failureActionQueueDepth  = 64
	failureSQLChunkSize      = 200
	failureQueryTimeout      = 5 * time.Second
	failureProcessingTimeout = 10 * time.Second

	// failureStreakSaturation is the highest streak any decision reads.
	// AutoRemoveFailureThreshold is a uint8, so no threshold exceeds it, and the
	// reputation penalty saturates far below it. Saturated rows are not
	// rewritten on later failures. Older rows may hold larger values.
	failureStreakSaturation = math.MaxUint8
)

type failureEvent struct {
	WorkspaceID       uint
	Success           bool
	AutoRemove        bool
	FailureThreshold  uint8
	FailureAction     string
	HasEligibleChecks bool
}

type failureResponse struct {
	removedWorkspaces map[uint]struct{}
	orphaned          []domain.Proxy
	err               error
}

type failureRequest struct {
	ctx     context.Context
	proxyID uint64
	events  []failureEvent
	resp    chan failureResponse
}

type failureTracker struct {
	requests chan *failureRequest
}

type failureKey struct {
	workspaceID uint
	proxyID     uint64
}

type failureIncrementEntry struct {
	request     *failureRequest
	workspaceID uint
	proxyID     uint64
	autoRemove  bool
	threshold   uint8
	action      string
}

type failurePair struct {
	workspaceID uint
	proxyID     uint64
}

type failureActionItem struct {
	request     *failureRequest
	workspaceID uint
	proxyID     uint64
	action      string
}

type failureActionBatch struct {
	requests []*failureRequest
	items    []failureActionItem
}

func (r *Runtime) processFailureEvents(ctx context.Context, proxyID uint64, events []failureEvent) (map[uint]struct{}, []domain.Proxy, error) {
	return r.failures.Submit(ctx, proxyID, events)
}

func newFailureTracker() *failureTracker {
	return &failureTracker{
		requests: make(chan *failureRequest, 1024),
	}
}

// Submit waits for batched failure-streak updates and any threshold action.
// Only eligible check cycles affect streaks. The returned map contains workspace
// IDs whose active management ended; orphaned routes have no active management
// left and can leave the queue. These results can accompany an error when some
// actions already committed, so callers must still apply them. Cancellation
// stops waiting but cannot roll back database work already started by the batch.
func (ft *failureTracker) Submit(ctx context.Context, proxyID uint64, events []failureEvent) (map[uint]struct{}, []domain.Proxy, error) {
	if len(events) == 0 {
		return nil, nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	req := &failureRequest{
		ctx:     ctx,
		proxyID: proxyID,
		events:  events,
		resp:    make(chan failureResponse, 1),
	}

	select {
	case ft.requests <- req:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}

	select {
	case res := <-req.resp:
		return res.removedWorkspaces, res.orphaned, res.err
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

// run batches requests until ctx ends. Requests already received are then
// processed before it returns, so stopping it after the workers that submit
// to it loses nothing. Triggered pause/delete actions run on a dedicated
// coalescing stage so healthy and sub-threshold checks never wait behind them.
func (ft *failureTracker) run(ctx context.Context) {
	actionCh := make(chan failureActionBatch, failureActionQueueDepth)
	var actionWG sync.WaitGroup
	actionWG.Add(1)
	go func() {
		defer actionWG.Done()
		ft.runActions(actionCh)
	}()
	defer func() {
		close(actionCh)
		actionWG.Wait()
	}()

	batch := make([]*failureRequest, 0, failureBatchMaxItems)
	var timer *time.Timer
	var timerC <-chan time.Time

	flush := func() {
		if len(batch) == 0 {
			return
		}
		items := make([]*failureRequest, len(batch))
		copy(items, batch)
		batch = batch[:0]
		ft.processBatch(items, actionCh)
	}

	for {
		select {
		case req := <-ft.requests:
			batch = append(batch, req)
			if len(batch) >= failureBatchMaxItems {
				if timer != nil {
					if !timer.Stop() {
						<-timer.C
					}
					timer = nil
					timerC = nil
				}
				flush()
				continue
			}
			if timer == nil {
				timer = time.NewTimer(failureBatchWindow)
				timerC = timer.C
			}
		case <-timerC:
			flush()
			timer = nil
			timerC = nil
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			for {
				select {
				case req := <-ft.requests:
					batch = append(batch, req)
					continue
				default:
				}
				break
			}
			flush()
			return
		}
	}
}

func (ft *failureTracker) processBatch(batch []*failureRequest, actionCh chan<- failureActionBatch) {
	active := make([]*failureRequest, 0, len(batch))
	for _, req := range batch {
		if req == nil {
			continue
		}
		if req.ctx == nil {
			req.ctx = context.Background()
		}
		select {
		case <-req.ctx.Done():
			req.respond(failureResponse{err: req.ctx.Err()})
		default:
			active = append(active, req)
		}
	}

	if len(active) == 0 {
		return
	}

	resetCandidates := make(map[uint][]uint64)
	var increments []failureIncrementEntry

	for _, req := range active {
		for _, event := range req.events {
			if !event.HasEligibleChecks {
				continue
			}
			if event.Success {
				resetCandidates[event.WorkspaceID] = append(resetCandidates[event.WorkspaceID], req.proxyID)
				continue
			}
			increments = append(increments, failureIncrementEntry{
				request:     req,
				workspaceID: event.WorkspaceID,
				proxyID:     req.proxyID,
				autoRemove:  event.AutoRemove,
				threshold:   event.FailureThreshold,
				action:      event.FailureAction,
			})
		}
	}

	if err := applyFailureResets(resetCandidates); err != nil {
		log.Error("reset proxy failure streak", "error", err)
		ft.failBatch(active, err)
		return
	}

	counts, err := applyFailureIncrements(increments)
	if err != nil {
		log.Error("increment proxy failure streak", "error", err)
		ft.failBatch(active, err)
		return
	}

	var actionItems []failureActionItem
	var hasAction map[*failureRequest]struct{}
	for _, entry := range increments {
		if !entry.autoRemove || entry.threshold == 0 {
			continue
		}
		if failureCount(counts, entry) < uint16(entry.threshold) {
			continue
		}
		if hasAction == nil {
			hasAction = make(map[*failureRequest]struct{})
		}
		hasAction[entry.request] = struct{}{}
		actionItems = append(actionItems, failureActionItem{
			request:     entry.request,
			workspaceID: entry.workspaceID,
			proxyID:     entry.proxyID,
			action:      entry.action,
		})
	}

	if len(actionItems) == 0 {
		for _, req := range active {
			req.respond(failureResponse{})
		}
		return
	}

	// Unblock every worker without a threshold action immediately, before any
	// pause or delete writes run.
	actionRequests := make([]*failureRequest, 0, len(hasAction))
	for _, req := range active {
		if _, ok := hasAction[req]; !ok {
			req.respond(failureResponse{})
			continue
		}
		actionRequests = append(actionRequests, req)
	}

	actionCh <- failureActionBatch{
		requests: actionRequests,
		items:    actionItems,
	}
}

// runActions drains triggered failure-action batches, coalescing any additional
// batches that queued while a previous transaction ran so bursts share one
// database transaction without adding timer latency under light load.
func (ft *failureTracker) runActions(actionCh <-chan failureActionBatch) {
	for first := range actionCh {
		requests := first.requests
		items := first.items
	drain:
		for len(items) < failureBatchMaxItems {
			select {
			case next, ok := <-actionCh:
				if !ok {
					break drain
				}
				requests = append(requests, next.requests...)
				items = append(items, next.items...)
			default:
				break drain
			}
		}
		ft.processActionBatch(requests, items)
	}
}

func (ft *failureTracker) processActionBatch(requests []*failureRequest, items []failureActionItem) {
	if len(requests) == 0 {
		return
	}

	dbRequests := make([]database.ManagedProxyFailureActionRequest, len(items))
	for i, item := range items {
		dbRequests[i] = database.ManagedProxyFailureActionRequest{
			WorkspaceID: item.workspaceID,
			ProxyID:     item.proxyID,
			Action:      item.action,
		}
	}

	res, actionErr := database.ApplyManagedProxyFailureActions(dbRequests)

	responses := make(map[*failureRequest]*failureResponse, len(requests))
	for _, req := range requests {
		responses[req] = &failureResponse{}
	}
	seenOrphanByReq := make(map[*failureRequest]map[uint64]struct{})
	countedPairs := make(map[database.ManagedProxyFailureActionKey]struct{}, len(res.Changed))
	var pausedCount, deletedCount int

	for _, item := range items {
		key := database.ManagedProxyFailureActionKey{WorkspaceID: item.workspaceID, ProxyID: item.proxyID}
		if _, ok := res.Changed[key]; !ok {
			continue
		}
		resp := responses[item.request]
		resp.markRemoved(item.workspaceID)
		if orphan, isInactive := res.Inactive[item.proxyID]; isInactive {
			seen := seenOrphanByReq[item.request]
			if seen == nil {
				seen = make(map[uint64]struct{}, 1)
				seenOrphanByReq[item.request] = seen
			}
			if _, dup := seen[orphan.ID]; !dup {
				seen[orphan.ID] = struct{}{}
				resp.orphaned = append(resp.orphaned, orphan)
			}
		}
		if _, counted := countedPairs[key]; !counted {
			countedPairs[key] = struct{}{}
			if (domain.Workspace{FailureAction: item.action}).EffectiveFailureAction() == domain.FailureActionDelete {
				deletedCount++
			} else {
				pausedCount++
			}
		}
	}

	if actionErr != nil {
		log.Error("apply managed proxy failure actions", "requested", len(items), "changed", len(res.Changed), "error", actionErr)
		for _, req := range requests {
			resp := responses[req]
			resp.err = actionErr
			req.respond(*resp)
		}
		return
	}
	if pausedCount > 0 || deletedCount > 0 {
		log.Info("applied managed proxy failure actions", "paused", pausedCount, "deleted", deletedCount, "orphaned", len(res.Inactive))
	}
	for _, req := range requests {
		req.respond(*responses[req])
	}
}

// failureCount reads an incremented streak. The increment skips rows already
// at failureStreakSaturation, so a missing row is treated as saturated rather
// than fetched again. The only other absent row is an ownership removed during
// the check, for which the failure action changes nothing.
func failureCount(counts map[failureKey]uint16, entry failureIncrementEntry) uint16 {
	if count, ok := counts[failureKey{workspaceID: entry.workspaceID, proxyID: entry.proxyID}]; ok {
		return count
	}
	return failureStreakSaturation
}

func (ft *failureTracker) failBatch(batch []*failureRequest, err error) {
	for _, req := range batch {
		if req == nil {
			continue
		}
		req.respond(failureResponse{err: err})
	}
}

func (req *failureRequest) respond(resp failureResponse) {
	select {
	case req.resp <- resp:
	case <-req.ctx.Done():
	default:
	}
}

func (resp *failureResponse) markRemoved(workspaceID uint) {
	if resp.removedWorkspaces == nil {
		resp.removedWorkspaces = make(map[uint]struct{})
	}
	resp.removedWorkspaces[workspaceID] = struct{}{}
}

func applyFailureResets(candidates map[uint][]uint64) error {
	if len(candidates) == 0 {
		return nil
	}
	if pg.DB == nil {
		return fmt.Errorf("database not initialised")
	}

	pairs := make([]failurePair, 0)
	for workspaceID, proxies := range candidates {
		for _, proxyID := range proxies {
			pairs = append(pairs, failurePair{workspaceID: workspaceID, proxyID: proxyID})
		}
	}

	for start := 0; start < len(pairs); start += failureSQLChunkSize {
		end := start + failureSQLChunkSize
		if end > len(pairs) {
			end = len(pairs)
		}
		if err := execResetChunk(pairs[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func execResetChunk(pairs []failurePair) error {
	if len(pairs) == 0 {
		return nil
	}

	db := pg.DB
	if db == nil {
		return fmt.Errorf("database not initialised")
	}

	if !isPostgresDialect(db) {
		for _, pair := range pairs {
			if err := db.Model(&domain.ManagedProxy{}).
				Where("workspace_id = ? AND proxy_id = ? AND consecutive_failures <> 0", pair.workspaceID, pair.proxyID).
				Update("consecutive_failures", 0).Error; err != nil {
				return err
			}
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), failureQueryTimeout)
	defer cancel()

	var builder strings.Builder
	args := make([]any, 0, len(pairs)*2)
	builder.WriteString("WITH targets(workspace_id, proxy_id) AS (VALUES ")
	argPos := 1
	for i, p := range pairs {
		if i > 0 {
			builder.WriteString(",")
		}
		builder.WriteString(fmt.Sprintf("($%d::bigint,$%d::bigint)", argPos, argPos+1))
		args = append(args, p.workspaceID, p.proxyID)
		argPos += 2
	}
	// Successful checks normally find an already-zero streak. Keep that case
	// from creating another tuple version and contending with ownership writes.
	builder.WriteString(")\nUPDATE user_proxies up SET consecutive_failures = 0 FROM targets WHERE up.workspace_id = targets.workspace_id AND up.proxy_id = targets.proxy_id AND up.consecutive_failures <> 0")

	return db.WithContext(ctx).Exec(builder.String(), args...).Error
}

func applyFailureIncrements(entries []failureIncrementEntry) (map[failureKey]uint16, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	if pg.DB == nil {
		return nil, fmt.Errorf("database not initialised")
	}

	counts := make(map[failureKey]uint16, len(entries))
	for start := 0; start < len(entries); start += failureSQLChunkSize {
		end := start + failureSQLChunkSize
		if end > len(entries) {
			end = len(entries)
		}
		chunk := entries[start:end]
		chunkCounts, err := execIncrementChunk(chunk)
		if err != nil {
			return nil, err
		}
		for key, val := range chunkCounts {
			counts[key] = val
		}
	}
	return counts, nil
}

func execIncrementChunk(entries []failureIncrementEntry) (map[failureKey]uint16, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	db := pg.DB
	if db == nil {
		return nil, fmt.Errorf("database not initialised")
	}
	if !isPostgresDialect(db) {
		return execIncrementChunkFallback(db, entries)
	}

	ctx, cancel := context.WithTimeout(context.Background(), failureQueryTimeout)
	defer cancel()

	var builder strings.Builder
	args := make([]any, 0, len(entries)*2)
	builder.WriteString("WITH updates(workspace_id, proxy_id) AS (VALUES ")
	argPos := 1
	for i, entry := range entries {
		if i > 0 {
			builder.WriteString(",")
		}
		builder.WriteString(fmt.Sprintf("($%d::bigint,$%d::bigint)", argPos, argPos+1))
		args = append(args, entry.workspaceID, entry.proxyID)
		argPos += 2
	}
	// Saturated streaks are left alone so dead routes stop creating row
	// versions. They are therefore absent from RETURNING; see failureCount.
	builder.WriteString(fmt.Sprintf(")\nUPDATE user_proxies up SET consecutive_failures = up.consecutive_failures + 1 FROM updates WHERE up.workspace_id = updates.workspace_id AND up.proxy_id = updates.proxy_id AND up.consecutive_failures < %d RETURNING up.workspace_id, up.proxy_id, up.consecutive_failures", failureStreakSaturation))

	var rows []struct {
		WorkspaceID         uint
		ProxyID             uint64
		ConsecutiveFailures uint16 `gorm:"column:consecutive_failures"`
	}

	if err := db.WithContext(ctx).Raw(builder.String(), args...).Scan(&rows).Error; err != nil {
		return nil, err
	}

	result := make(map[failureKey]uint16, len(rows))
	for _, row := range rows {
		result[failureKey{workspaceID: row.WorkspaceID, proxyID: row.ProxyID}] = row.ConsecutiveFailures
	}
	return result, nil
}

func execIncrementChunkFallback(db *gorm.DB, entries []failureIncrementEntry) (map[failureKey]uint16, error) {
	result := make(map[failureKey]uint16, len(entries))
	for _, entry := range entries {
		var pair domain.ManagedProxy
		err := db.
			Select("consecutive_failures").
			Where("workspace_id = ? AND proxy_id = ?", entry.workspaceID, entry.proxyID).
			First(&pair).Error
		if err != nil {
			return nil, err
		}
		key := failureKey{workspaceID: entry.workspaceID, proxyID: entry.proxyID}
		if pair.ConsecutiveFailures >= failureStreakSaturation {
			result[key] = pair.ConsecutiveFailures
			continue
		}
		newVal := pair.ConsecutiveFailures + 1
		if err := db.Model(&domain.ManagedProxy{}).
			Where("workspace_id = ? AND proxy_id = ?", entry.workspaceID, entry.proxyID).
			Update("consecutive_failures", newVal).Error; err != nil {
			return nil, err
		}
		result[key] = newVal
	}
	return result, nil
}

func isPostgresDialect(db *gorm.DB) bool {
	if db == nil || db.Dialector == nil {
		return false
	}
	name := strings.ToLower(db.Dialector.Name())
	return name == "postgres" || name == "postgresql"
}

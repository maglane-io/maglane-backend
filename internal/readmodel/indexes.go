package readmodel

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"maglane/internal/domain"
	"maglane/internal/evidence"
	"maglane/internal/platform/pg"
	"maglane/internal/platform/schema"
	"maglane/internal/support"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
)

const (
	defaultReadModelRefreshIntervalSeconds = 5
	defaultReadModelRefreshBatchSize       = 5000
	defaultReadModelRefreshMaxBatches      = 4
	defaultReadModelRefreshTimeoutSeconds  = 30
	readModelDrainRetryDelay               = 250 * time.Millisecond
	readModelRefreshStageOwnerDiscovery    = 1
	readModelRefreshStageProjection        = 2
	readModelRefreshStageSourceLookup      = 3
	envReadModelRefreshIntervalSeconds     = "READ_MODEL_REFRESH_INTERVAL_SECONDS"
	envReadModelRefreshBatchSize           = "READ_MODEL_REFRESH_BATCH_SIZE"
	envReadModelRefreshMaxBatches          = "READ_MODEL_REFRESH_MAX_BATCHES"
	envReadModelRefreshTimeoutSeconds      = "READ_MODEL_REFRESH_TIMEOUT_SECONDS"
)

var (
	readModelDirtyMu       sync.Mutex
	readModelFlushMu       sync.Mutex
	readModelDirtyProxyIDs = make(map[uint64]struct{})
	readModelDirtyRound    []uint64 // remaining sorted IDs from one closed dirty set
	sourceStatsDirtyMu     sync.Mutex
	sourceStatsDirty       = make(map[sourceStatsKey]struct{})
)

type sourceStatsKey struct {
	WorkspaceID  uint
	ScrapeSiteID uint64
}

// WorkspaceProxyPair identifies one workspace's management of one route.
type WorkspaceProxyPair struct {
	WorkspaceID uint
	ProxyID     uint64
}

// hasTable reports whether a table exists in the current schema. GORM's
// Migrator.HasTable drops the error of the same catalog query, so a failed
// lookup would pass for a missing table and its refresh for finished work.
func hasTable(db *gorm.DB, table string) (bool, error) {
	query := `SELECT count(*) FROM information_schema.tables
WHERE table_schema = CURRENT_SCHEMA() AND table_name = ? AND table_type = 'BASE TABLE'`
	if !pg.IsPostgresDialect(db) {
		query = `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?`
	}
	var count int64
	if err := db.Raw(query, table).Scan(&count).Error; err != nil {
		if ctxErr := db.Statement.Context.Err(); ctxErr != nil {
			return false, ctxErr
		}
		return false, fmt.Errorf("read model: look up table %s: %w", table, err)
	}
	return count > 0, nil
}

func EnsureReadModelBackfill(db *gorm.DB) error {
	if db == nil || !pg.IsPostgresDialect(db) {
		return nil
	}

	if err := schema.EnsureReadModelSchema(db); err != nil {
		return err
	}

	hasIndex, err := hasTable(db, "user_proxy_filter_indexes")
	if err != nil {
		return err
	}
	if hasIndex {
		var count int64
		if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Count(&count).Error; err != nil {
			return fmt.Errorf("read model: count proxy filter index: %w", err)
		}
		var missingHosts int64
		if count > 0 {
			if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).
				Where("host IS NULL OR BTRIM(host) = ''").
				Count(&missingHosts).Error; err != nil {
				return fmt.Errorf("read model: count missing proxy hosts: %w", err)
			}
		}
		if count == 0 || missingHosts > 0 {
			if err := refreshAllWorkspaceProxyFilterIndexes(db); err != nil {
				return err
			}
			log.Info("Proxy filter read model backfilled")
		}
	}

	hasSourceStats, err := hasTable(db, "user_scrape_source_stats")
	if err != nil {
		return err
	}
	if hasSourceStats {
		var count int64
		if err := db.Model(&domain.WorkspaceScrapeSourceStat{}).Count(&count).Error; err != nil {
			return fmt.Errorf("read model: count scrape-source stats: %w", err)
		}
		if count == 0 {
			if err := refreshAllWorkspaceScrapeSourceStats(db); err != nil {
				return err
			}
			log.Info("Scrape-source stats read model backfilled")
		}
	}

	return finalizeReadModelHostSchema(db)
}

func finalizeReadModelHostSchema(db *gorm.DB) error {
	if db == nil || !pg.IsPostgresDialect(db) {
		return nil
	}
	if exists, err := hasTable(db, "user_proxy_filter_indexes"); err != nil || !exists {
		return err
	}

	var missing int64
	if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Where("host IS NULL OR BTRIM(host) = ''").Count(&missing).Error; err != nil {
		return fmt.Errorf("read model: verify proxy hosts: %w", err)
	}
	if missing > 0 {
		return fmt.Errorf("read model: %d proxy rows have no host", missing)
	}

	stmts := []string{
		`DROP INDEX IF EXISTS idx_user_proxy_filter_ip_int`,
		`ALTER TABLE user_proxy_filter_indexes ALTER COLUMN host SET NOT NULL`,
		`ALTER TABLE user_proxy_filter_indexes ALTER COLUMN ip_address DROP NOT NULL`,
		`ALTER TABLE user_proxy_filter_indexes DROP COLUMN IF EXISTS ip`,
		`ALTER TABLE user_proxy_filter_indexes DROP COLUMN IF EXISTS ip_int`,
	}
	for _, stmt := range stmts {
		if err := db.Exec(stmt).Error; err != nil {
			return fmt.Errorf("read model host schema: %w", err)
		}
	}

	return nil
}

func QueueReadModelRefreshForProxyIDs(proxyIDs []uint64) {
	if len(proxyIDs) == 0 {
		return
	}

	readModelDirtyMu.Lock()
	for _, proxyID := range proxyIDs {
		if proxyID != 0 {
			// An unseen ID in the closed round will read authoritative state
			// after this committed invalidation. Coalesce it there. Popped IDs
			// are in flight and must retain another notification in the map.
			next := sort.Search(len(readModelDirtyRound), func(i int) bool { return readModelDirtyRound[i] >= proxyID })
			if next < len(readModelDirtyRound) && readModelDirtyRound[next] == proxyID {
				continue
			}
			readModelDirtyProxyIDs[proxyID] = struct{}{}
		}
	}
	readModelDirtyMu.Unlock()

}

func StartReadModelRefreshRoutine(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	interval := readModelRefreshInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var sourcesWG sync.WaitGroup
	sourcesWG.Add(1)
	go func() {
		defer sourcesWG.Done()
		runSourceStatsRefresh(ctx)
	}()

	for {
		select {
		case <-ctx.Done():
			// A canceled source query can requeue its batch. Join it before
			// the proxy drain generates the final source invalidations.
			sourcesWG.Wait()
			drainReadModelRefreshes(context.Background())
			return
		case <-ticker.C:
			flushReadModelDirtyProxyIDs(ctx, false)
		}
	}
}

func drainReadModelRefreshes(ctx context.Context) {
	for {
		flushReadModelDirtyProxyIDs(ctx, true)
		proxyPending := readModelProxyWorkPending()
		if !proxyPending {
			for flushDirtySourceStats(ctx) {
			}
		}
		sourceStatsDirtyMu.Lock()
		sourcePending := len(sourceStatsDirty) > 0
		sourceStatsDirtyMu.Unlock()
		if !proxyPending && !sourcePending {
			return
		}
		// A bounded query can fail or time out and requeue its batch. Keep the
		// worker active so Runtime.Shutdown cannot report a successful drain.
		// Its outer deadline remains responsible for reporting unresolved work.
		timer := time.NewTimer(readModelDrainRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func flushReadModelDirtyProxyIDs(ctx context.Context, drainAll bool) {
	// Runtime has one projection worker. Serialize direct invocations as well
	// so two flushes cannot consume the same retained prefix concurrently.
	readModelFlushMu.Lock()
	defer readModelFlushMu.Unlock()
	if pg.DB == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	maxBatches := readModelRefreshMaxBatches()
	for processed := 0; drainAll || processed < maxBatches; processed++ {
		refreshTimeout := readModelRefreshTimeout()
		batchCtx, cancel := context.WithTimeout(ctx, refreshTimeout)
		db := pg.DB.WithContext(batchCtx)
		var ownerDuration time.Duration
		readModelDirtyMu.Lock()
		batch := readModelPendingBatch
		readModelDirtyMu.Unlock()
		if batch == nil {
			proxyIDs := popDirtyReadModelProxyIDs(readModelProjectionPairBudget())
			if len(proxyIDs) == 0 {
				cancel()
				return
			}
			ownerStart := time.Now()
			pairs, err := loadReadModelProjectionPairs(db, proxyIDs)
			ownerDuration = time.Since(ownerStart)
			if err == nil {
				err = batchCtx.Err()
			}
			if err != nil {
				cancel()
				requeueDirtyReadModelProxyIDs(proxyIDs)
				log.Warn("read model refresh: owner discovery failed", "error", err, "count", len(proxyIDs),
					"stage", readModelRefreshStageOwnerDiscovery, "cursor", 0, "attempted_pairs", 0, "owner_ms", ownerDuration.Milliseconds())
				return
			}
			batch = &readModelProjectionBatch{proxyIDs: proxyIDs, pairs: pairs}
			readModelDirtyMu.Lock()
			readModelPendingBatch = batch
			readModelDirtyMu.Unlock()
		}
		start := time.Now()
		readModelDirtyMu.Lock()
		prefixStart := batch.next
		end := batch.prefixEnd(readModelProjectionPairBudget())
		readModelDirtyMu.Unlock()
		err := refreshWorkspaceProxyFilterPairs(db, batch.pairs[prefixStart:end])
		projectionDuration := time.Since(start)
		failureMessage := "read model refresh: proxy filter index failed"
		if err == nil {
			err = batchCtx.Err()
			failureMessage = "read model refresh: batch canceled"
		}
		if err != nil {
			readModelDirtyMu.Lock()
			batch.window.failed()
			batch.retainDeadlinePrefix(ctx.Err(), batchCtx.Err(), err, prefixStart, end)
			retryEnd, retryWidth := batch.retryEnd, batch.retryWidth
			readModelDirtyMu.Unlock()
			cancel()
			log.Warn(failureMessage, "error", err, "count", end-prefixStart,
				"stage", readModelRefreshStageProjection, "cursor", prefixStart, "attempted_pairs", end-prefixStart,
				"owner_pairs", len(batch.pairs), "retry_end", retryEnd, "retry_pair_limit", retryWidth,
				"owner_ms", ownerDuration.Milliseconds(), "projection_ms", projectionDuration.Milliseconds())
			return
		}
		readModelDirtyMu.Lock()
		batch.commitPrefix(end)
		if batch.retryEnd == 0 {
			batch.window.committed(end-prefixStart, projectionDuration, refreshTimeout, readModelProjectionPairBudget())
		}
		retryEnd, retryWidth := batch.retryEnd, batch.retryWidth
		readModelDirtyMu.Unlock()
		var sourceDuration time.Duration
		if end == len(batch.pairs) {
			sourceStart := time.Now()
			err := refreshWorkspaceScrapeSourceStatsForProxyIDs(db, batch.proxyIDs)
			sourceDuration = time.Since(sourceStart)
			if err != nil {
				cancel()
				log.Warn("read model refresh: scrape-source stats failed", "error", err, "count", len(batch.proxyIDs),
					"stage", readModelRefreshStageSourceLookup, "cursor", end, "attempted_pairs", 0,
					"owner_pairs", len(batch.pairs), "retry_end", retryEnd, "retry_pair_limit", retryWidth,
					"owner_ms", ownerDuration.Milliseconds(), "projection_ms", projectionDuration.Milliseconds(), "source_ms", sourceDuration.Milliseconds())
				return
			}
			if err := batchCtx.Err(); err != nil {
				cancel()
				log.Warn("read model refresh: source lookup canceled", "error", err, "count", len(batch.proxyIDs),
					"stage", readModelRefreshStageSourceLookup, "cursor", end, "attempted_pairs", 0, "owner_pairs", len(batch.pairs),
					"owner_ms", ownerDuration.Milliseconds(), "projection_ms", projectionDuration.Milliseconds(), "source_ms", sourceDuration.Milliseconds())
				return
			}
			readModelDirtyMu.Lock()
			readModelPendingBatch = nil
			readModelDirtyMu.Unlock()
		}
		cancel()
		stage := readModelRefreshStageProjection
		if end == prefixStart {
			stage = readModelRefreshStageSourceLookup
		}
		log.Debug("Read models refreshed", "pair_count", end-prefixStart, "duration", time.Since(start),
			"stage", stage, "cursor", end, "attempted_pairs", end-prefixStart,
			"owner_pairs", len(batch.pairs), "retry_end", retryEnd, "retry_pair_limit", retryWidth,
			"owner_ms", ownerDuration.Milliseconds(), "projection_ms", projectionDuration.Milliseconds(), "source_ms", sourceDuration.Milliseconds())
	}
}

func popDirtyReadModelProxyIDs(limit int) []uint64 {
	if limit <= 0 {
		limit = defaultReadModelRefreshBatchSize
	}

	readModelDirtyMu.Lock()
	defer readModelDirtyMu.Unlock()

	if len(readModelDirtyRound) == 0 {
		if len(readModelDirtyProxyIDs) == 0 {
			return nil
		}
		// Drain a closed set in route order so consecutive statements can reuse
		// nearby ownership/projection index pages. Invalidations outside its
		// unseen suffix stay in the map, including changes to an in-flight route.
		readModelDirtyRound = make([]uint64, 0, len(readModelDirtyProxyIDs))
		for proxyID := range readModelDirtyProxyIDs {
			readModelDirtyRound = append(readModelDirtyRound, proxyID)
		}
		clear(readModelDirtyProxyIDs)
		sort.Slice(readModelDirtyRound, func(i, j int) bool { return readModelDirtyRound[i] < readModelDirtyRound[j] })
	}
	count := min(limit, len(readModelDirtyRound))
	// The retained owner batch must not keep an exhausted million-ID backing
	// array alive. This is the same bounded ID allocation as the old map pop.
	proxyIDs := append([]uint64(nil), readModelDirtyRound[:count]...)
	readModelDirtyRound = readModelDirtyRound[count:]
	if len(readModelDirtyRound) == 0 {
		readModelDirtyRound = nil
	}
	return proxyIDs
}

func requeueDirtyReadModelProxyIDs(proxyIDs []uint64) {
	if len(proxyIDs) == 0 {
		return
	}

	readModelDirtyMu.Lock()
	for _, proxyID := range proxyIDs {
		if proxyID != 0 {
			readModelDirtyProxyIDs[proxyID] = struct{}{}
		}
	}
	readModelDirtyMu.Unlock()
}

func readModelRefreshInterval() time.Duration {
	seconds := support.GetEnvInt(envReadModelRefreshIntervalSeconds, defaultReadModelRefreshIntervalSeconds)
	if seconds <= 0 {
		seconds = defaultReadModelRefreshIntervalSeconds
	}
	return time.Duration(seconds) * time.Second
}

func readModelRefreshBatchSize() int {
	size := support.GetEnvInt(envReadModelRefreshBatchSize, defaultReadModelRefreshBatchSize)
	if size <= 0 {
		return defaultReadModelRefreshBatchSize
	}
	return size
}

func readModelRefreshMaxBatches() int {
	maxBatches := support.GetEnvInt(envReadModelRefreshMaxBatches, defaultReadModelRefreshMaxBatches)
	if maxBatches <= 0 {
		return defaultReadModelRefreshMaxBatches
	}
	return maxBatches
}

func readModelRefreshTimeout() time.Duration {
	seconds := support.GetEnvInt(envReadModelRefreshTimeoutSeconds, defaultReadModelRefreshTimeoutSeconds)
	if seconds <= 0 {
		seconds = defaultReadModelRefreshTimeoutSeconds
	}
	return time.Duration(seconds) * time.Second
}

func refreshAllWorkspaceProxyFilterIndexes(db *gorm.DB) error {
	return refreshAllWorkspaceProxyFilterIndexesBounded(db)
}

func refreshWorkspaceProxyFilterIndexesForProxyIDs(tx *gorm.DB, proxyIDs []uint64) error {
	if tx == nil || len(proxyIDs) == 0 {
		return nil
	}
	for start := 0; start < len(proxyIDs); start += pg.DeleteChunkSize {
		end := min(start+pg.DeleteChunkSize, len(proxyIDs))
		pairs, err := loadReadModelProjectionPairs(tx, proxyIDs[start:end])
		if err != nil {
			return err
		}
		for next := 0; next < len(pairs); next += readModelProjectionPairBudget() {
			if err := refreshWorkspaceProxyFilterPairs(tx, pairs[next:min(next+readModelProjectionPairBudget(), len(pairs))]); err != nil {
				return err
			}
		}
	}
	return tx.Statement.Context.Err()
}

func RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(tx *gorm.DB, workspaceID uint, proxyIDs []uint64) error {
	if workspaceID == 0 || len(proxyIDs) == 0 {
		return nil
	}
	if tx == nil {
		return nil
	}
	for start := 0; start < len(proxyIDs); start += pg.DeleteChunkSize {
		end := start + pg.DeleteChunkSize
		if end > len(proxyIDs) {
			end = len(proxyIDs)
		}
		if err := RefreshWorkspaceProxyFilterIndexes(tx, "WHERE up.workspace_id = ? AND up.proxy_id IN ?", workspaceID, proxyIDs[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// MarkWorkspaceProxyFilterIndexesPaused updates existing proxy filter index rows
// to paused in primary-key order without rejoining evidence or metadata. Any
// pairs without an index row yet fall back to the full projection query.
// Callers must verify that user_proxy_filter_indexes exists before calling.
func MarkWorkspaceProxyFilterIndexesPaused(tx *gorm.DB, pairs []WorkspaceProxyPair, pauseReason string) error {
	if tx == nil || len(pairs) == 0 {
		return nil
	}
	if !pg.IsPostgresDialect(tx) {
		byWorkspace := groupWorkspaceProxyPairs(pairs)
		for _, wsID := range sortedWorkspaceIDs(byWorkspace) {
			ids := byWorkspace[wsID]
			for start := 0; start < len(ids); start += pg.DeleteChunkSize {
				chunk := ids[start:min(start+pg.DeleteChunkSize, len(ids))]
				if err := tx.Model(&domain.WorkspaceProxyFilterIndex{}).
					Where("workspace_id = ? AND proxy_id IN ?", wsID, chunk).
					Updates(map[string]any{
						"state":        domain.ManagedProxyStatePaused,
						"pause_reason": pauseReason,
					}).Error; err != nil {
					return fmt.Errorf("read model: mark paused proxy filter index: %w", err)
				}
			}
		}
		return nil
	}

	for start := 0; start < len(pairs); start += pg.DeleteChunkSize {
		chunk := pairs[start:min(start+pg.DeleteChunkSize, len(pairs))]
		wsIDs, proxyIDs := splitWorkspaceProxyPairs(chunk)
		var updated []WorkspaceProxyPair
		if err := tx.Raw(`
WITH req(workspace_id, proxy_id) AS MATERIALIZED (
	SELECT workspace_id, proxy_id
	FROM unnest(CAST(? AS bigint[]), CAST(? AS bigint[])) AS t(workspace_id, proxy_id)
),
locked AS MATERIALIZED (
	SELECT idx.workspace_id, idx.proxy_id
	FROM req
	JOIN user_proxy_filter_indexes idx
	  ON idx.workspace_id = req.workspace_id
	 AND idx.proxy_id = req.proxy_id
	ORDER BY idx.workspace_id, idx.proxy_id
	FOR UPDATE OF idx
)
UPDATE user_proxy_filter_indexes idx
SET state = ?, pause_reason = ?, updated_at = CURRENT_TIMESTAMP
FROM locked
WHERE idx.workspace_id = locked.workspace_id
  AND idx.proxy_id = locked.proxy_id
RETURNING idx.workspace_id, idx.proxy_id
`, pg.UintArrayLiteral(wsIDs), pg.Uint64ArrayLiteral(proxyIDs), domain.ManagedProxyStatePaused, pauseReason).Scan(&updated).Error; err != nil {
			return fmt.Errorf("read model: mark paused proxy filter index: %w", err)
		}
		if len(updated) == len(chunk) {
			continue
		}
		updatedSet := make(map[WorkspaceProxyPair]struct{}, len(updated))
		for _, pair := range updated {
			updatedSet[pair] = struct{}{}
		}
		missing := make([]readModelProjectionPair, 0, len(chunk)-len(updated))
		for _, pair := range chunk {
			if _, ok := updatedSet[pair]; !ok {
				missing = append(missing, readModelProjectionPair{WorkspaceID: pair.WorkspaceID, ProxyID: pair.ProxyID})
			}
		}
		if err := refreshWorkspaceProxyFilterPairs(tx, missing); err != nil {
			return err
		}
	}
	return nil
}

// DeleteWorkspaceProxyFilterIndexPairs removes proxy filter index rows for the
// given pairs in primary-key order. Callers must verify that
// user_proxy_filter_indexes exists before calling.
func DeleteWorkspaceProxyFilterIndexPairs(tx *gorm.DB, pairs []WorkspaceProxyPair) error {
	if tx == nil || len(pairs) == 0 {
		return nil
	}
	if !pg.IsPostgresDialect(tx) {
		byWorkspace := groupWorkspaceProxyPairs(pairs)
		for _, wsID := range sortedWorkspaceIDs(byWorkspace) {
			ids := byWorkspace[wsID]
			for start := 0; start < len(ids); start += pg.DeleteChunkSize {
				chunk := ids[start:min(start+pg.DeleteChunkSize, len(ids))]
				if err := tx.Where("workspace_id = ? AND proxy_id IN ?", wsID, chunk).
					Delete(&domain.WorkspaceProxyFilterIndex{}).Error; err != nil {
					return fmt.Errorf("read model: delete proxy filter index pairs: %w", err)
				}
			}
		}
		return nil
	}

	for start := 0; start < len(pairs); start += pg.DeleteChunkSize {
		chunk := pairs[start:min(start+pg.DeleteChunkSize, len(pairs))]
		wsIDs, proxyIDs := splitWorkspaceProxyPairs(chunk)
		if err := tx.Exec(`
WITH req(workspace_id, proxy_id) AS MATERIALIZED (
	SELECT workspace_id, proxy_id
	FROM unnest(CAST(? AS bigint[]), CAST(? AS bigint[])) AS t(workspace_id, proxy_id)
),
locked AS MATERIALIZED (
	SELECT idx.workspace_id, idx.proxy_id
	FROM req
	JOIN user_proxy_filter_indexes idx
	  ON idx.workspace_id = req.workspace_id
	 AND idx.proxy_id = req.proxy_id
	ORDER BY idx.workspace_id, idx.proxy_id
	FOR UPDATE OF idx
)
DELETE FROM user_proxy_filter_indexes idx
USING locked
WHERE idx.workspace_id = locked.workspace_id
  AND idx.proxy_id = locked.proxy_id
`, pg.UintArrayLiteral(wsIDs), pg.Uint64ArrayLiteral(proxyIDs)).Error; err != nil {
			return fmt.Errorf("read model: delete proxy filter index pairs: %w", err)
		}
	}
	return nil
}

func splitWorkspaceProxyPairs(pairs []WorkspaceProxyPair) ([]uint, []uint64) {
	wsIDs := make([]uint, len(pairs))
	proxyIDs := make([]uint64, len(pairs))
	for i, pair := range pairs {
		wsIDs[i] = pair.WorkspaceID
		proxyIDs[i] = pair.ProxyID
	}
	return wsIDs, proxyIDs
}

func groupWorkspaceProxyPairs(pairs []WorkspaceProxyPair) map[uint][]uint64 {
	byWorkspace := make(map[uint][]uint64)
	for _, pair := range pairs {
		byWorkspace[pair.WorkspaceID] = append(byWorkspace[pair.WorkspaceID], pair.ProxyID)
	}
	return byWorkspace
}

func sortedWorkspaceIDs(byWorkspace map[uint][]uint64) []uint {
	ids := make([]uint, 0, len(byWorkspace))
	for wsID := range byWorkspace {
		ids = append(ids, wsID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func RefreshWorkspaceProxyFilterIndexes(tx *gorm.DB, where string, args ...interface{}) error {
	if tx == nil {
		return nil
	}
	if exists, err := hasTable(tx, "user_proxy_filter_indexes"); err != nil || !exists {
		return err
	}

	return refreshWorkspaceProxyFilterScope(tx, `SELECT up.workspace_id, up.proxy_id, up.state, up.pause_reason FROM user_proxies up `+where, args...)
}

func refreshWorkspaceProxyFilterScope(tx *gorm.DB, scope string, args ...interface{}) error {
	query := `
WITH scope AS MATERIALIZED (
	` + scope + `
),
metadata AS MATERIALIZED (
	SELECT p.*, pr.label AS reputation_label, pr.score AS reputation_score
	FROM (SELECT DISTINCT proxy_id FROM scope) c
	JOIN LATERAL (
		SELECT p.id, p.host, p.ip_address, p.port, p.country, p.estimated_type
		FROM proxies p WHERE p.id = c.proxy_id OFFSET 0
	) p ON TRUE
	LEFT JOIN LATERAL (
		SELECT pr.label, pr.score FROM proxy_reputations pr
		WHERE pr.proxy_id = p.id AND pr.kind = 'overall' OFFSET 0
	) pr ON TRUE
),
evidence AS MATERIALIZED (
	SELECT pls.*, s.workspace_id AS checking_workspace_id
	FROM scope s
	JOIN workspaces w ON w.id = s.workspace_id
	JOIN LATERAL (
		SELECT l.*
		FROM proxy_latest_statistics l
		WHERE l.proxy_id = s.proxy_id
			AND l.workspace_id = CASE WHEN w.checker_generation = 0 THEN 0 ELSE s.workspace_id END
		OFFSET 0
	) pls ON TRUE
	LEFT JOIN LATERAL (
		SELECT cp.config_id FROM proxy_checker_plans cp
		WHERE cp.workspace_id = s.workspace_id AND cp.proxy_id = s.proxy_id AND cp.protocol_id = pls.protocol_id
		OFFSET 0
	) cp ON TRUE
	WHERE w.checker_generation = 0
		OR (w.checker_generation > 0 AND pls.config_id = COALESCE(cp.config_id,
			CASE pls.protocol_id WHEN 1 THEN w.checker_http_config_id WHEN 2 THEN w.checker_https_config_id WHEN 3 THEN w.checker_socks4_config_id WHEN 4 THEN w.checker_socks5_config_id ELSE 0 END) AND pls.config_id > 0)
),
latest AS (
	SELECT checking_workspace_id, proxy_id, level_id, response_time, attempt, checked_at
	FROM (
		SELECT
			pls.checking_workspace_id,
			pls.proxy_id,
			pls.level_id,
			COALESCE(pls.response_time, 0) AS response_time,
			COALESCE(pls.attempt, 0) AS attempt,
			pls.checked_at,
			ROW_NUMBER() OVER (PARTITION BY pls.checking_workspace_id, pls.proxy_id ORDER BY pls.checked_at DESC, pls.statistic_id DESC) AS row_num
		FROM evidence pls
	) ranked
	WHERE row_num = 1
),
health AS (
	SELECT
		pls.checking_workspace_id,
		pls.proxy_id,
		ROUND(100.0 * AVG(CASE WHEN pls.alive THEN 1 ELSE 0 END)::numeric, 1)::real AS health_overall,
		MAX(CASE WHEN LOWER(proto.name) = 'http' THEN CASE WHEN pls.alive THEN 100.0 ELSE 0.0 END END)::real AS health_http,
		MAX(CASE WHEN LOWER(proto.name) = 'https' THEN CASE WHEN pls.alive THEN 100.0 ELSE 0.0 END END)::real AS health_https,
		MAX(CASE WHEN LOWER(proto.name) = 'socks4' THEN CASE WHEN pls.alive THEN 100.0 ELSE 0.0 END END)::real AS health_socks4,
		MAX(CASE WHEN LOWER(proto.name) = 'socks5' THEN CASE WHEN pls.alive THEN 100.0 ELSE 0.0 END END)::real AS health_socks5,
		BOOL_OR(pls.alive AND LOWER(proto.name) = 'http') AS alive_http,
		BOOL_OR(pls.alive AND LOWER(proto.name) = 'https') AS alive_https,
		BOOL_OR(pls.alive AND LOWER(proto.name) = 'socks4') AS alive_socks4,
		BOOL_OR(pls.alive AND LOWER(proto.name) = 'socks5') AS alive_socks5
	FROM evidence pls
	JOIN protocols proto ON proto.id = pls.protocol_id
	GROUP BY pls.checking_workspace_id, pls.proxy_id
),
rows AS (
	SELECT
		up.workspace_id,
		p.id AS proxy_id,
		up.state,
		up.pause_reason,
		p.host,
		p.ip_address,
		p.port,
		COALESCE(NULLIF(TRIM(p.country), ''), 'N/A') AS country,
		COALESCE(NULLIF(TRIM(p.estimated_type), ''), 'N/A') AS estimated_type,
		COALESCE(al.name, 'N/A') AS anonymity_level,
		COALESCE(health.health_overall, 0) > 0 AS alive,
		COALESCE(latest.checked_at, '0001-01-01 00:00:00'::timestamp) AS latest_check,
		COALESCE(latest.response_time, 0) AS response_time,
		COALESCE(latest.attempt, 0)::smallint AS attempt,
		health.health_overall,
		health.health_http,
		health.health_https,
		health.health_socks4,
		health.health_socks5,
		COALESCE(health.alive_http, FALSE) AS alive_http,
		COALESCE(health.alive_https, FALSE) AS alive_https,
		COALESCE(health.alive_socks4, FALSE) AS alive_socks4,
		COALESCE(health.alive_socks5, FALSE) AS alive_socks5,
		LOWER(COALESCE(NULLIF(p.reputation_label, ''), 'unknown')) AS reputation_label,
		p.reputation_score::real AS reputation_score
	FROM scope up
	JOIN metadata p ON p.id = up.proxy_id
	LEFT JOIN latest ON latest.proxy_id = p.id AND latest.checking_workspace_id = up.workspace_id
	LEFT JOIN anonymity_levels al ON al.id = latest.level_id
	LEFT JOIN health ON health.proxy_id = p.id AND health.checking_workspace_id = up.workspace_id
),
changed AS MATERIALIZED (
	SELECT rows.*, existing.proxy_id IS NOT NULL AS projected
	FROM rows
	LEFT JOIN user_proxy_filter_indexes existing
		ON existing.workspace_id = rows.workspace_id AND existing.proxy_id = rows.proxy_id
	WHERE ROW(
			existing.state, existing.pause_reason, existing.host,
			existing.ip_address, existing.port, existing.country,
			existing.estimated_type, existing.anonymity_level, existing.alive,
			existing.latest_check, existing.response_time, existing.attempt,
			existing.health_overall, existing.health_http, existing.health_https,
			existing.health_socks4, existing.health_socks5, existing.alive_http,
			existing.alive_https, existing.alive_socks4, existing.alive_socks5,
			existing.reputation_label, existing.reputation_score
		) IS DISTINCT FROM ROW(
			rows.state, rows.pause_reason, rows.host,
			rows.ip_address, rows.port, rows.country,
			rows.estimated_type, rows.anonymity_level, rows.alive,
			rows.latest_check, rows.response_time, rows.attempt,
			rows.health_overall, rows.health_http, rows.health_https,
			rows.health_socks4, rows.health_socks5, rows.alive_http,
			rows.alive_https, rows.alive_socks4, rows.alive_socks5,
			rows.reputation_label, rows.reputation_score
		)
),
inserting AS MATERIALIZED (
	SELECT w.id
	FROM (SELECT DISTINCT workspace_id FROM changed WHERE NOT projected ORDER BY workspace_id) c
	JOIN LATERAL (SELECT w.id FROM workspaces w WHERE w.id = c.workspace_id FOR KEY SHARE) w ON TRUE
),
insertable AS MATERIALIZED (
	SELECT up.workspace_id, up.proxy_id
	FROM (
		SELECT workspace_id, proxy_id FROM changed
		WHERE NOT projected AND (SELECT COUNT(*) FROM inserting) >= 0
		ORDER BY workspace_id, proxy_id
	) c
	JOIN LATERAL (
		SELECT up.workspace_id, up.proxy_id FROM user_proxies up
		WHERE up.workspace_id = c.workspace_id AND up.proxy_id = c.proxy_id
		FOR KEY SHARE
	) up ON TRUE
),
updatable AS MATERIALIZED (
	SELECT ufi.workspace_id, ufi.proxy_id
	FROM (
		SELECT workspace_id, proxy_id FROM changed
		WHERE projected AND (SELECT COUNT(*) FROM insertable) >= 0
		ORDER BY workspace_id, proxy_id
	) c
	JOIN LATERAL (
		SELECT ufi.workspace_id, ufi.proxy_id FROM user_proxy_filter_indexes ufi
		WHERE ufi.workspace_id = c.workspace_id AND ufi.proxy_id = c.proxy_id
		FOR NO KEY UPDATE
	) ufi ON TRUE
)
INSERT INTO user_proxy_filter_indexes (
	workspace_id, proxy_id, state, pause_reason, host, ip_address, port,
	country, estimated_type, anonymity_level,
	alive, latest_check, response_time, attempt,
	health_overall, health_http, health_https, health_socks4, health_socks5,
	alive_http, alive_https, alive_socks4, alive_socks5,
	reputation_label, reputation_score, updated_at
)
SELECT
	workspace_id, proxy_id, state, pause_reason, host, ip_address, port,
	country, estimated_type, anonymity_level,
	alive, latest_check, response_time, attempt,
	health_overall, health_http, health_https, health_socks4, health_socks5,
	alive_http, alive_https, alive_socks4, alive_socks5,
	reputation_label, reputation_score, CURRENT_TIMESTAMP
FROM changed
JOIN (SELECT * FROM insertable UNION ALL SELECT * FROM updatable) writable USING (workspace_id, proxy_id)
ORDER BY workspace_id, proxy_id
ON CONFLICT (workspace_id, proxy_id) DO UPDATE SET
	state = EXCLUDED.state,
	pause_reason = EXCLUDED.pause_reason,
	host = EXCLUDED.host,
	ip_address = EXCLUDED.ip_address,
	port = EXCLUDED.port,
	country = EXCLUDED.country,
	estimated_type = EXCLUDED.estimated_type,
	anonymity_level = EXCLUDED.anonymity_level,
	alive = EXCLUDED.alive,
	latest_check = EXCLUDED.latest_check,
	response_time = EXCLUDED.response_time,
	attempt = EXCLUDED.attempt,
	health_overall = EXCLUDED.health_overall,
	health_http = EXCLUDED.health_http,
	health_https = EXCLUDED.health_https,
	health_socks4 = EXCLUDED.health_socks4,
	health_socks5 = EXCLUDED.health_socks5,
	alive_http = EXCLUDED.alive_http,
	alive_https = EXCLUDED.alive_https,
	alive_socks4 = EXCLUDED.alive_socks4,
	alive_socks5 = EXCLUDED.alive_socks5,
	reputation_label = EXCLUDED.reputation_label,
	reputation_score = EXCLUDED.reputation_score,
	updated_at = CURRENT_TIMESTAMP
WHERE ROW(
		user_proxy_filter_indexes.state, user_proxy_filter_indexes.pause_reason, user_proxy_filter_indexes.host, user_proxy_filter_indexes.ip_address,
		user_proxy_filter_indexes.port, user_proxy_filter_indexes.country, user_proxy_filter_indexes.estimated_type,
		user_proxy_filter_indexes.anonymity_level, user_proxy_filter_indexes.alive,
		user_proxy_filter_indexes.latest_check, user_proxy_filter_indexes.response_time, user_proxy_filter_indexes.attempt, user_proxy_filter_indexes.health_overall,
		user_proxy_filter_indexes.health_http, user_proxy_filter_indexes.health_https, user_proxy_filter_indexes.health_socks4, user_proxy_filter_indexes.health_socks5,
		user_proxy_filter_indexes.alive_http, user_proxy_filter_indexes.alive_https, user_proxy_filter_indexes.alive_socks4, user_proxy_filter_indexes.alive_socks5,
		user_proxy_filter_indexes.reputation_label, user_proxy_filter_indexes.reputation_score
	)
	IS DISTINCT FROM ROW(
		EXCLUDED.state, EXCLUDED.pause_reason, EXCLUDED.host, EXCLUDED.ip_address,
		EXCLUDED.port, EXCLUDED.country, EXCLUDED.estimated_type,
		EXCLUDED.anonymity_level, EXCLUDED.alive,
		EXCLUDED.latest_check, EXCLUDED.response_time, EXCLUDED.attempt, EXCLUDED.health_overall,
		EXCLUDED.health_http, EXCLUDED.health_https, EXCLUDED.health_socks4, EXCLUDED.health_socks5,
		EXCLUDED.alive_http, EXCLUDED.alive_https, EXCLUDED.alive_socks4, EXCLUDED.alive_socks5,
		EXCLUDED.reputation_label, EXCLUDED.reputation_score
	)
`
	// OFFSET 0 keeps ownership, metadata, evidence and plan lookups parameterized.
	// Read metadata once per physical route, then expand the selected owners.
	// Materialize evidence once for both aggregates. Keep committed keys while
	// checker_dirty is set; public readers continue to mask pending health.
	// Skip rows whose complete content already matches before entering INSERT.
	// ON CONFLICT still checks again after acquiring a changed row's lock. This
	// keeps duplicate invalidations from locking unchanged projection rows and
	// preserves UpdatedAt, while concurrent changes retain the conflict guard.
	//
	// The snapshot can still show a route whose deletion commits while this
	// statement runs, and INSERT would write it back for good. So a changed row
	// must be locked where it lives before it is written: an existing projection
	// row by its own lock, which its deletion conflicts with, and only a missing
	// one by its ownership row. Locking skips rows that are gone by then.
	//
	// The order is the deletions' own: workspace, ownership, projection, each by
	// key. Account deletion removes projection rows before ownership rows, but
	// holds the workspace first; the insert's foreign key needs that lock anyway.
	// Sorted input and LATERAL keep every step an ordered key lookup; a plain
	// join may scan the whole table instead.
	if err := tx.Exec(query, args...).Error; err != nil {
		return fmt.Errorf("read model: refresh proxy filter index: %w", err)
	}
	return nil
}

func refreshAllWorkspaceScrapeSourceStats(db *gorm.DB) error {
	return RefreshWorkspaceScrapeSourceStats(db, "")
}

func RefreshWorkspaceScrapeSourceStatsForSites(tx *gorm.DB, siteIDs []uint64) error {
	if tx == nil || len(siteIDs) == 0 {
		return nil
	}
	for start := 0; start < len(siteIDs); start += pg.DeleteChunkSize {
		end := start + pg.DeleteChunkSize
		if end > len(siteIDs) {
			end = len(siteIDs)
		}
		if err := RefreshWorkspaceScrapeSourceStats(tx, "WHERE ss.id IN ?", siteIDs[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func RefreshWorkspaceScrapeSourceStatsForWorkspaceSites(tx *gorm.DB, workspaceID uint, siteIDs []uint64) error {
	if tx == nil || workspaceID == 0 || len(siteIDs) == 0 {
		return nil
	}
	for start := 0; start < len(siteIDs); start += pg.DeleteChunkSize {
		end := start + pg.DeleteChunkSize
		if end > len(siteIDs) {
			end = len(siteIDs)
		}
		if err := RefreshWorkspaceScrapeSourceStats(tx, "WHERE uss.workspace_id = ? AND ss.id IN ?", workspaceID, siteIDs[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func refreshWorkspaceScrapeSourceStatsForProxyIDs(tx *gorm.DB, proxyIDs []uint64) error {
	if tx == nil || len(proxyIDs) == 0 {
		return nil
	}
	if exists, err := hasTable(tx, "user_scrape_source_stats"); err != nil || !exists {
		return err
	}

	for start := 0; start < len(proxyIDs); start += pg.DeleteChunkSize {
		end := start + pg.DeleteChunkSize
		if end > len(proxyIDs) {
			end = len(proxyIDs)
		}

		var pairs []sourceStatsKey
		if err := tx.Table("proxy_scrape_site pss").
			Distinct("uss.workspace_id, pss.scrape_site_id").
			Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = pss.scrape_site_id").
			Joins("JOIN user_proxies up ON up.workspace_id = uss.workspace_id AND up.proxy_id = pss.proxy_id").
			Where("pss.proxy_id IN ?", proxyIDs[start:end]).
			Scan(&pairs).Error; err != nil {
			return fmt.Errorf("read model: load scrape-source ids for proxies: %w", err)
		}
		sourceStatsDirtyMu.Lock()
		for _, pair := range pairs {
			sourceStatsDirty[pair] = struct{}{}
		}
		sourceStatsDirtyMu.Unlock()
	}
	return nil
}

// Source health aggregation has its own coalescing queue so repeated checks
// from a large source cannot delay proxy-list projection updates.
func runSourceStatsRefresh(ctx context.Context) {
	seconds := max(1, support.GetEnvInt("SCRAPE_SOURCE_STATS_REFRESH_INTERVAL_SECONDS", 30))
	ticker := time.NewTicker(time.Duration(seconds) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			flushDirtySourceStats(ctx)
		}
	}
}

// flushDirtySourceStats persists at most one batch. False means the queue is
// empty or a failed batch was requeued. The final drain checks the queue before
// reporting completion and backs off before retrying a failed batch.
func flushDirtySourceStats(ctx context.Context) bool {
	if pg.DB == nil {
		return false
	}
	limit := max(1, min(1000, support.GetEnvInt("SCRAPE_SOURCE_STATS_REFRESH_BATCH_SIZE", 100)))
	sourceStatsDirtyMu.Lock()
	pairs := make([]sourceStatsKey, 0, min(limit, len(sourceStatsDirty)))
	for pair := range sourceStatsDirty {
		pairs = append(pairs, pair)
		delete(sourceStatsDirty, pair)
		if len(pairs) >= limit {
			break
		}
	}
	sourceStatsDirtyMu.Unlock()
	if len(pairs) == 0 {
		return false
	}
	values := make([][]any, len(pairs))
	for i, pair := range pairs {
		values[i] = []any{pair.WorkspaceID, pair.ScrapeSiteID}
	}
	refreshCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := RefreshWorkspaceScrapeSourceStats(pg.DB.WithContext(refreshCtx), "WHERE (uss.workspace_id, ss.id) IN ?", values)
	// Keep the batch even if cancellation raced an otherwise successful refresh.
	if err == nil {
		err = refreshCtx.Err()
	}
	cancel()
	if err != nil {
		sourceStatsDirtyMu.Lock()
		for _, pair := range pairs {
			sourceStatsDirty[pair] = struct{}{}
		}
		sourceStatsDirtyMu.Unlock()
		log.Warn("read model: coalesced source stats refresh failed", "error", err, "pairs", len(pairs))
		return false
	}
	return true
}

// QueueWorkspaceScrapeSourceStatsForWorkspaceProxyPairs finds subscribed scrape
// sources for the given workspace/route pairs and enqueues them for coalesced
// asynchronous refresh. It does not join user_proxies, so it works after
// managed proxies have been deleted without running synchronous source
// aggregations on the checker path.
func QueueWorkspaceScrapeSourceStatsForWorkspaceProxyPairs(db *gorm.DB, pairs []WorkspaceProxyPair) error {
	if db == nil || len(pairs) == 0 {
		return nil
	}

	if pg.IsPostgresDialect(db) {
		const siteLookupBatchSize = 50000
		for start := 0; start < len(pairs); start += siteLookupBatchSize {
			chunk := pairs[start:min(start+siteLookupBatchSize, len(pairs))]
			wsIDs, proxyIDs := splitWorkspaceProxyPairs(chunk)
			var dirty []sourceStatsKey
			if err := db.Raw(`
WITH req(workspace_id, proxy_id) AS (
	SELECT workspace_id, proxy_id
	FROM unnest(CAST(? AS bigint[]), CAST(? AS bigint[])) AS t(workspace_id, proxy_id)
)
SELECT DISTINCT req.workspace_id, pss.scrape_site_id
FROM req
JOIN proxy_scrape_site pss ON pss.proxy_id = req.proxy_id
JOIN user_scrape_site uss
  ON uss.workspace_id = req.workspace_id
 AND uss.scrape_site_id = pss.scrape_site_id
`, pg.UintArrayLiteral(wsIDs), pg.Uint64ArrayLiteral(proxyIDs)).Scan(&dirty).Error; err != nil {
				return fmt.Errorf("read model: queue scrape-source stats for pairs: %w", err)
			}
			if len(dirty) > 0 {
				sourceStatsDirtyMu.Lock()
				for _, pair := range dirty {
					sourceStatsDirty[pair] = struct{}{}
				}
				sourceStatsDirtyMu.Unlock()
			}
		}
		return nil
	}

	for _, table := range []string{"user_scrape_source_stats", "proxy_scrape_site", "user_scrape_site"} {
		if exists, err := hasTable(db, table); err != nil || !exists {
			return err
		}
	}

	byWorkspace := groupWorkspaceProxyPairs(pairs)
	for _, wsID := range sortedWorkspaceIDs(byWorkspace) {
		ids := byWorkspace[wsID]
		for start := 0; start < len(ids); start += pg.DeleteChunkSize {
			chunk := ids[start:min(start+pg.DeleteChunkSize, len(ids))]
			var siteIDs []uint64
			if err := db.Table("proxy_scrape_site pss").
				Distinct("pss.scrape_site_id").
				Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = pss.scrape_site_id AND uss.workspace_id = ?", wsID).
				Where("pss.proxy_id IN ?", chunk).
				Pluck("pss.scrape_site_id", &siteIDs).Error; err != nil {
				return fmt.Errorf("read model: queue scrape-source stats for pairs: %w", err)
			}
			if len(siteIDs) > 0 {
				sourceStatsDirtyMu.Lock()
				for _, siteID := range siteIDs {
					sourceStatsDirty[sourceStatsKey{WorkspaceID: wsID, ScrapeSiteID: siteID}] = struct{}{}
				}
				sourceStatsDirtyMu.Unlock()
			}
		}
	}
	return nil
}

func RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(tx *gorm.DB, workspaceID uint, proxyIDs []uint64) error {
	if tx == nil || workspaceID == 0 || len(proxyIDs) == 0 {
		return nil
	}
	if exists, err := hasTable(tx, "user_scrape_source_stats"); err != nil || !exists {
		return err
	}

	affectedSiteIDs := make([]uint64, 0)
	seenSites := make(map[uint64]struct{})
	if pg.IsPostgresDialect(tx) {
		const siteLookupBatchSize = 50000
		for start := 0; start < len(proxyIDs); start += siteLookupBatchSize {
			end := min(start+siteLookupBatchSize, len(proxyIDs))
			var siteIDs []uint64
			if err := tx.Raw(`
				SELECT DISTINCT pss.scrape_site_id
				FROM proxy_scrape_site pss
				JOIN user_scrape_site uss
				  ON uss.scrape_site_id = pss.scrape_site_id
				 AND uss.workspace_id = ?
				WHERE pss.proxy_id = ANY(CAST(? AS bigint[]))
			`, workspaceID, pg.Uint64ArrayLiteral(proxyIDs[start:end])).Scan(&siteIDs).Error; err != nil {
				return fmt.Errorf("read model: load user scrape-source ids for proxies: %w", err)
			}
			for _, siteID := range siteIDs {
				if _, seen := seenSites[siteID]; !seen {
					seenSites[siteID] = struct{}{}
					affectedSiteIDs = append(affectedSiteIDs, siteID)
				}
			}
		}
		return RefreshWorkspaceScrapeSourceStatsForWorkspaceSites(tx, workspaceID, affectedSiteIDs)
	}

	for start := 0; start < len(proxyIDs); start += pg.DeleteChunkSize {
		end := min(start+pg.DeleteChunkSize, len(proxyIDs))

		var siteIDs []uint64
		if err := tx.Table("proxy_scrape_site pss").
			Distinct("pss.scrape_site_id").
			Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = pss.scrape_site_id AND uss.workspace_id = ?", workspaceID).
			Where("pss.proxy_id IN ?", proxyIDs[start:end]).
			Pluck("pss.scrape_site_id", &siteIDs).Error; err != nil {
			return fmt.Errorf("read model: load user scrape-source ids for proxies: %w", err)
		}
		for _, siteID := range siteIDs {
			if _, seen := seenSites[siteID]; !seen {
				seenSites[siteID] = struct{}{}
				affectedSiteIDs = append(affectedSiteIDs, siteID)
			}
		}
	}
	return RefreshWorkspaceScrapeSourceStatsForWorkspaceSites(tx, workspaceID, affectedSiteIDs)
}

func RefreshWorkspaceScrapeSourceStats(tx *gorm.DB, where string, args ...interface{}) error {
	if tx == nil {
		return nil
	}
	if exists, err := hasTable(tx, "user_scrape_source_stats"); err != nil || !exists {
		return err
	}

	// Materialize target sources, surviving links, and deduplicated candidate
	// routes so overlapping scrape sources compute each route's current health
	// once rather than repeating a correlated LATERAL lookup per link.
	// Index the committed key projection even while a newer edit is pending;
	// public readers mask pending health.
	query := `
WITH target_sources AS MATERIALIZED (
	SELECT
		uss.workspace_id,
		ss.id AS scrape_site_id,
		ss.url,
		uss.created_at AS added_at
	FROM user_scrape_site uss
	JOIN scrape_sites ss ON ss.id = uss.scrape_site_id
	` + where + `
),
links AS MATERIALIZED (
	SELECT ts.workspace_id, ts.scrape_site_id, pss.proxy_id
	FROM target_sources ts
	JOIN proxy_scrape_site pss ON pss.scrape_site_id = ts.scrape_site_id
	JOIN user_proxies up ON up.workspace_id = ts.workspace_id AND up.proxy_id = pss.proxy_id
),
candidates AS MATERIALIZED (
	SELECT DISTINCT l.workspace_id, l.proxy_id
	FROM links l
),
health AS MATERIALIZED (
	` + evidence.CurrentOverallHealthForCandidatesSQL("candidates") + `
),
link_stats AS (
	SELECT
		l.workspace_id,
		l.scrape_site_id,
		COUNT(*) AS proxy_count,
		COALESCE(SUM(CASE WHEN h.overall_alive IS TRUE THEN 1 ELSE 0 END), 0) AS alive_count,
		COALESCE(SUM(CASE WHEN h.overall_alive IS FALSE THEN 1 ELSE 0 END), 0) AS dead_count,
		COALESCE(SUM(CASE WHEN h.overall_alive IS NULL THEN 1 ELSE 0 END), 0) AS unknown_count
	FROM links l
	LEFT JOIN health h ON h.workspace_id = l.workspace_id AND h.proxy_id = l.proxy_id
	GROUP BY l.workspace_id, l.scrape_site_id
),
rows AS (
	SELECT
		ts.workspace_id,
		ts.scrape_site_id,
		ts.url,
		LOWER(split_part(ts.url, '://', 1)) AS protocol_key,
		COALESCE(ls.proxy_count, 0) AS proxy_count,
		COALESCE(ls.alive_count, 0) AS alive_count,
		COALESCE(ls.dead_count, 0) AS dead_count,
		COALESCE(ls.unknown_count, 0) AS unknown_count,
		ts.added_at
	FROM target_sources ts
	LEFT JOIN link_stats ls ON ls.workspace_id = ts.workspace_id AND ls.scrape_site_id = ts.scrape_site_id
)
INSERT INTO user_scrape_source_stats (
	workspace_id, scrape_site_id, url, protocol_key,
	proxy_count, alive_count, dead_count, unknown_count,
	added_at, created_at, updated_at
)
SELECT
	workspace_id, scrape_site_id, url, protocol_key,
	proxy_count, alive_count, dead_count, unknown_count,
	added_at, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
FROM rows
ON CONFLICT (workspace_id, scrape_site_id) DO UPDATE SET
	url = EXCLUDED.url,
	protocol_key = EXCLUDED.protocol_key,
	proxy_count = EXCLUDED.proxy_count,
	alive_count = EXCLUDED.alive_count,
	dead_count = EXCLUDED.dead_count,
	unknown_count = EXCLUDED.unknown_count,
	added_at = EXCLUDED.added_at,
	updated_at = CURRENT_TIMESTAMP
`
	if err := tx.Exec(query, args...).Error; err != nil {
		return fmt.Errorf("read model: refresh scrape-source stats: %w", err)
	}
	return nil
}

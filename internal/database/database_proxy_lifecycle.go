package database

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/checkerconfig"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/readmodel"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const bulkDeleteMaxWorkers = 4

var ErrNoProxiesSelected = errors.New("no proxies selected for deletion")

var ErrWorkspaceCapacityReached = errors.New("workspace active route capacity reached")

func DeleteProxyRelation(workspaceID uint, proxies []int) (totalDeleted int64, orphans []domain.Proxy, err error) {
	if len(proxies) == 0 {
		return 0, nil, nil
	}

	allProxyIDs := normalizePositiveIntProxyIDs(proxies)
	if len(allProxyIDs) == 0 {
		return 0, nil, nil
	}

	checkerChanged := false
	var committedProxyIDs []uint64
	// Refresh once after all committed batches, including when a later batch
	// fails. Recounting overlapping sources after each chunk repeats the same
	// health lookups while the user waits for the bulk deletion to finish.
	defer func() {
		if totalDeleted == 0 {
			return
		}
		err = errors.Join(err,
			readmodel.RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(pg.DB, workspaceID, committedProxyIDs),
			refreshWorkspaceUsageActiveRoutes(pg.DB, workspaceID))
		if checkerChanged {
			checkerconfig.Notify(workspaceID)
		} else {
			checkerconfig.TagAssignmentsChanged(workspaceID)
		}
	}()
	hasFilterIndex := pg.DB.Migrator().HasTable(&domain.WorkspaceProxyFilterIndex{})
	chunkSize := pg.DeleteChunkSize
	if chunkSize <= 0 || chunkSize > len(allProxyIDs) {
		chunkSize = len(allProxyIDs)
	}

	chunks := make([][]uint64, 0, (len(allProxyIDs)+chunkSize-1)/chunkSize)
	for start := 0; start < len(allProxyIDs); start += chunkSize {
		chunks = append(chunks, allProxyIDs[start:min(start+chunkSize, len(allProxyIDs))])
	}

	if workers := bulkDeleteWorkerCount(pg.DB, len(chunks)); workers > 1 {
		totalDeleted, checkerChanged, committedProxyIDs, err = deleteProxyChunksParallel(pg.DB, workspaceID, chunks, hasFilterIndex, workers)
		if err != nil {
			return totalDeleted, nil, err
		}
	} else {
		committedCount := 0
		for _, chunk := range chunks {
			removed, changed, chunkErr := deleteProxyChunk(pg.DB, workspaceID, chunk, hasFilterIndex, 0)
			if chunkErr != nil {
				committedProxyIDs = allProxyIDs[:committedCount]
				return totalDeleted, nil, chunkErr
			}
			totalDeleted += removed
			checkerChanged = checkerChanged || changed
			committedCount += len(chunk)
		}
		committedProxyIDs = allProxyIDs[:committedCount]
	}

	orphans, err = loadOrphanProxyHashes(pg.DB, allProxyIDs)
	if err != nil {
		return totalDeleted, nil, err
	}

	return totalDeleted, orphans, nil
}

func deleteProxyChunk(db *gorm.DB, workspaceID uint, chunk []uint64, hasFilterIndex bool, sharedRevision uint64) (int64, bool, error) {
	var removed int64
	var changed bool
	err := db.Transaction(func(tx *gorm.DB) error {
		var deleteErr error
		removed, changed, deleteErr = deleteManagedRoutesWithRevision(tx, workspaceID, chunk, "", sharedRevision)
		if deleteErr != nil {
			return deleteErr
		}
		if hasFilterIndex {
			if err := deleteWorkspaceProxyFilterIndexes(tx, workspaceID, chunk); err != nil {
				return err
			}
		}
		return nil
	})
	return removed, changed, err
}

func bulkDeleteWorkerCount(db *gorm.DB, numChunks int) int {
	if !pg.IsPostgresDialect(db) || numChunks <= 2 {
		return 1
	}
	sqlDB, err := db.DB()
	if err != nil {
		return 1
	}
	workers := bulkDeleteMaxWorkers
	if maxOpen := sqlDB.Stats().MaxOpenConnections; maxOpen > 0 {
		workers = min(workers, max(1, maxOpen/4))
	}
	return min(workers, numChunks)
}

func deleteProxyChunksParallel(db *gorm.DB, workspaceID uint, chunks [][]uint64, hasFilterIndex bool, workers int) (int64, bool, []uint64, error) {
	minID := chunks[0][0]
	lastChunk := chunks[len(chunks)-1]
	maxID := lastChunk[len(lastChunk)-1]
	sharedRevision, wasDirty, err := reserveBulkDeleteCheckerRevision(db, workspaceID, minID, maxID)
	if err != nil {
		return 0, false, nil, err
	}

	type chunkResult struct {
		removed   int64
		changed   bool
		committed bool
		err       error
	}
	results := make([]chunkResult, len(chunks))
	var nextChunk atomic.Int64
	var stop atomic.Bool
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if stop.Load() {
					return
				}
				idx := int(nextChunk.Add(1) - 1)
				if idx >= len(chunks) {
					return
				}
				removed, changed, chunkErr := deleteProxyChunk(db, workspaceID, chunks[idx], hasFilterIndex, sharedRevision)
				if chunkErr != nil {
					results[idx].err = chunkErr
					stop.Store(true)
					return
				}
				results[idx] = chunkResult{removed: removed, changed: changed, committed: true}
			}
		}()
	}
	wg.Wait()

	var totalDeleted int64
	var checkerChanged bool
	var firstErr error
	committedCap := 0
	for i, res := range results {
		if res.err != nil && firstErr == nil {
			firstErr = res.err
		}
		if res.committed {
			totalDeleted += res.removed
			checkerChanged = checkerChanged || res.changed
			committedCap += len(chunks[i])
		}
	}
	committedIDs := make([]uint64, 0, committedCap)
	for i, res := range results {
		if res.committed {
			committedIDs = append(committedIDs, chunks[i]...)
		}
	}

	if sharedRevision > 0 {
		reconcileErr := reconcileBulkDeleteCheckerRevision(db, workspaceID, sharedRevision, wasDirty, checkerChanged, committedIDs)
		if firstErr == nil {
			firstErr = reconcileErr
		} else if reconcileErr != nil {
			firstErr = errors.Join(firstErr, reconcileErr)
		}
	}

	return totalDeleted, checkerChanged, committedIDs, firstErr
}

func reserveBulkDeleteCheckerRevision(db *gorm.DB, workspaceID uint, minID, maxID uint64) (uint64, bool, error) {
	var hasState bool
	if err := db.Raw(`SELECT EXISTS (
SELECT 1 FROM proxy_checker_plans WHERE workspace_id = ? AND proxy_id >= ? AND proxy_id <= ?
) OR EXISTS (
SELECT 1 FROM checker_proxy_changes WHERE workspace_id = ? AND proxy_id >= ? AND proxy_id <= ?
)`, workspaceID, minID, maxID, workspaceID, minID, maxID).Scan(&hasState).Error; err != nil {
		return 0, false, err
	}
	if !hasState {
		return 0, false, nil
	}
	var reserved uint64
	var wasDirty bool
	err := db.Transaction(func(tx *gorm.DB) error {
		var ws domain.Workspace
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Select("id", "checker_revision", "checker_dirty").First(&ws, workspaceID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		wasDirty = ws.CheckerDirty
		reserved = ws.CheckerRevision + 1
		return tx.Model(&domain.Workspace{}).Where("id = ?", workspaceID).UpdateColumns(map[string]any{
			"checker_revision": reserved,
			"checker_dirty":    true,
		}).Error
	})
	return reserved, wasDirty, err
}

func reconcileBulkDeleteCheckerRevision(db *gorm.DB, workspaceID uint, sharedRevision uint64, wasDirty, checkerChanged bool, committedIDs []uint64) error {
	if !checkerChanged {
		if !wasDirty {
			return db.Model(&domain.Workspace{}).
				Where("id = ? AND checker_revision = ?", workspaceID, sharedRevision).
				UpdateColumn("checker_dirty", false).Error
		}
		return nil
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var ws domain.Workspace
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("id", "checker_revision", "checker_dirty", "checker_projected_revision").
			First(&ws, workspaceID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if ws.CheckerDirty && ws.CheckerRevision == sharedRevision && ws.CheckerProjectedRevision < sharedRevision {
			return nil
		}
		finalRevision := ws.CheckerRevision + 1
		if err := tx.Model(&domain.Workspace{}).Where("id = ?", workspaceID).UpdateColumns(map[string]any{
			"checker_revision": finalRevision,
			"checker_dirty":    true,
		}).Error; err != nil {
			return err
		}
		const batchSize = 25000
		for start := 0; start < len(committedIDs); start += batchSize {
			chunk := committedIDs[start:min(start+batchSize, len(committedIDs))]
			if err := tx.Exec(
				`UPDATE checker_proxy_changes SET revision = ?, updated_at = CURRENT_TIMESTAMP WHERE workspace_id = ? AND proxy_id = ANY(CAST(? AS bigint[])) AND deleted = TRUE`,
				finalRevision, workspaceID, pg.Uint64ArrayLiteral(chunk),
			).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func normalizePositiveIntProxyIDs(proxies []int) []uint64 {
	ids := make([]uint64, 0, len(proxies))
	for _, id := range proxies {
		if id > 0 {
			ids = append(ids, uint64(id))
		}
	}
	if len(ids) <= 1 {
		return ids
	}
	if !slices.IsSorted(ids) {
		slices.Sort(ids)
	}
	return slices.Compact(ids)
}

func deleteWorkspaceProxyFilterIndexes(tx *gorm.DB, workspaceID uint, proxyIDs []uint64) error {
	if len(proxyIDs) == 0 {
		return nil
	}
	if pg.IsPostgresDialect(tx) {
		return tx.Exec(
			`DELETE FROM user_proxy_filter_indexes WHERE workspace_id = ? AND proxy_id = ANY(CAST(? AS bigint[]))`,
			workspaceID, pg.Uint64ArrayLiteral(proxyIDs),
		).Error
	}
	return tx.
		Where("workspace_id = ?", workspaceID).
		Where("proxy_id IN ?", proxyIDs).
		Delete(&domain.WorkspaceProxyFilterIndex{}).Error
}

func loadOrphanProxyHashes(db *gorm.DB, proxyIDs []uint64) ([]domain.Proxy, error) {
	if len(proxyIDs) == 0 {
		return nil, nil
	}
	isPostgres := pg.IsPostgresDialect(db)
	batchSize := pg.DeleteChunkSize
	if isPostgres {
		batchSize = 25000
	}
	if batchSize <= 0 {
		batchSize = len(proxyIDs)
	}

	var orphans []domain.Proxy
	for start := 0; start < len(proxyIDs); start += batchSize {
		chunk := proxyIDs[start:min(start+batchSize, len(proxyIDs))]
		var (
			query string
			arg   any
		)
		if isPostgres {
			query = `SELECT p.id, p.hash FROM proxies p
WHERE p.id = ANY(CAST(? AS bigint[]))
  AND NOT EXISTS (SELECT 1 FROM user_proxies up WHERE up.proxy_id = p.id)`
			arg = pg.Uint64ArrayLiteral(chunk)
		} else {
			query = `SELECT p.id, p.hash FROM proxies p
WHERE p.id IN ?
  AND NOT EXISTS (SELECT 1 FROM user_proxies up WHERE up.proxy_id = p.id)`
			arg = chunk
		}
		rows, err := db.Raw(query, arg).Rows()
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var proxy domain.Proxy
			if err := rows.Scan(&proxy.ID, &proxy.Hash); err != nil {
				_ = rows.Close()
				return nil, err
			}
			orphans = append(orphans, proxy)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return orphans, nil
}

func PauseManagedProxy(workspaceID uint, proxyID uint64, reason string) (bool, []domain.Proxy, error) {
	if pg.DB == nil {
		return false, nil, fmt.Errorf("database not initialised")
	}
	paused := false
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		now := time.Now().UTC()
		result := tx.Model(&domain.ManagedProxy{}).
			Where("workspace_id = ? AND proxy_id = ? AND state = ?", workspaceID, proxyID, domain.ManagedProxyStateActive).
			Updates(map[string]any{
				"state":        domain.ManagedProxyStatePaused,
				"pause_reason": reason,
				"paused_at":    now,
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
		paused = true
		if err := refreshManagedProxyLifecycleReadModels(tx, workspaceID, []uint64{proxyID}); err != nil {
			return err
		}
		return refreshWorkspaceUsageActiveRoutes(tx, workspaceID)
	})
	if err != nil || !paused {
		return false, nil, err
	}
	inactive, err := proxiesWithoutActiveManagement(pg.DB, []uint64{proxyID})
	return true, inactive, err
}

// DeleteActiveManagedProxy applies failure deletion atomically. A manual pause
// or archive during an in-flight check must not turn into an automatic deletion.
func DeleteActiveManagedProxy(workspaceID uint, proxyID uint64) (bool, []domain.Proxy, error) {
	if pg.DB == nil {
		return false, nil, fmt.Errorf("database not initialised")
	}
	deleted := false
	checkerChanged := false
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		var err error
		var removed int64
		removed, checkerChanged, err = deleteManagedRoutes(tx, workspaceID, []uint64{proxyID}, domain.ManagedProxyStateActive)
		if err != nil {
			return err
		}
		if removed == 0 {
			return nil
		}
		deleted = true
		if tx.Migrator().HasTable(&domain.WorkspaceProxyFilterIndex{}) {
			if err := tx.Where("workspace_id = ? AND proxy_id = ?", workspaceID, proxyID).
				Delete(&domain.WorkspaceProxyFilterIndex{}).Error; err != nil {
				return err
			}
		}
		if err := readmodel.RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(tx, workspaceID, []uint64{proxyID}); err != nil {
			return err
		}
		return refreshWorkspaceUsageActiveRoutes(tx, workspaceID)
	})
	if err == nil && checkerChanged {
		checkerconfig.Notify(workspaceID)
	}
	if err != nil || !deleted {
		return false, nil, err
	}
	// Paused or archived management in another workspace still retains the route,
	// but only active management should keep it in checker and rotator queues.
	inactive, err := proxiesWithoutActiveManagement(pg.DB, []uint64{proxyID})
	return true, inactive, err
}

func SetManagedProxyState(workspaceID uint, proxyID uint64, state string) error {
	state = strings.ToLower(strings.TrimSpace(state))
	switch state {
	case domain.ManagedProxyStateActive, domain.ManagedProxyStatePaused, domain.ManagedProxyStateArchived:
	default:
		return domain.ErrInvalidManagedProxyState
	}

	return pg.DB.Transaction(func(tx *gorm.DB) error {
		var managed domain.ManagedProxy
		if err := tx.Where("workspace_id = ? AND proxy_id = ?", workspaceID, proxyID).First(&managed).Error; err != nil {
			return err
		}
		if managed.State == state {
			return nil
		}

		now := time.Now().UTC()
		updates := map[string]any{"state": state}
		switch state {
		case domain.ManagedProxyStateActive:
			if err := ensureWorkspaceActivationAvailable(tx, workspaceID); err != nil {
				return err
			}
			updates["pause_reason"] = ""
			updates["activated_at"] = now
			updates["paused_at"] = nil
			updates["archived_at"] = nil
		case domain.ManagedProxyStatePaused:
			updates["pause_reason"] = domain.ManagedProxyPauseReasonManual
			updates["paused_at"] = now
			updates["archived_at"] = nil
		case domain.ManagedProxyStateArchived:
			updates["pause_reason"] = ""
			updates["archived_at"] = now
		}
		if err := tx.Model(&managed).Updates(updates).Error; err != nil {
			return err
		}
		if err := refreshManagedProxyLifecycleReadModels(tx, workspaceID, []uint64{proxyID}); err != nil {
			return err
		}
		return refreshWorkspaceUsageActiveRoutes(tx, workspaceID)
	})
}

func ensureWorkspaceActivationAvailable(tx *gorm.DB, workspaceID uint) error {
	var subscription domain.WorkspaceSubscription
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("workspace_id = ?", workspaceID).
		First(&subscription).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	limit, unlimited := subscription.ActivationLimit()
	if unlimited {
		return nil
	}
	var activeCount int64
	if err := tx.Model(&domain.ManagedProxy{}).
		Where("workspace_id = ? AND state = ?", workspaceID, domain.ManagedProxyStateActive).
		Count(&activeCount).Error; err != nil {
		return err
	}
	if uint64(activeCount) >= limit {
		return ErrWorkspaceCapacityReached
	}
	return nil
}

func refreshManagedProxyLifecycleReadModels(tx *gorm.DB, workspaceID uint, proxyIDs []uint64) error {
	if err := readmodel.RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(tx, workspaceID, proxyIDs); err != nil {
		return err
	}
	return readmodel.RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(tx, workspaceID, proxyIDs)
}

func DeleteProxiesWithSettings(workspaceID uint, settings dto.DeleteSettings) (int64, []domain.Proxy, error) {
	if settings.Scope == "selected" && len(settings.Proxies) == 0 {
		return 0, nil, ErrNoProxiesSelected
	}

	proxyIDs, err := collectProxyIDsForDeletion(workspaceID, settings)
	if err != nil {
		return 0, nil, err
	}

	if len(proxyIDs) == 0 {
		return 0, nil, nil
	}

	intIDs := make([]int, 0, len(proxyIDs))
	for _, id := range proxyIDs {
		intIDs = append(intIDs, int(id))
	}

	return DeleteProxyRelation(workspaceID, intIDs)
}

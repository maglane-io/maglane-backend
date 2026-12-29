package database

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"maglane/internal/alerts"
	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/readmodel"

	"gorm.io/gorm"
)

const autoRemoveCleanupBatchSize = 2000

// CleanupAutoRemovalViolations pauses every active route past its workspace's
// failure threshold, in batches that each commit on their own. When a batch
// fails, the count and the queue changes still describe the batches committed
// before it, so callers must apply them alongside the error.
func CleanupAutoRemovalViolations(ctx context.Context) (int64, []domain.Proxy, []domain.Proxy, error) {
	if pg.DB == nil {
		return 0, nil, nil, fmt.Errorf("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var (
		total          int64
		after          readmodel.WorkspaceProxyPair
		pausedProxyIDs = make(map[uint64]struct{})
		cleanupErr     error
	)
	for cleanupErr == nil {
		var batch []readmodel.WorkspaceProxyPair
		cleanupErr = db.Table("user_proxies up").
			Select("up.workspace_id, up.proxy_id").
			Joins("JOIN workspaces w ON w.id = up.workspace_id").
			Where("w.auto_remove_failing_proxies = ?", true).
			Where("w.auto_remove_failure_threshold > 0").
			// Delete requires a new failed check, even after a restart.
			Where("w.failure_action <> ?", domain.FailureActionDelete).
			Where("up.state = ?", domain.ManagedProxyStateActive).
			Where("up.consecutive_failures >= w.auto_remove_failure_threshold").
			Where("(up.workspace_id, up.proxy_id) > (?, ?)", after.WorkspaceID, after.ProxyID).
			Order("up.workspace_id, up.proxy_id").
			Limit(autoRemoveCleanupBatchSize).
			Scan(&batch).Error
		if cleanupErr != nil || len(batch) == 0 {
			break
		}
		after = batch[len(batch)-1]

		requests := make([]ManagedProxyFailureActionRequest, len(batch))
		for i, pair := range batch {
			requests[i] = ManagedProxyFailureActionRequest{WorkspaceID: pair.WorkspaceID, ProxyID: pair.ProxyID, Action: domain.FailureActionPause}
		}
		var result ManagedProxyFailureActionResult
		result, cleanupErr = applyManagedProxyFailureActions(db, requests)
		total += int64(len(result.Changed))
		for key := range result.Changed {
			pausedProxyIDs[key.ProxyID] = struct{}{}
		}
	}

	inactive, refresh, err := LoadProxyQueueChangesForUint64(db, setIDs(pausedProxyIDs))
	return total, inactive, refresh, errors.Join(cleanupErr, err)
}

// CleanupProxyLimitViolations pauses the newest routes beyond each workspace's
// capacity, one transaction per workspace. Like CleanupAutoRemovalViolations,
// it reports the workspaces committed before an error alongside that error.
func CleanupProxyLimitViolations(ctx context.Context) (int64, []domain.Proxy, []domain.Proxy, error) {
	if pg.DB == nil {
		return 0, nil, nil, fmt.Errorf("database not initialised")
	}
	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}
	var subscriptions []domain.WorkspaceSubscription
	if err := db.Find(&subscriptions).Error; err != nil {
		return 0, nil, nil, err
	}
	var total int64
	var cleanupErr error
	allPaused := make(map[uint64]struct{})
	for _, subscription := range subscriptions {
		limit, unlimited := subscription.ActivationLimit()
		if unlimited {
			continue
		}
		paused, proxyIDs, err := pauseWorkspaceCapacityOverflow(db, subscription.WorkspaceID, limit)
		if err != nil {
			cleanupErr = err
			break
		}
		total += paused
		for _, proxyID := range proxyIDs {
			allPaused[proxyID] = struct{}{}
		}
	}
	inactive, refresh, err := LoadProxyQueueChangesForUint64(db, setIDs(allPaused))
	return total, inactive, refresh, errors.Join(cleanupErr, err)
}

func cleanupProxyLimitViolationsWithConfig(ctx context.Context, limitCfg config.ProxyLimitConfig) (int64, []domain.Proxy, []domain.Proxy, error) {
	if !limitCfg.Enabled {
		return 0, nil, nil, nil
	}

	if pg.DB == nil {
		return 0, nil, nil, fmt.Errorf("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	maxPerUser := uint64(limitCfg.MaxPerUser)

	query := db.Table("user_proxies up").
		Select("up.workspace_id").
		Group("up.workspace_id").
		Where("up.state = ?", domain.ManagedProxyStateActive).
		Having("COUNT(*) > ?", maxPerUser)
	if limitCfg.ExcludeAdmins {
		query = query.Joins("LEFT JOIN workspace_memberships wm ON wm.workspace_id = up.workspace_id AND wm.role = 'owner'").
			Joins("LEFT JOIN users u ON u.id = wm.user_id").
			Where("COALESCE(u.role, 'user') <> ?", "admin")
	}

	var workspaceIDs []uint
	if err := query.Pluck("up.workspace_id", &workspaceIDs).Error; err != nil {
		return 0, nil, nil, err
	}
	workspaceIDs = normalizeWorkspaceIDs(workspaceIDs)
	if len(workspaceIDs) == 0 {
		return 0, nil, nil, nil
	}

	totalPaused := int64(0)
	pausedIDs := make(map[uint64]struct{})

	for _, workspaceID := range workspaceIDs {
		paused, proxyIDs, err := pauseWorkspaceCapacityOverflow(db, workspaceID, maxPerUser)
		if err != nil {
			return 0, nil, nil, err
		}
		totalPaused += paused
		for _, proxyID := range proxyIDs {
			pausedIDs[proxyID] = struct{}{}
		}
	}
	inactive, refresh, err := LoadProxyQueueChangesForUint64(db, setIDs(pausedIDs))
	return totalPaused, inactive, refresh, err
}

func pauseWorkspaceCapacityOverflow(db *gorm.DB, workspaceID uint, limit uint64) (int64, []uint64, error) {
	var paused int64
	var proxyIDs []uint64
	err := db.Transaction(func(tx *gorm.DB) error {
		var activeCount int64
		if err := tx.Model(&domain.ManagedProxy{}).
			Where("workspace_id = ? AND state = ?", workspaceID, domain.ManagedProxyStateActive).
			Count(&activeCount).Error; err != nil {
			return err
		}
		overflow := activeCount - int64(limit)
		if overflow <= 0 {
			return nil
		}
		if err := tx.Model(&domain.ManagedProxy{}).
			Select("proxy_id").
			Where("workspace_id = ? AND state = ?", workspaceID, domain.ManagedProxyStateActive).
			Order("COALESCE(activated_at, created_at) DESC, proxy_id DESC").
			Limit(int(overflow)).
			Pluck("proxy_id", &proxyIDs).Error; err != nil {
			return err
		}
		if len(proxyIDs) == 0 {
			return nil
		}
		now := time.Now().UTC()
		for chunk := range slices.Chunk(proxyIDs, pg.DeleteChunkSize) {
			result := tx.Model(&domain.ManagedProxy{}).
				Where("workspace_id = ? AND proxy_id IN ? AND state = ?", workspaceID, chunk, domain.ManagedProxyStateActive).
				Updates(map[string]any{
					"state":        domain.ManagedProxyStatePaused,
					"pause_reason": domain.ManagedProxyPauseReasonCapacity,
					"paused_at":    now,
				})
			if result.Error != nil {
				return result.Error
			}
			paused += result.RowsAffected
		}
		if err := refreshManagedProxyLifecycleReadModels(tx, workspaceID, proxyIDs); err != nil {
			return err
		}
		return refreshWorkspaceUsageActiveRoutes(tx, workspaceID)
	})
	if err != nil {
		return 0, nil, err
	}
	return paused, proxyIDs, nil
}

func proxiesWithoutActiveManagement(db *gorm.DB, proxyIDs []uint64) ([]domain.Proxy, error) {
	if len(proxyIDs) == 0 {
		return nil, nil
	}
	var proxies []domain.Proxy
	err := db.Model(&domain.Proxy{}).
		Where("id IN ?", proxyIDs).
		Where("NOT EXISTS (SELECT 1 FROM user_proxies up WHERE up.proxy_id = proxies.id AND up.state = ?)", domain.ManagedProxyStateActive).
		Find(&proxies).Error
	return proxies, err
}

func GetExistingProxyIDSet(ctx context.Context, proxyIDs []uint64) (map[uint64]struct{}, error) {
	if len(proxyIDs) == 0 {
		return nil, nil
	}
	if pg.DB == nil {
		return nil, fmt.Errorf("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	result := make(map[uint64]struct{})
	for start := 0; start < len(proxyIDs); start += MaxParamsPerBatch {
		end := start + MaxParamsPerBatch
		if end > len(proxyIDs) {
			end = len(proxyIDs)
		}

		var ids []uint64
		if err := db.Model(&domain.Proxy{}).
			Where("id IN ?", proxyIDs[start:end]).
			Pluck("id", &ids).Error; err != nil {
			return nil, err
		}

		for _, id := range ids {
			result[id] = struct{}{}
		}
	}

	return result, nil
}

// DeleteOrphanProxies runs one complete orphan-cleanup pass. The scheduled
// cleanup uses DeleteOrphanProxiesPage instead, so a pass can span runs.
func DeleteOrphanProxies(ctx context.Context) (int64, error) {
	var deleted int64
	var cursor *OrphanProxyCleanupCursor
	for {
		page, err := DeleteOrphanProxiesPage(ctx, cursor, 0)
		deleted += page.Deleted
		if err != nil || page.Next == nil {
			return deleted, err
		}
		cursor = page.Next
	}
}

// OrphanProxyCleanupCursor resumes one finite pass over route IDs. The upper
// ID and the alert-window cutoff are fixed at the first page, so new routes
// cannot postpone the end of a pass and every page applies the same window.
type OrphanProxyCleanupCursor struct {
	after   uint64
	through uint64
	cutoff  time.Time
}

type OrphanProxyCleanupPage struct {
	Examined int64
	Deleted  int64
	// Nil ends the pass. The next call starts a new pass from the lowest ID,
	// which revisits routes a page skipped because they were locked.
	Next *OrphanProxyCleanupCursor
}

// DeleteOrphanProxiesPage examines at most limit route IDs after the cursor and
// deletes those without an owner or statistics inside the alert window, in one
// READ COMMITTED transaction. It locks candidates with SKIP LOCKED, so it never
// waits on a route an import holds, and deletes them in a second statement
// whose fresh snapshot rechecks both conditions.
func DeleteOrphanProxiesPage(ctx context.Context, cursor *OrphanProxyCleanupCursor, limit int) (OrphanProxyCleanupPage, error) {
	if pg.DB == nil {
		return OrphanProxyCleanupPage{}, fmt.Errorf("database not initialised")
	}
	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}
	if !pg.IsPostgresDialect(db) {
		// SQLite has no row locks; keep its single guarded delete.
		deleted, err := deleteOrphanProxiesAtOnce(db, time.Now().UTC().Add(-alerts.AlertWindow))
		return OrphanProxyCleanupPage{Examined: deleted, Deleted: deleted}, err
	}
	if limit <= 0 {
		limit = pg.DeleteChunkSize
	}

	var pass OrphanProxyCleanupCursor
	if cursor != nil {
		pass = *cursor
	} else {
		var through *uint64
		if err := db.Model(&domain.Proxy{}).Select("MAX(id)").Scan(&through).Error; err != nil {
			return OrphanProxyCleanupPage{}, err
		}
		if through == nil {
			return OrphanProxyCleanupPage{}, nil
		}
		pass = OrphanProxyCleanupCursor{through: *through, cutoff: time.Now().UTC().Add(-alerts.AlertWindow)}
	}

	var page OrphanProxyCleanupPage
	err := db.Transaction(func(tx *gorm.DB) error {
		// Bound the IDs examined, not the orphans found, and keep the exact
		// list: an ID in this range that commits later waits for the next pass.
		var examined []uint64
		if err := tx.Raw(`SELECT id FROM proxies WHERE id > ? AND id <= ? ORDER BY id LIMIT ?`,
			pass.after, pass.through, limit).Scan(&examined).Error; err != nil {
			return err
		}
		page.Examined = int64(len(examined))
		if len(examined) == 0 {
			return nil
		}
		var locked []uint64
		if err := tx.Raw(`SELECT p.id FROM proxies p
WHERE p.id IN ? AND `+orphanProxyPredicate("p")+`
ORDER BY p.id
FOR UPDATE OF p SKIP LOCKED`, examined, pass.cutoff).Scan(&locked).Error; err != nil {
			return err
		}
		deleted, err := deleteLockedOrphanProxies(tx, locked, pass.cutoff)
		if err != nil {
			return err
		}
		page.Deleted = deleted
		if last := examined[len(examined)-1]; len(examined) == limit && last < pass.through {
			next := pass
			next.after = last
			page.Next = &next
		}
		return nil
	})
	if err != nil {
		return OrphanProxyCleanupPage{}, err
	}
	return page, nil
}

// orphanProxyPredicate matches routes without an owner whose recent check
// history has aged out of the alert window. Ownership deletion removes a
// managed proxy immediately, but the route's recent history stays for the
// rolling alert window.
func orphanProxyPredicate(table string) string {
	return "NOT EXISTS (SELECT 1 FROM user_proxies up WHERE up.proxy_id = " + table + ".id)" +
		" AND NOT EXISTS (SELECT 1 FROM proxy_statistics ps WHERE ps.proxy_id = " + table + ".id AND ps.created_at >= ?)"
}

// deleteLockedOrphanProxies deletes the locked candidates in a new statement.
// Its fresh snapshot sees an owner or a recent statistic committed after the
// locking statement's snapshot, and such a route is kept.
func deleteLockedOrphanProxies(tx *gorm.DB, ids []uint64, cutoff time.Time) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	result := tx.Exec(`DELETE FROM proxies WHERE id IN ? AND `+orphanProxyPredicate("proxies"), ids, cutoff)
	return result.RowsAffected, result.Error
}

func deleteOrphanProxiesAtOnce(db *gorm.DB, cutoff time.Time) (int64, error) {
	result := db.Where(orphanProxyPredicate("proxies"), cutoff).Delete(&domain.Proxy{})
	return result.RowsAffected, result.Error
}

func setIDs[T uint | uint64](set map[T]struct{}) []T {
	ids := make([]T, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	return ids
}

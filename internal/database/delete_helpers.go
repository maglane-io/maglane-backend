package database

import (
	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/evidence"
	"maglane/internal/platform/pg"
)

func collectProxyIDsForDeletion(workspaceID uint, settings dto.DeleteSettings) ([]uint, error) {
	isPostgres := pg.IsPostgresDialect(pg.DB)
	selected := settings.Scope == "selected" && len(settings.Proxies) > 0
	var selectedArray string
	if isPostgres && selected {
		selectedIDs := make([]uint64, 0, len(settings.Proxies))
		for _, id := range settings.Proxies {
			if id > 0 {
				selectedIDs = append(selectedIDs, uint64(id))
			}
		}
		if len(selectedIDs) == 0 {
			return nil, nil
		}
		selectedArray = pg.UintArrayLiteral(selectedIDs)
	}

	if isPostgres && !settings.Filter && (settings.ProxyStatus == "alive" || settings.ProxyStatus == "dead") {
		return collectProxyIDsForDeletionByStatusPostgres(workspaceID, settings, selected, selectedArray)
	}

	// Avoid joining proxies or running a HashAggregate DISTINCT when querying
	// user_proxies directly, and return IDs in primary-key order for sequential
	// downstream deletes.
	query := pg.DB.Table("user_proxies").
		Select("user_proxies.proxy_id").
		Where("user_proxies.workspace_id = ?", workspaceID)

	if selected {
		if isPostgres {
			query = query.Where("user_proxies.proxy_id = ANY(CAST(? AS bigint[]))", selectedArray)
		} else {
			query = query.Where("user_proxies.proxy_id IN ?", settings.Proxies)
		}
	}

	if settings.Filter {
		filterQuery := buildProxyListFilterQuery(workspaceID, proxySelectionFilters(settings.ProxySelection))
		if filterQuery != nil {
			query = query.Where("user_proxies.proxy_id IN (?)", filterQuery)
		}
	}

	if !settings.Filter && (settings.ProxyStatus == "alive" || settings.ProxyStatus == "dead") {
		isAlive := settings.ProxyStatus == "alive"
		query = query.Joins(evidence.CurrentOverallStatusJoin(query, "INNER", "user_proxies.workspace_id", "user_proxies.proxy_id")).
			Where("pos.overall_alive = ?", isAlive)
	}

	if !settings.Filter && len(settings.ReputationLabels) > 0 {
		query = applyReputationFiltersOnColumn(query, "user_proxies.proxy_id", settings.ReputationLabels)
	}

	var ids []uint
	if err := query.Order("user_proxies.proxy_id").Pluck("user_proxies.proxy_id", &ids).Error; err != nil {
		return nil, err
	}

	return ids, nil
}

func collectProxyIDsForDeletionByStatusPostgres(workspaceID uint, settings dto.DeleteSettings, selected bool, selectedArray string) ([]uint, error) {
	scopeSQL := `SELECT up.proxy_id FROM user_proxies up`
	var joinArgs []any
	whereParts := ` WHERE up.workspace_id = ?`
	whereArgs := []any{workspaceID}

	if selected {
		whereParts += ` AND up.proxy_id = ANY(CAST(? AS bigint[]))`
		whereArgs = append(whereArgs, selectedArray)
	}
	if labels := normalizedReputationLabelsForSQL(settings.ReputationLabels); len(labels) > 0 {
		scopeSQL += ` LEFT JOIN proxy_reputations ON proxy_reputations.proxy_id = up.proxy_id AND proxy_reputations.kind = ?`
		joinArgs = append(joinArgs, domain.ProxyReputationKindOverall)
		whereParts += ` AND LOWER(COALESCE(NULLIF(proxy_reputations.label, ''), 'unknown')) IN ?`
		whereArgs = append(whereArgs, labels)
	}

	isAlive := settings.ProxyStatus == "alive"
	args := make([]any, 0, 1+len(joinArgs)+len(whereArgs)+2)
	args = append(args, workspaceID)
	args = append(args, joinArgs...)
	args = append(args, whereArgs...)
	args = append(args, isAlive, isAlive)

	var ids []uint
	if err := pg.DB.Raw(evidence.WorkspaceProxyIDsByOverallStatusSQL(scopeSQL+whereParts), args...).Scan(&ids).Error; err != nil {
		return nil, err
	}
	return ids, nil
}

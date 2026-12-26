package evidence

import (
	"maglane/internal/domain"

	"gorm.io/gorm"
)

// Keep namespace selection separate from key validation so PostgreSQL can reject
// other workspaces before ownership and sparse-override joins.
const workspaceLatestStatisticsKeySQL = `
 AND NOT w.checker_dirty
 AND (w.checker_generation = 0 OR (w.checker_generation > 0 AND pls.config_id <> 0
 AND pls.config_id = COALESCE(cp.config_id,
 CASE pls.protocol_id WHEN 1 THEN w.checker_http_config_id WHEN 2 THEN w.checker_https_config_id
 WHEN 3 THEN w.checker_socks4_config_id WHEN 4 THEN w.checker_socks5_config_id ELSE 0 END)))
`

const workspaceLatestStatisticsSQL = `
SELECT pls.*, up.workspace_id AS checking_workspace_id
FROM workspaces w
JOIN user_proxies up ON up.workspace_id = w.id
JOIN proxy_latest_statistics pls ON pls.proxy_id = up.proxy_id
 AND pls.workspace_id = CASE WHEN w.checker_generation = 0 THEN 0 ELSE w.id END
LEFT JOIN proxy_checker_plans cp ON cp.workspace_id = up.workspace_id AND cp.proxy_id = pls.proxy_id AND cp.protocol_id = pls.protocol_id
WHERE up.workspace_id = ? AND pls.workspace_id IN (0, ?)
` + workspaceLatestStatisticsKeySQL

func WorkspaceLatestStatistics(tx *gorm.DB, workspaceID uint, activeOnly bool) *gorm.DB {
	query := workspaceLatestStatisticsSQL
	if activeOnly {
		query += " AND up.state = '" + domain.ManagedProxyStateActive + "'"
	}
	return tx.Table("("+query+") pls", workspaceID, workspaceID)
}

// Dashboard aggregates consume the whole active inventory. Materialize its
// ownership once so a low current-key estimate cannot turn the join into one
// route-only ownership probe per result, visiting every shared owner each time.
// Keep point/detail reads on the pushdown-friendly helper above.
func DashboardLatestStatistics(tx *gorm.DB, workspaceID uint) *gorm.DB {
	if tx.Dialector.Name() != "postgres" {
		return WorkspaceLatestStatistics(tx, workspaceID, true)
	}
	query := `WITH active_owners AS MATERIALIZED (
 SELECT proxy_id FROM user_proxies WHERE workspace_id = ? AND state = 'active'
)
SELECT pls.*, w.id AS checking_workspace_id
FROM workspaces w
JOIN active_owners up ON TRUE
JOIN proxy_latest_statistics pls ON pls.proxy_id = up.proxy_id
 AND pls.workspace_id = CASE WHEN w.checker_generation = 0 THEN 0 ELSE w.id END
LEFT JOIN proxy_checker_plans cp ON cp.workspace_id = w.id AND cp.proxy_id = pls.proxy_id AND cp.protocol_id = pls.protocol_id
WHERE w.id = ? AND pls.workspace_id IN (0, ?)
` + workspaceLatestStatisticsKeySQL
	return tx.Table("("+query+") pls", workspaceID, workspaceID, workspaceID)
}

// Current evidence uses the sparse override key, or the workspace default.
// Generation zero is solely the compatibility path for unmigrated test data.
const CurrentLatestStatisticsSQL = `
SELECT pls.*, up.workspace_id AS checking_workspace_id
FROM proxy_latest_statistics pls
JOIN user_proxies up ON up.proxy_id = pls.proxy_id
JOIN workspaces w ON w.id = up.workspace_id
LEFT JOIN proxy_checker_plans cp ON cp.workspace_id = up.workspace_id AND cp.proxy_id = pls.proxy_id AND cp.protocol_id = pls.protocol_id
WHERE NOT w.checker_dirty AND ((w.checker_generation = 0 AND pls.workspace_id = 0)
OR (w.checker_generation > 0 AND pls.workspace_id = up.workspace_id AND pls.config_id = COALESCE(cp.config_id,
CASE pls.protocol_id WHEN 1 THEN w.checker_http_config_id WHEN 2 THEN w.checker_https_config_id WHEN 3 THEN w.checker_socks4_config_id WHEN 4 THEN w.checker_socks5_config_id ELSE 0 END) AND pls.config_id <> 0))
`

func CurrentLatestStatistics(tx *gorm.DB, workspaceID uint) *gorm.DB {
	return WorkspaceLatestStatistics(tx, workspaceID, false)
}

const CurrentOverallStatusesSQL = `SELECT up.workspace_id, pos.proxy_id, pos.overall_alive, pos.last_checked_at
FROM proxy_overall_statuses pos JOIN user_proxies up ON up.proxy_id = pos.proxy_id
JOIN workspaces w ON w.id = up.workspace_id AND w.checker_generation = 0 AND NOT w.checker_dirty
UNION ALL
SELECT checking_workspace_id AS workspace_id, proxy_id,
CASE WHEN MAX(CASE WHEN alive THEN 1 ELSE 0 END) > 0 THEN TRUE ELSE FALSE END AS overall_alive,
MAX(checked_at) AS last_checked_at FROM (` + CurrentLatestStatisticsSQL + `) scoped WHERE scoped.workspace_id > 0 GROUP BY checking_workspace_id, proxy_id`

// Correlate candidates before aggregation. A grouped workspace-wide subquery
// cannot push an outer proxy filter down through GROUP BY.
func CurrentOverallStatusForProxySQL(workspaceExpr, proxyExpr string) string {
	return `SELECT legacy_up.workspace_id, pos.proxy_id, pos.overall_alive, pos.last_checked_at
FROM proxy_overall_statuses pos JOIN user_proxies legacy_up ON legacy_up.proxy_id = pos.proxy_id
JOIN workspaces w ON w.id = legacy_up.workspace_id AND w.checker_generation = 0 AND NOT w.checker_dirty
WHERE legacy_up.workspace_id = ` + workspaceExpr + ` AND pos.proxy_id = ` + proxyExpr + `
UNION ALL
SELECT checking_workspace_id AS workspace_id, proxy_id,
MAX(CASE WHEN alive THEN 1 ELSE 0 END) > 0 AS overall_alive, MAX(checked_at) AS last_checked_at
FROM (` + CurrentLatestStatisticsSQL + `) evidence
WHERE evidence.workspace_id > 0 AND evidence.checking_workspace_id = ` + workspaceExpr + ` AND evidence.proxy_id = ` + proxyExpr + `
GROUP BY checking_workspace_id, proxy_id`
}

func CurrentOverallStatusJoin(tx *gorm.DB, kind, workspaceExpr, proxyExpr string) string {
	if tx.Dialector.Name() == "postgres" {
		return kind + " JOIN LATERAL (" + CurrentOverallStatusForProxySQL(workspaceExpr, proxyExpr) + ") pos ON TRUE"
	}
	return kind + " JOIN (" + CurrentOverallStatusesSQL + ") pos ON pos.proxy_id = " + proxyExpr + " AND pos.workspace_id = " + workspaceExpr
}

// CurrentOverallHealthForCandidatesSQL computes current overall_alive for
// deduplicated (workspace_id, proxy_id) candidates. Joining directly against
// the primary-keyed workspaces table and placing the config_key predicate
// inside BOOL_OR(...) FILTER preserves accurate cardinality estimates so
// downstream joins choose hash/merge joins rather than Cartesian nested loops,
// while turning obsolete-only rows into NULL (unknown).
func CurrentOverallHealthForCandidatesSQL(candidatesCTE string) string {
	return `SELECT c.workspace_id, c.proxy_id, pos.overall_alive
FROM ` + candidatesCTE + ` c
JOIN workspaces w ON w.id = c.workspace_id AND w.checker_generation = 0
JOIN proxy_overall_statuses pos ON pos.proxy_id = c.proxy_id
UNION ALL
SELECT
	c.workspace_id,
	c.proxy_id,
	BOOL_OR(pls.alive) FILTER (
		WHERE pls.config_id <> 0
		  AND pls.config_id = COALESCE(cp.config_id,
			CASE pls.protocol_id
				WHEN 1 THEN w.checker_http_config_id
				WHEN 2 THEN w.checker_https_config_id
				WHEN 3 THEN w.checker_socks4_config_id
				WHEN 4 THEN w.checker_socks5_config_id
				ELSE 0
			END)
	) AS overall_alive
FROM ` + candidatesCTE + ` c
JOIN workspaces w ON w.id = c.workspace_id AND w.checker_generation > 0
JOIN proxy_latest_statistics pls
	ON pls.workspace_id = c.workspace_id AND pls.proxy_id = c.proxy_id
LEFT JOIN proxy_checker_plans cp
	ON cp.workspace_id = c.workspace_id AND cp.proxy_id = c.proxy_id AND cp.protocol_id = pls.protocol_id
GROUP BY c.workspace_id, c.proxy_id`
}

// WorkspaceProxyIDsByOverallStatusSQL selects proxy IDs from scopeSQL (which
// must yield proxy_id for workspaceID) whose current overall health matches the
// boolean alive parameter, skipping dirty workspaces.
// Placeholders: workspaceID, <scopeArgs...>, isAlive, isAlive.
func WorkspaceProxyIDsByOverallStatusSQL(scopeSQL string) string {
	return `WITH ws AS MATERIALIZED (
	SELECT id, checker_generation, checker_http_config_id, checker_https_config_id, checker_socks4_config_id, checker_socks5_config_id
	FROM workspaces
	WHERE id = ? AND NOT checker_dirty
),
scoped AS MATERIALIZED (
	` + scopeSQL + `
)
SELECT s.proxy_id
FROM ws w
JOIN scoped s ON TRUE
JOIN proxy_overall_statuses pos ON pos.proxy_id = s.proxy_id
WHERE w.checker_generation = 0 AND pos.overall_alive = ?
UNION ALL
SELECT s.proxy_id
FROM ws w
JOIN scoped s ON TRUE
JOIN proxy_latest_statistics pls ON pls.workspace_id = w.id AND pls.proxy_id = s.proxy_id
LEFT JOIN proxy_checker_plans cp ON cp.workspace_id = w.id AND cp.proxy_id = s.proxy_id AND cp.protocol_id = pls.protocol_id
WHERE w.checker_generation > 0
  AND pls.config_id <> 0
  AND pls.config_id = COALESCE(cp.config_id,
	CASE pls.protocol_id
		WHEN 1 THEN w.checker_http_config_id
		WHEN 2 THEN w.checker_https_config_id
		WHEN 3 THEN w.checker_socks4_config_id
		WHEN 4 THEN w.checker_socks5_config_id
		ELSE 0
	END)
GROUP BY s.proxy_id
HAVING BOOL_OR(pls.alive) = ?
ORDER BY proxy_id`
}

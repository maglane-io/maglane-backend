package dashboard

import (
	"cmp"
	"slices"
	"strings"

	"maglane/internal/domain"

	"gorm.io/gorm"
)

type dashboardCountryCount struct {
	Country string
	Count   uint
}

type dashboardReputationCount struct {
	Label string
	Count uint
}

type dashboardTopReputationProxy struct {
	ProxyID uint64
	IP      string
	Port    uint
	Score   float32
	Label   string
}

type dashboardInventorySummary struct {
	Countries     []dashboardCountryCount
	Reputations   []dashboardReputationCount
	TopProxy      dashboardTopReputationProxy
	TopProxyFound bool
	// Status, AliveByProtocol and AliveCountries are checker evidence. The projection keeps
	// refreshing while new checker settings apply, so the caller uses them
	// only when the workspace is not dirty.
	Status          statusBreakdown
	AliveByProtocol protocolBreakdown
	// AliveCountries leaves out countries without an alive route.
	AliveCountries []dashboardCountryCount
}

// The dashboard summaries use the same active ownership projection. Read that
// projection once; separate queries each scanned its wide table under cold
// dashboard demand. Materialization trades a bounded set of selected columns in
// temporary storage for those repeated base-table reads.
func loadDashboardInventorySummary(db *gorm.DB, workspaceID uint) (dashboardInventorySummary, error) {
	var rows []struct {
		Kind    string
		Value   string
		Count   uint
		Alive   uint
		ProxyID uint64
		IP      string
		Port    uint
		Score   float32
	}
	err := db.Raw(`WITH active_inventory AS MATERIALIZED (
		SELECT ufi.proxy_id, ufi.host, ufi.port, ufi.reputation_score, ufi.reputation_label,
			ufi.alive, ufi.health_overall IS NOT NULL AS checked,
			ufi.alive_http, ufi.alive_https, ufi.alive_socks4, ufi.alive_socks5,
			CASE WHEN LOWER(ufi.country) IN ('n/a', 'unknown', 'unk') THEN 'Unknown' ELSE ufi.country END AS country
		FROM user_proxy_filter_indexes ufi
		WHERE ufi.workspace_id = ? AND ufi.state = ?
	), tallies AS MATERIALIZED (
		SELECT SUM(CASE WHEN alive THEN 1 ELSE 0 END) AS alive,
			SUM(CASE WHEN checked AND NOT alive THEN 1 ELSE 0 END) AS dead,
			SUM(CASE WHEN checked OR alive THEN 0 ELSE 1 END) AS unchecked,
			SUM(CASE WHEN alive_http THEN 1 ELSE 0 END) AS http,
			SUM(CASE WHEN alive_https THEN 1 ELSE 0 END) AS https,
			SUM(CASE WHEN alive_socks4 THEN 1 ELSE 0 END) AS socks4,
			SUM(CASE WHEN alive_socks5 THEN 1 ELSE 0 END) AS socks5
		FROM active_inventory
	)
	SELECT 'country' AS kind, country AS value, COUNT(*) AS count, SUM(CASE WHEN alive THEN 1 ELSE 0 END) AS alive,
		CAST(0 AS BIGINT) AS proxy_id, '' AS ip, CAST(0 AS BIGINT) AS port, CAST(NULL AS REAL) AS score
	FROM active_inventory GROUP BY country
	UNION ALL
	SELECT 'reputation' AS kind, reputation_label AS value, COUNT(*) AS count, CAST(0 AS BIGINT) AS alive,
		CAST(0 AS BIGINT) AS proxy_id, '' AS ip, CAST(0 AS BIGINT) AS port, CAST(NULL AS REAL) AS score
	FROM active_inventory GROUP BY reputation_label
	UNION ALL
	SELECT 'tally' AS kind, tally.value, tally.count, CAST(0 AS BIGINT) AS alive,
		CAST(0 AS BIGINT) AS proxy_id, '' AS ip, CAST(0 AS BIGINT) AS port, CAST(NULL AS REAL) AS score
	FROM (SELECT 'alive' AS value, alive AS count FROM tallies
		UNION ALL SELECT 'dead', dead FROM tallies
		UNION ALL SELECT 'unchecked', unchecked FROM tallies
		UNION ALL SELECT 'http', http FROM tallies
		UNION ALL SELECT 'https', https FROM tallies
		UNION ALL SELECT 'socks4', socks4 FROM tallies
		UNION ALL SELECT 'socks5', socks5 FROM tallies) tally
	WHERE tally.count > 0
	UNION ALL
	SELECT 'top' AS kind, reputation_label AS value, CAST(0 AS BIGINT) AS count, CAST(0 AS BIGINT) AS alive,
		proxy_id, host AS ip, port, reputation_score AS score
	FROM (SELECT proxy_id, host, port, reputation_score, reputation_label
		FROM active_inventory WHERE reputation_score IS NOT NULL
		ORDER BY reputation_score DESC, proxy_id ASC LIMIT 1) top_proxy
	ORDER BY kind ASC, count DESC, value ASC`, workspaceID, domain.ManagedProxyStateActive).Scan(&rows).Error
	if err != nil {
		return dashboardInventorySummary{}, err
	}
	var summary dashboardInventorySummary
	tallies := make(map[string]int64, 7)
	for _, row := range rows {
		switch row.Kind {
		case "country":
			summary.Countries = append(summary.Countries, dashboardCountryCount{Country: row.Value, Count: row.Count})
			if row.Alive > 0 {
				summary.AliveCountries = append(summary.AliveCountries, dashboardCountryCount{Country: row.Value, Count: row.Alive})
			}
		case "reputation":
			summary.Reputations = append(summary.Reputations, dashboardReputationCount{Label: row.Value, Count: row.Count})
		case "tally":
			tallies[row.Value] = int64(row.Count)
		case "top":
			summary.TopProxy = dashboardTopReputationProxy{ProxyID: row.ProxyID, IP: row.IP, Port: row.Port, Score: row.Score, Label: row.Value}
			summary.TopProxyFound = row.ProxyID != 0
		}
	}
	slices.SortFunc(summary.AliveCountries, func(a, b dashboardCountryCount) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Country, b.Country))
	})
	summary.Status = statusBreakdown{Alive: tallies["alive"], Dead: tallies["dead"], Unchecked: tallies["unchecked"]}
	summary.AliveByProtocol = protocolBreakdown{HTTP: tallies["http"], HTTPS: tallies["https"], SOCKS4: tallies["socks4"], SOCKS5: tallies["socks5"]}
	return summary, nil
}

func normalizeDashboardCountry(country string) string {
	trimmed := strings.TrimSpace(country)
	if trimmed == "" {
		return "Unknown"
	}

	switch strings.ToLower(trimmed) {
	case "n/a", "unknown", "unk":
		return "Unknown"
	default:
		return trimmed
	}
}

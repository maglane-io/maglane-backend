package evidence

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"maglane/internal/domain"

	"gorm.io/gorm"
)

var (
	reputationLabelOrder = []string{"good", "neutral", "poor"}
	reputationLabelSet   = map[string]struct{}{
		"good":    {},
		"neutral": {},
		"poor":    {},
	}
)

const (
	UptimeFilterMin = "min"
	UptimeFilterMax = "max"
)

func CountAliveProxiesForProtocol(tx *gorm.DB, rotator *domain.RotatingProxy) (int, error) {
	var count int64
	err := BuildAliveProxyQuery(tx, rotator).
		Select("COUNT(DISTINCT proxies.id)").Scan(&count).Error
	return int(count), err
}

func BuildAliveProxyQuery(tx *gorm.DB, rotator *domain.RotatingProxy) *gorm.DB {
	workspaceID, protocolID := rotator.WorkspaceID, rotator.ProtocolID
	filterLabels := SanitizeRotatorReputationLabels(rotator.ReputationLabels)

	// Scope latest evidence to this workspace before joining shared ownership.
	// Joining the global current-evidence view expands every route's other owners.
	query := tx.
		Model(&domain.Proxy{}).
		Select("proxies.*").
		Joins("JOIN user_proxies up ON up.proxy_id = proxies.id AND up.workspace_id = ? AND up.state = ?", workspaceID, domain.ManagedProxyStateActive).
		Joins("JOIN workspaces checker_workspace ON checker_workspace.id = up.workspace_id AND NOT checker_workspace.checker_dirty").
		Joins("JOIN proxy_latest_statistics pls ON pls.proxy_id = proxies.id AND pls.workspace_id = CASE WHEN checker_workspace.checker_generation = 0 THEN 0 ELSE checker_workspace.id END AND pls.protocol_id = ? AND pls.alive = ? AND (pls.transport_protocol = 'tcp' OR pls.workspace_id = 0)", protocolID, true).
		Joins("LEFT JOIN proxy_checker_plans cp ON cp.workspace_id = up.workspace_id AND cp.proxy_id = proxies.id AND cp.protocol_id = pls.protocol_id").
		Where(`(checker_workspace.checker_generation = 0 OR
			(checker_workspace.checker_generation > 0 AND pls.config_id <> 0 AND
			pls.config_id = COALESCE(cp.config_id,
				CASE pls.protocol_id WHEN 1 THEN checker_workspace.checker_http_config_id WHEN 2 THEN checker_workspace.checker_https_config_id WHEN 3 THEN checker_workspace.checker_socks4_config_id WHEN 4 THEN checker_workspace.checker_socks5_config_id ELSE 0 END)))`)

	query = applyReputationFilter(query, filterLabels, rotator.Filters.MinReputationScore)
	query = applyRotatorFilters(query, rotator.Filters)
	return applyUptimeFilter(query, tx, protocolID, rotator.UptimeFilterType, rotator.UptimePercentage)
}

func applyReputationFilter(query *gorm.DB, labels []string, minimum *int) *gorm.DB {
	if !shouldApplyReputationFilter(labels) && minimum == nil {
		return query
	}
	query = query.Joins("JOIN proxy_reputations pr ON pr.proxy_id = proxies.id AND pr.kind = ?", domain.ProxyReputationKindOverall)
	if shouldApplyReputationFilter(labels) {
		query = query.Where("pr.label IN ?", labels)
	}
	if minimum != nil {
		query = query.Where("pr.score >= ?", *minimum)
	}
	return query
}

func applyUptimeFilter(query *gorm.DB, tx *gorm.DB, protocolID int, uptimeFilterType string, uptimePercentage *float64) *gorm.DB {
	normalizedType, normalizedPercentage := NormalizeRotatorUptimeFilter(uptimeFilterType, uptimePercentage)
	if normalizedType == "" || normalizedPercentage == nil {
		return query
	}

	// History records one physical request with compact signed config IDs
	// (+config_id = alive, -config_id = dead), scoped to this workspace and key.
	matchExpr := "(psr.evidence_id IN (pls.config_id, -pls.config_id) OR pls.config_id = ANY(psr.evidence_ids) OR -pls.config_id = ANY(psr.evidence_ids))"
	aliveExpr := "(psr.evidence_id = pls.config_id OR pls.config_id = ANY(psr.evidence_ids))"
	if tx.Dialector.Name() == "sqlite" {
		matchExpr = "(psr.evidence_id IN (pls.config_id, -pls.config_id) OR EXISTS (SELECT 1 FROM json_each(psr.evidence_ids) e WHERE CAST(e.value AS INTEGER) IN (pls.config_id, -pls.config_id)))"
		aliveExpr = "(psr.evidence_id = pls.config_id OR EXISTS (SELECT 1 FROM json_each(psr.evidence_ids) e WHERE CAST(e.value AS INTEGER) = pls.config_id))"
	}
	// Correlate history before matching evidence. A candidate cannot scan
	// retained history belonging to unrelated routes or workspaces.
	evidenceUptime := "SELECT ROUND(100.0 * SUM(CASE WHEN " + aliveExpr + " THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1) " +
		"FROM proxy_statistics psr " +
		"WHERE psr.proxy_id = proxies.id AND psr.protocol_id = ? AND psr.transport_protocol = 'tcp' " +
		"AND " + matchExpr
	legacyUptime := "SELECT ROUND(100.0 * SUM(CASE WHEN psr.alive THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 1) " +
		"FROM proxy_statistics psr WHERE psr.proxy_id = proxies.id AND psr.protocol_id = ?"
	comparison := ">="
	if normalizedType == UptimeFilterMax {
		comparison = "<="
	}
	return query.Where("(CASE WHEN pls.workspace_id = 0 THEN ("+legacyUptime+") ELSE ("+evidenceUptime+") END) "+comparison+" ?",
		protocolID, protocolID, *normalizedPercentage)
}

func shouldApplyReputationFilter(labels []string) bool {
	return len(labels) > 0 && len(labels) < len(reputationLabelOrder)
}

func SanitizeRotatorReputationLabels(labels []string) []string {
	if len(labels) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(labels))
	for _, raw := range labels {
		label := strings.ToLower(strings.TrimSpace(raw))
		if _, ok := reputationLabelSet[label]; ok {
			seen[label] = struct{}{}
		}
	}

	if len(seen) == 0 {
		return nil
	}

	result := make([]string, 0, len(seen))
	for _, label := range reputationLabelOrder {
		if _, ok := seen[label]; ok {
			result = append(result, label)
		}
	}
	return result
}

func NormalizeRotatorUptimeFilter(rawType string, rawPercentage *float64) (string, *float64) {
	filterType := strings.ToLower(strings.TrimSpace(rawType))
	if rawPercentage == nil {
		return "", nil
	}
	if filterType != UptimeFilterMin && filterType != UptimeFilterMax {
		return "", nil
	}

	value := *rawPercentage
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 100 {
		return "", nil
	}

	return filterType, new(math.Round(value*10) / 10)
}

func BuildAliveProxyCacheKey(rotator *domain.RotatingProxy) string {
	labels := SanitizeRotatorReputationLabels(rotator.ReputationLabels)
	uptimeType, uptimeValue := NormalizeRotatorUptimeFilter(rotator.UptimeFilterType, rotator.UptimePercentage)
	// Only strings, integers, booleans and a validated finite percentage.
	key, err := json.Marshal([]any{rotator.WorkspaceID, rotator.ProtocolID, labels, uptimeType, uptimeValue, rotator.Filters})
	if err != nil {
		return fmt.Sprintf("rotator:%d", rotator.ID)
	}
	return string(key)
}

package database

import (
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"
	"unicode"

	"maglane/internal/api/dto"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

const proxyTagSearchExistsSQL = "EXISTS (SELECT 1 FROM proxy_tag_assignments pta JOIN proxy_tags pt ON pt.id = pta.proxy_tag_id AND pt.workspace_id = pta.workspace_id WHERE pta.workspace_id = ufi.workspace_id AND pta.proxy_id = ufi.proxy_id AND pt.name_key LIKE ?)"

func isLikelyProxyIPSearch(search string) bool {
	_, _, _, ok := buildIPSearchNetwork(search)
	return ok
}

func buildIPSearchNetwork(search string) (network string, fallbackPrefix string, exact bool, ok bool) {
	search = strings.TrimSpace(search)
	if search == "" {
		return "", "", false, false
	}

	if host, _, err := net.SplitHostPort(search); err == nil {
		search = host
	} else if strings.HasPrefix(search, "[") && strings.HasSuffix(search, "]") {
		search = strings.TrimSpace(search[1 : len(search)-1])
	}

	if prefix, err := netip.ParsePrefix(search); err == nil {
		prefix = prefix.Masked()
		address := prefix.Addr().Unmap()
		if address.Is4() && prefix.Addr().Is6() {
			return "", "", false, false
		}
		exact = prefix.Bits() == prefix.Addr().BitLen()
		fallbackPrefix = address.String()
		if !exact {
			fallbackPrefix = strings.TrimSuffix(fallbackPrefix, "::")
		}
		return prefix.String(), fallbackPrefix, exact, true
	}

	if address, err := netip.ParseAddr(search); err == nil {
		address = address.Unmap()
		return netip.PrefixFrom(address, address.BitLen()).String(), address.String(), true, true
	}

	parts := strings.Split(search, ".")
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	if len(parts) == 0 || len(parts) > 4 {
		return "", "", false, false
	}

	octets := make([]int, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			return "", "", false, false
		}
		value, err := strconv.Atoi(part)
		if err != nil || value < 0 || value > 255 {
			return "", "", false, false
		}
		octets = append(octets, value)
	}

	canonicalParts := make([]string, 4)
	for index := 0; index < 4; index++ {
		if index < len(octets) {
			canonicalParts[index] = strconv.Itoa(octets[index])
		} else {
			canonicalParts[index] = "0"
		}
	}

	fallbackParts := make([]string, len(octets))
	for index, octet := range octets {
		fallbackParts[index] = strconv.Itoa(octet)
	}
	exact = len(octets) == 4
	return strings.Join(canonicalParts, ".") + "/" + strconv.Itoa(len(octets)*8), strings.Join(fallbackParts, "."), exact, true
}

func canUseIndexedProxyTextSearch(lowerSearch string) bool {
	lowerSearch = strings.ToLower(strings.TrimSpace(lowerSearch))
	if lowerSearch == "" || lowerSearch == "alive" || lowerSearch == "dead" {
		return false
	}
	if _, err := strconv.ParseUint(lowerSearch, 10, 16); err == nil {
		return false
	}
	if strings.ContainsAny(lowerSearch, "%_\\") {
		return false
	}
	run := 0
	for _, r := range lowerSearch {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			run++
			if run >= 3 {
				return true
			}
		} else {
			run = 0
		}
	}
	return false
}

func findMatchingProxyTextFilterValuesPostgres(db *gorm.DB, workspaceID uint, pattern string) (countries, types, anonymityLevels, reputationLabels []string, err error) {
	var rows []proxyFilterValueRow
	err = db.Raw(`
		WITH RECURSIVE
			country_vals(val) AS (
				(SELECT LOWER(ufi.country) FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? ORDER BY LOWER(ufi.country) LIMIT 1)
				UNION ALL
				SELECT (SELECT LOWER(ufi.country) FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? AND LOWER(ufi.country) > prev.val ORDER BY LOWER(ufi.country) LIMIT 1)
				FROM country_vals prev WHERE prev.val IS NOT NULL
			),
			type_vals(val) AS (
				(SELECT LOWER(ufi.estimated_type) FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? ORDER BY LOWER(ufi.estimated_type) LIMIT 1)
				UNION ALL
				SELECT (SELECT LOWER(ufi.estimated_type) FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? AND LOWER(ufi.estimated_type) > prev.val ORDER BY LOWER(ufi.estimated_type) LIMIT 1)
				FROM type_vals prev WHERE prev.val IS NOT NULL
			),
			anonymity_vals(val) AS (
				(SELECT LOWER(ufi.anonymity_level) FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? ORDER BY LOWER(ufi.anonymity_level) LIMIT 1)
				UNION ALL
				SELECT (SELECT LOWER(ufi.anonymity_level) FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? AND LOWER(ufi.anonymity_level) > prev.val ORDER BY LOWER(ufi.anonymity_level) LIMIT 1)
				FROM anonymity_vals prev WHERE prev.val IS NOT NULL
			),
			reputation_vals(val) AS (
				(SELECT ufi.reputation_label FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? ORDER BY ufi.reputation_label LIMIT 1)
				UNION ALL
				SELECT (SELECT ufi.reputation_label FROM user_proxy_filter_indexes ufi WHERE ufi.workspace_id = ? AND ufi.reputation_label > prev.val ORDER BY ufi.reputation_label LIMIT 1)
				FROM reputation_vals prev WHERE prev.val IS NOT NULL
			)
		SELECT 'country' AS kind, val AS value FROM country_vals WHERE val IS NOT NULL AND val LIKE ?
		UNION ALL
		SELECT 'type' AS kind, val AS value FROM type_vals WHERE val IS NOT NULL AND val LIKE ?
		UNION ALL
		SELECT 'anonymity' AS kind, val AS value FROM anonymity_vals WHERE val IS NOT NULL AND val LIKE ?
		UNION ALL
		SELECT 'reputation' AS kind, val AS value FROM reputation_vals WHERE val IS NOT NULL AND val LIKE ?
	`,
		workspaceID, workspaceID,
		workspaceID, workspaceID,
		workspaceID, workspaceID,
		workspaceID, workspaceID,
		pattern, pattern, pattern, pattern,
	).Scan(&rows).Error
	if err != nil {
		return nil, nil, nil, nil, err
	}
	for _, row := range rows {
		switch row.Kind {
		case "country":
			countries = append(countries, row.Value)
		case "type":
			types = append(types, row.Value)
		case "anonymity":
			anonymityLevels = append(anonymityLevels, row.Value)
		case "reputation":
			reputationLabels = append(reputationLabels, row.Value)
		}
	}
	return countries, types, anonymityLevels, reputationLabels, nil
}

func buildProxySearchIDQuery(workspaceID uint, filterQuery *gorm.DB, lowerSearch string) (*gorm.DB, bool) {
	if pg.IsPostgresDialect(pg.DB) && canUseIndexedProxyTextSearch(lowerSearch) {
		pattern := "%" + strings.ToLower(strings.TrimSpace(lowerSearch)) + "%"
		countries, types, anonymityLevels, reputationLabels, err := findMatchingProxyTextFilterValuesPostgres(pg.DB, workspaceID, pattern)
		if err == nil {
			branches := make([]any, 0, 6)
			hostBranch := pg.DB.Table("proxies p").
				Select("ufi.proxy_id AS id").
				Joins("JOIN user_proxy_filter_indexes ufi ON ufi.workspace_id = ? AND ufi.proxy_id = p.id", workspaceID).
				Where("LOWER(COALESCE(p.host, '')) LIKE ?", pattern)
			tagBranch := pg.DB.Table("proxy_tags pt").
				Select("ufi.proxy_id AS id").
				Joins("JOIN proxy_tag_assignments pta ON pta.workspace_id = pt.workspace_id AND pta.proxy_tag_id = pt.id").
				Joins("JOIN user_proxy_filter_indexes ufi ON ufi.workspace_id = pta.workspace_id AND ufi.proxy_id = pta.proxy_id").
				Where("pt.workspace_id = ? AND pt.name_key LIKE ?", workspaceID, pattern)
			branches = append(branches, hostBranch, tagBranch)
			if len(countries) > 0 {
				branches = append(branches, pg.DB.Table("user_proxy_filter_indexes ufi").
					Select("ufi.proxy_id AS id").
					Where("ufi.workspace_id = ? AND LOWER(ufi.country) IN ?", workspaceID, countries))
			}
			if len(types) > 0 {
				branches = append(branches, pg.DB.Table("user_proxy_filter_indexes ufi").
					Select("ufi.proxy_id AS id").
					Where("ufi.workspace_id = ? AND LOWER(ufi.estimated_type) IN ?", workspaceID, types))
			}
			if len(anonymityLevels) > 0 {
				branches = append(branches, pg.DB.Table("user_proxy_filter_indexes ufi").
					Select("ufi.proxy_id AS id").
					Where("ufi.workspace_id = ? AND LOWER(ufi.anonymity_level) IN ?", workspaceID, anonymityLevels))
			}
			if len(reputationLabels) > 0 {
				branches = append(branches, pg.DB.Table("user_proxy_filter_indexes ufi").
					Select("ufi.proxy_id AS id").
					Where("ufi.workspace_id = ? AND ufi.reputation_label IN ?", workspaceID, reputationLabels))
			}
			placeholders := make([]string, len(branches))
			for i := range placeholders {
				placeholders[i] = "(?)"
			}
			query := pg.DB.Table("("+strings.Join(placeholders, " UNION ")+") AS text_matched", branches...).
				Select("text_matched.id AS id")
			if filterQuery != nil {
				query = query.Where("text_matched.id IN (?)", filterQuery)
			}
			return query, true
		}
	}

	query := pg.DB.Table("user_proxy_filter_indexes ufi").
		Select("ufi.proxy_id AS id").
		Where("ufi.workspace_id = ?", workspaceID)

	if filterQuery != nil {
		query = query.Where("ufi.proxy_id IN (?)", filterQuery)
	}

	return applyProxySearchQueryForWorkspace(query, workspaceID, lowerSearch), false
}

func buildProxyIPSearchIDQuery(workspaceID uint, filterQuery *gorm.DB, network, fallbackPrefix, lowerSearch string, exact bool) *gorm.DB {
	tagPattern := "%" + strings.ToLower(strings.TrimSpace(lowerSearch)) + "%"
	if pg.IsPostgresDialect(pg.DB) {
		ipBranch := pg.DB.Table("proxies p").
			Select("ufi.proxy_id AS id").
			Joins("JOIN user_proxy_filter_indexes ufi ON ufi.workspace_id = ? AND ufi.proxy_id = p.id", workspaceID).
			Where("p.ip_address <<= ?::cidr", network)
		tagBranch := pg.DB.Table("proxy_tags pt").
			Select("ufi.proxy_id AS id").
			Joins("JOIN proxy_tag_assignments pta ON pta.workspace_id = pt.workspace_id AND pta.proxy_tag_id = pt.id").
			Joins("JOIN user_proxy_filter_indexes ufi ON ufi.workspace_id = pta.workspace_id AND ufi.proxy_id = pta.proxy_id").
			Where("pt.workspace_id = ? AND pt.name_key LIKE ?", workspaceID, tagPattern)
		query := pg.DB.Table("((?) UNION (?)) AS ip_matched", ipBranch, tagBranch).
			Select("ip_matched.id AS id")
		if filterQuery != nil {
			query = query.Where("ip_matched.id IN (?)", filterQuery)
		}
		return query
	}

	query := pg.DB.Table("user_proxy_filter_indexes ufi").
		Select("ufi.proxy_id AS id").
		Joins("JOIN proxies p ON p.id = ufi.proxy_id").
		Where("ufi.workspace_id = ?", workspaceID)
	if exact {
		query = query.Where("(p.ip_address = ? OR "+proxyTagSearchExistsSQL+")", fallbackPrefix, tagPattern)
	} else {
		query = query.Where("(p.ip_address LIKE ? OR "+proxyTagSearchExistsSQL+")", fallbackPrefix+"%", tagPattern)
	}

	if filterQuery != nil {
		query = query.Where("ufi.proxy_id IN (?)", filterQuery)
	}

	return query
}

func applyProxySearchQuery(query *gorm.DB, lowerSearch string) *gorm.DB {
	whereSQL, args := buildProxySearchPredicate(lowerSearch)
	if whereSQL == "" || len(args) == 0 {
		return query
	}
	return query.Where(whereSQL, args...)
}

func applyProxySearchQueryForWorkspace(query *gorm.DB, workspaceID uint, lowerSearch string) *gorm.DB {
	if pg.IsPostgresDialect(query) && !strings.ContainsAny(lowerSearch, "%_\\\x1f") {
		whereSQL, args := buildProxySearchPredicatePostgres(workspaceID, lowerSearch)
		if whereSQL == "" || len(args) == 0 {
			return query
		}
		return query.Where(whereSQL, args...)
	}
	return applyProxySearchQuery(query, lowerSearch)
}

func buildProxySearchPredicatePostgres(workspaceID uint, lowerSearch string) (string, []interface{}) {
	lowerSearch = strings.ToLower(strings.TrimSpace(lowerSearch))
	if lowerSearch == "" {
		return "", nil
	}

	pattern := "%" + lowerSearch + "%"
	// Fold all searched text columns into one LOWER(...) + LIKE check per row
	// (callers exclude LIKE wildcards/escapes and ASCII unit separator so
	// cross-column matches cannot occur) and use an uncorrelated tag subquery
	// so PostgreSQL hashes matching tag proxy IDs once.
	conditions := []string{
		"LOWER(COALESCE(ufi.host, '') || E'\\x1f' || ufi.estimated_type || E'\\x1f' || ufi.country || E'\\x1f' || ufi.anonymity_level || E'\\x1f' || ufi.reputation_label) LIKE ?",
		"ufi.proxy_id IN (SELECT pta.proxy_id FROM proxy_tag_assignments pta JOIN proxy_tags pt ON pt.id = pta.proxy_tag_id AND pt.workspace_id = pta.workspace_id WHERE pta.workspace_id = ? AND pt.name_key LIKE ?)",
	}
	args := []interface{}{
		pattern,
		workspaceID,
		pattern,
	}

	switch lowerSearch {
	case "alive":
		conditions = append(conditions, "ufi.alive = ?")
		args = append(args, true)
	case "dead":
		conditions = append(conditions, "ufi.alive = ?")
		args = append(args, false)
	}

	if numericValue, err := strconv.ParseUint(lowerSearch, 10, 16); err == nil {
		conditions = append(conditions, "ufi.port = ?")
		args = append(args, uint16(numericValue))
		conditions = append(conditions, "ufi.response_time = ?")
		args = append(args, uint16(numericValue))
	}

	return "(" + strings.Join(conditions, " OR ") + ")", args
}

func buildProxySearchPredicate(lowerSearch string) (string, []interface{}) {
	lowerSearch = strings.ToLower(strings.TrimSpace(lowerSearch))
	if lowerSearch == "" {
		return "", nil
	}

	pattern := "%" + lowerSearch + "%"
	conditions := []string{
		"LOWER(COALESCE(ufi.host, '')) LIKE ?",
		"LOWER(ufi.estimated_type) LIKE ?",
		"LOWER(ufi.country) LIKE ?",
		"LOWER(ufi.anonymity_level) LIKE ?",
		"ufi.reputation_label LIKE ?",
		proxyTagSearchExistsSQL,
	}
	args := []interface{}{
		pattern,
		pattern,
		pattern,
		pattern,
		pattern,
		pattern,
	}

	switch lowerSearch {
	case "alive":
		conditions = append(conditions, "ufi.alive = ?")
		args = append(args, true)
	case "dead":
		conditions = append(conditions, "ufi.alive = ?")
		args = append(args, false)
	}

	if numericValue, err := strconv.ParseUint(lowerSearch, 10, 16); err == nil {
		conditions = append(conditions, "ufi.port = ?")
		args = append(args, uint16(numericValue))
		conditions = append(conditions, "ufi.response_time = ?")
		args = append(args, uint16(numericValue))
	}

	return "(" + strings.Join(conditions, " OR ") + ")", args
}

func filterProxiesBySearch(proxies []dto.ProxyInfo, search string) []dto.ProxyInfo {
	if search == "" {
		return proxies
	}

	filtered := make([]dto.ProxyInfo, 0, len(proxies))
	for _, proxy := range proxies {
		if proxyMatchesSearch(proxy, search) {
			filtered = append(filtered, proxy)
		}
	}

	return filtered
}

func proxyMatchesSearch(proxy dto.ProxyInfo, search string) bool {
	lowerSearch := strings.ToLower(strings.TrimSpace(search))
	if lowerSearch == "" {
		return true
	}

	ipLower := strings.ToLower(proxy.IP)
	if strings.Contains(ipLower, lowerSearch) || strings.Contains(lowerSearch, ipLower) {
		return true
	}

	portStr := strconv.FormatUint(uint64(proxy.Port), 10)
	if strings.Contains(portStr, lowerSearch) || strings.Contains(lowerSearch, portStr) {
		return true
	}

	fields := []string{
		strings.ToLower(proxy.EstimatedType),
		strings.ToLower(proxy.Country),
		strings.ToLower(proxy.AnonymityLevel),
	}
	for _, tag := range proxy.Tags {
		name := strings.ToLower(strings.TrimSpace(tag.Name))
		if name != "" && (strings.Contains(name, lowerSearch) || strings.Contains(lowerSearch, name)) {
			return true
		}
	}

	for _, field := range fields {
		if field == "" {
			continue
		}
		if strings.Contains(field, lowerSearch) || strings.Contains(lowerSearch, field) {
			return true
		}
	}

	responseStr := strconv.Itoa(int(proxy.ResponseTime))
	if strings.Contains(responseStr, lowerSearch) || strings.Contains(lowerSearch, responseStr) {
		return true
	}

	aliveLabel := "dead"
	if proxy.Alive {
		aliveLabel = "alive"
	}
	if strings.Contains(aliveLabel, lowerSearch) || strings.Contains(lowerSearch, aliveLabel) {
		return true
	}

	if !proxy.LatestCheck.IsZero() {
		timestamp := strings.ToLower(proxy.LatestCheck.Format(time.RFC3339))
		if strings.Contains(timestamp, lowerSearch) || strings.Contains(lowerSearch, timestamp) {
			return true
		}
	}

	if proxy.Reputation != nil {
		if proxy.Reputation.Overall != nil {
			label := strings.ToLower(strings.TrimSpace(proxy.Reputation.Overall.Label))
			if label != "" && (strings.Contains(label, lowerSearch) || strings.Contains(lowerSearch, label)) {
				return true
			}

			score := strings.TrimSpace(strconv.FormatFloat(float64(proxy.Reputation.Overall.Score), 'f', -1, 32))
			if score != "" && (strings.Contains(score, lowerSearch) || strings.Contains(lowerSearch, score)) {
				return true
			}
		}

		for protocol, rep := range proxy.Reputation.Protocols {
			protocolLower := strings.ToLower(strings.TrimSpace(protocol))
			if protocolLower != "" && (strings.Contains(protocolLower, lowerSearch) || strings.Contains(lowerSearch, protocolLower)) {
				return true
			}

			label := strings.ToLower(strings.TrimSpace(rep.Label))
			if label != "" && (strings.Contains(label, lowerSearch) || strings.Contains(lowerSearch, label)) {
				return true
			}

			score := strings.TrimSpace(strconv.FormatFloat(float64(rep.Score), 'f', -1, 32))
			if score != "" && (strings.Contains(score, lowerSearch) || strings.Contains(lowerSearch, score)) {
				return true
			}
		}
	}

	return false
}

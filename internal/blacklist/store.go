package blacklist

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/charmbracelet/log"

	"github.com/jackc/pgx/v5"

	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

const (
	blacklistInsertBatchSize     = 500
	blacklistRangeQueryBatchSize = 100
	// blacklistQueryBatchSize bounds the addresses or proxy IDs bound to one
	// statement. PostgreSQL accepts at most 65535 parameters.
	blacklistQueryBatchSize = 10000

	// blacklistSourceSeparator joins the sources of an entry that several lists
	// contain. No request can be made to a URL that holds a newline.
	blacklistSourceSeparator = "\n"
	// maxBlacklistSourceLength is the width of the source columns.
	maxBlacklistSourceLength = 512
)

// ListBlacklistedIPs returns all stored blacklist entries as normalized IP strings.
func ListBlacklistedIPs(ctx context.Context) ([]string, error) {
	if pg.DB == nil {
		return nil, errors.New("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var ips []string
	if err := db.Model(&domain.BlacklistedIP{}).Pluck("ip", &ips).Error; err != nil {
		return nil, err
	}
	return ips, nil
}

// ListBlacklistedRanges returns all stored ranges in normalized CIDR form.
func ListBlacklistedRanges(ctx context.Context) ([]domain.BlacklistedRange, error) {
	if pg.DB == nil {
		return nil, errors.New("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var rows []struct {
		ID     uint64 `gorm:"column:id"`
		CIDR   string `gorm:"column:cidr"`
		Source string `gorm:"column:source"`
	}
	if err := db.Raw("SELECT id, cidr::text AS cidr, source FROM blacklisted_ranges ORDER BY cidr ASC").Scan(&rows).Error; err != nil {
		return nil, err
	}
	ranges := make([]domain.BlacklistedRange, 0, len(rows))
	invalidCount := 0
	for _, row := range rows {
		cidr := strings.TrimSpace(row.CIDR)
		normalized, err := normalizeCIDR(cidr)
		if err != nil {
			invalidCount++
			continue
		}
		ranges = append(ranges, domain.BlacklistedRange{
			ID:     row.ID,
			CIDR:   normalized,
			Source: row.Source,
		})
	}
	if invalidCount > 0 {
		log.Warn("Blacklist range parse failures", "count", invalidCount)
	}

	return ranges, nil
}

// listEntriesFromSources returns the stored entries that at least one of the
// given sources reported, attributed to those sources only.
func listEntriesFromSources(ctx context.Context, sources []string) ([]domain.BlacklistedIP, []domain.BlacklistedRange, error) {
	if pg.DB == nil {
		return nil, nil, errors.New("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var storedIPs []domain.BlacklistedIP
	if err := db.Select("ip", "source").Find(&storedIPs).Error; err != nil {
		return nil, nil, err
	}
	storedRanges, err := ListBlacklistedRanges(ctx)
	if err != nil {
		return nil, nil, err
	}

	var ips []domain.BlacklistedIP
	for _, entry := range storedIPs {
		if source := commonSources(entry.Source, sources); source != "" {
			ips = append(ips, domain.BlacklistedIP{IP: entry.IP, Source: source})
		}
	}
	var ranges []domain.BlacklistedRange
	for _, entry := range storedRanges {
		if source := commonSources(entry.Source, sources); source != "" {
			ranges = append(ranges, domain.BlacklistedRange{CIDR: entry.CIDR, Source: source})
		}
	}
	return ips, ranges, nil
}

// commonSources reduces a stored source value to the given sources.
func commonSources(stored string, sources []string) string {
	var common []string
	for source := range strings.SplitSeq(stored, blacklistSourceSeparator) {
		if slices.Contains(sources, source) {
			common = append(common, source)
		}
	}
	return strings.Join(common, blacklistSourceSeparator)
}

// mergeSources adds sources to a stored source value. A source that does not
// fit the column is left out.
func mergeSources(stored, added string) string {
	for source := range strings.SplitSeq(added, blacklistSourceSeparator) {
		if slices.Contains(strings.Split(stored, blacklistSourceSeparator), source) {
			continue
		}
		if merged := stored + blacklistSourceSeparator + source; len(merged) <= maxBlacklistSourceLength {
			stored = merged
		}
	}
	return stored
}

// ReplaceBlacklistData truncates and bulk-loads blacklist entries using COPY (or a batch fallback).
// Either way it runs in one transaction, so a failure keeps the previous entries.
func ReplaceBlacklistData(ctx context.Context, ips []domain.BlacklistedIP, ranges []domain.BlacklistedRange) (int, int, error) {
	if pg.DB == nil {
		return 0, 0, errors.New("database not initialised")
	}

	cleanIPs := dedupeIPs(ips)
	cleanRanges := dedupeRanges(ranges)

	if len(cleanIPs) == 0 && len(cleanRanges) == 0 {
		// Still clear existing entries to align with "replace" semantics.
		db := pg.DB
		if ctx != nil {
			db = db.WithContext(ctx)
		}
		if err := db.Exec("TRUNCATE TABLE blacklisted_ips, blacklisted_ranges RESTART IDENTITY").Error; err != nil {
			return 0, 0, err
		}
		return 0, 0, nil
	}

	if len(cleanRanges) == 0 {
		if dsn := pg.GetDSN(); dsn != "" {
			if ipCount, rangeCount, err := replaceBlacklistWithCopy(ctx, dsn, cleanIPs, cleanRanges); err == nil {
				return ipCount, rangeCount, nil
			}
		}
	}

	ipCount, rangeCount, err := replaceBlacklistWithBatches(ctx, cleanIPs, cleanRanges)
	return ipCount, rangeCount, err
}

func replaceBlacklistWithCopy(ctx context.Context, dsn string, ips []domain.BlacklistedIP, ranges []domain.BlacklistedRange) (int, int, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	conn, err := pg.ConnectNative(ctx, dsn)
	if err != nil {
		return 0, 0, err
	}
	defer conn.Close(ctx)

	tx, err := conn.Begin(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, "TRUNCATE TABLE blacklisted_ips, blacklisted_ranges RESTART IDENTITY"); err != nil {
		return 0, 0, err
	}

	if len(ips) > 0 {
		rows := make([][]any, len(ips))
		for i := range ips {
			rows[i] = []any{ips[i].IP, ips[i].Source}
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"blacklisted_ips"}, []string{"ip", "source"}, pgx.CopyFromRows(rows)); err != nil {
			return 0, 0, err
		}
	}

	rangeInserted := 0
	if len(ranges) > 0 {
		rows := make([][]any, 0, len(ranges))
		emptyCIDR := 0
		for i := range ranges {
			cidr := strings.TrimSpace(ranges[i].CIDR)
			if cidr == "" {
				emptyCIDR++
				continue
			}
			rows = append(rows, []any{cidr, ranges[i].Source})
		}
		if emptyCIDR > 0 {
			log.Warn("Blacklist ranges missing CIDR", "count", emptyCIDR)
		}
		if len(rows) > 0 {
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{"blacklisted_ranges"}, []string{"cidr", "source"}, pgx.CopyFromRows(rows)); err != nil {
				return 0, 0, err
			}
			rangeInserted = len(rows)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, 0, err
	}

	return len(ips), rangeInserted, nil
}

func replaceBlacklistWithBatches(ctx context.Context, ips []domain.BlacklistedIP, ranges []domain.BlacklistedRange) (int, int, error) {
	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	filtered := make([]domain.BlacklistedRange, 0, len(ranges))
	for _, r := range ranges {
		if r.CIDR == "" {
			continue
		}
		filtered = append(filtered, r)
	}

	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("TRUNCATE TABLE blacklisted_ips, blacklisted_ranges RESTART IDENTITY").Error; err != nil {
			return err
		}
		if len(ips) > 0 {
			if err := tx.CreateInBatches(ips, blacklistInsertBatchSize).Error; err != nil {
				return err
			}
		}
		return insertBlacklistRanges(tx, filtered, blacklistInsertBatchSize)
	})
	if err != nil {
		return 0, 0, err
	}
	return len(ips), len(filtered), nil
}

func insertBlacklistRanges(db *gorm.DB, ranges []domain.BlacklistedRange, batchSize int) error {
	if len(ranges) == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = blacklistInsertBatchSize
	}

	for i := 0; i < len(ranges); i += batchSize {
		end := i + batchSize
		if end > len(ranges) {
			end = len(ranges)
		}

		batch := ranges[i:end]
		placeholders := make([]string, 0, len(batch))
		args := make([]any, 0, len(batch)*2)

		for _, r := range batch {
			cidr := strings.TrimSpace(r.CIDR)
			if cidr == "" {
				continue
			}
			placeholders = append(placeholders, "(?::cidr, ?)")
			args = append(args, cidr, r.Source)
		}

		if len(placeholders) == 0 {
			continue
		}

		stmt := fmt.Sprintf(
			"INSERT INTO blacklisted_ranges (cidr, source) VALUES %s",
			strings.Join(placeholders, ","),
		)

		if err := db.Exec(stmt, args...).Error; err != nil {
			return err
		}
	}

	return nil
}

func dedupeIPs(ips []domain.BlacklistedIP) []domain.BlacklistedIP {
	if len(ips) == 0 {
		return nil
	}

	seen := make(map[string]domain.BlacklistedIP, len(ips))
	for _, ip := range ips {
		normalized := normalizeIP(ip.IP)
		if normalized == "" {
			continue
		}
		if existing, ok := seen[normalized]; ok {
			existing.Source = mergeSources(existing.Source, ip.Source)
			seen[normalized] = existing
			continue
		}
		ip.IP = normalized
		seen[normalized] = ip
	}

	out := make([]domain.BlacklistedIP, 0, len(seen))
	for _, ip := range seen {
		out = append(out, ip)
	}
	return out
}

func dedupeRanges(ranges []domain.BlacklistedRange) []domain.BlacklistedRange {
	if len(ranges) == 0 {
		return nil
	}

	seenCIDR := make(map[string]string, len(ranges))
	for _, r := range ranges {
		cidr, err := normalizeCIDR(r.CIDR)
		if err != nil {
			continue
		}
		if source, ok := seenCIDR[cidr]; ok {
			seenCIDR[cidr] = mergeSources(source, r.Source)
			continue
		}
		seenCIDR[cidr] = r.Source
	}

	if len(seenCIDR) == 0 {
		return nil
	}

	result := make([]domain.BlacklistedRange, 0, len(seenCIDR))
	for cidr, source := range seenCIDR {
		result = append(result, domain.BlacklistedRange{
			CIDR:   cidr,
			Source: source,
		})
	}

	return result
}

// RemoveProxiesByIPs removes proxy/user associations for proxies whose IP is in the given list.
// It returns the number of user-proxy relations removed and any orphaned proxies that can be purged from queues.
func RemoveProxiesByIPs(ctx context.Context, ips []string) (int64, []domain.Proxy, error) {
	if pg.DB == nil {
		return 0, nil, errors.New("database not initialised")
	}

	normalized := normalizeIPList(ips)
	if len(normalized) == 0 {
		return 0, nil, nil
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var proxies []domain.Proxy
	for batch := range slices.Chunk(normalized, blacklistQueryBatchSize) {
		matched, err := loadProxiesWithWorkspaces(db, "ip_address IN ?", batch)
		if err != nil {
			return 0, nil, err
		}
		proxies = append(proxies, matched...)
	}

	if len(proxies) == 0 {
		return 0, nil, nil
	}

	perUser := make(map[uint][]int)
	orphanSet := make(map[uint64]domain.Proxy)
	for _, proxy := range proxies {
		if len(proxy.Workspaces) == 0 {
			orphanSet[proxy.ID] = proxy
			continue
		}
		for _, user := range proxy.Workspaces {
			perUser[user.ID] = append(perUser[user.ID], int(proxy.ID))
		}
	}

	var (
		totalRemoved int64
	)

	for userID, proxyIDs := range perUser {
		removed, orphans, err := database.DeleteProxyRelation(userID, proxyIDs)
		if err != nil {
			return totalRemoved, nil, err
		}
		totalRemoved += removed
		for _, orphan := range orphans {
			orphanSet[orphan.ID] = orphan
		}
	}

	orphaned := make([]domain.Proxy, 0, len(orphanSet))
	for _, proxy := range orphanSet {
		orphaned = append(orphaned, proxy)
	}

	return totalRemoved, orphaned, nil
}

func normalizeCIDR(raw string) (string, error) {
	prefix, err := netip.ParsePrefix(strings.TrimSpace(raw))
	if err != nil {
		return "", err
	}
	if prefix.Addr().Is4In6() {
		return "", fmt.Errorf("IPv4-mapped IPv6 CIDR is not supported: %s", raw)
	}
	prefix = prefix.Masked()
	return prefix.String(), nil
}

func normalizeIPList(ips []string) []string {
	if len(ips) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(ips))
	out := make([]string, 0, len(ips))

	for _, raw := range ips {
		ip := normalizeIP(raw)
		if ip == "" {
			continue
		}
		if _, ok := seen[ip]; ok {
			continue
		}
		seen[ip] = struct{}{}
		out = append(out, ip)
	}

	return out
}

// RemoveProxiesByRanges removes proxies whose IP falls inside any of the provided ranges.
func RemoveProxiesByRanges(ctx context.Context, ranges []domain.BlacklistedRange) (int64, []domain.Proxy, error) {
	if pg.DB == nil {
		return 0, nil, errors.New("database not initialised")
	}
	if len(ranges) == 0 {
		return 0, nil, nil
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	prefixes := make([]netip.Prefix, 0, len(ranges))
	seenPrefixes := make(map[string]struct{}, len(ranges))
	for _, r := range ranges {
		normalized, err := normalizeCIDR(r.CIDR)
		if err != nil {
			continue
		}
		if _, exists := seenPrefixes[normalized]; exists {
			continue
		}
		seenPrefixes[normalized] = struct{}{}
		prefix, _ := netip.ParsePrefix(normalized)
		prefixes = append(prefixes, prefix)
	}
	if len(prefixes) == 0 {
		return 0, nil, nil
	}

	proxies, err := findProxiesInIPRanges(db, prefixes)
	if err != nil {
		return 0, nil, err
	}

	if len(proxies) == 0 {
		return 0, nil, nil
	}

	perUser := make(map[uint][]int)
	orphanSet := make(map[uint64]domain.Proxy)
	for _, proxy := range proxies {
		if len(proxy.Workspaces) == 0 {
			orphanSet[proxy.ID] = proxy
			continue
		}
		for _, user := range proxy.Workspaces {
			perUser[user.ID] = append(perUser[user.ID], int(proxy.ID))
		}
	}

	var totalRemoved int64
	for userID, proxyIDs := range perUser {
		removed, orphans, err := database.DeleteProxyRelation(userID, proxyIDs)
		if err != nil {
			return totalRemoved, nil, err
		}
		totalRemoved += removed
		for _, orphan := range orphans {
			orphanSet[orphan.ID] = orphan
		}
	}

	orphaned := make([]domain.Proxy, 0, len(orphanSet))
	for _, proxy := range orphanSet {
		orphaned = append(orphaned, proxy)
	}

	return totalRemoved, orphaned, nil
}

// loadProxiesWithWorkspaces loads the matching proxies in chunks, because
// preloading their workspaces binds one parameter per proxy.
func loadProxiesWithWorkspaces(db *gorm.DB, condition string, args ...any) ([]domain.Proxy, error) {
	var ids []uint64
	if err := db.Model(&domain.Proxy{}).Where(condition, args...).Pluck("id", &ids).Error; err != nil {
		return nil, err
	}

	proxies := make([]domain.Proxy, 0, len(ids))
	for chunk := range slices.Chunk(ids, blacklistQueryBatchSize) {
		var loaded []domain.Proxy
		if err := db.Preload("Workspaces").Where("id IN ?", chunk).Find(&loaded).Error; err != nil {
			return nil, err
		}
		proxies = append(proxies, loaded...)
	}
	return proxies, nil
}

func findProxiesInIPRanges(db *gorm.DB, prefixes []netip.Prefix) ([]domain.Proxy, error) {
	if pg.IsPostgresDialect(db) {
		proxyByID := make(map[uint64]domain.Proxy)
		for start := 0; start < len(prefixes); start += blacklistRangeQueryBatchSize {
			end := start + blacklistRangeQueryBatchSize
			if end > len(prefixes) {
				end = len(prefixes)
			}

			conditions := make([]string, 0, end-start)
			args := make([]any, 0, end-start)
			for _, prefix := range prefixes[start:end] {
				conditions = append(conditions, "ip_address <<= ?::cidr")
				args = append(args, prefix.String())
			}

			batch, err := loadProxiesWithWorkspaces(db, "("+strings.Join(conditions, " OR ")+")", args...)
			if err != nil {
				return nil, err
			}
			for _, proxy := range batch {
				proxyByID[proxy.ID] = proxy
			}
		}

		proxies := make([]domain.Proxy, 0, len(proxyByID))
		for _, proxy := range proxyByID {
			proxies = append(proxies, proxy)
		}
		return proxies, nil
	}

	var candidates []domain.Proxy
	if err := db.Preload("Workspaces").Find(&candidates).Error; err != nil {
		return nil, err
	}

	proxies := make([]domain.Proxy, 0)
	for _, proxy := range candidates {
		address, err := netip.ParseAddr(proxy.GetIp())
		if err != nil {
			continue
		}
		address = address.Unmap()
		for _, prefix := range prefixes {
			if prefix.Contains(address) {
				proxies = append(proxies, proxy)
				break
			}
		}
	}
	return proxies, nil
}

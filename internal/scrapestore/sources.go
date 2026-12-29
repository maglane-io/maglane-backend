package scrapestore

import (
	"context"
	"errors"
	"fmt"
	"github.com/charmbracelet/log"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"strings"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/config"
	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/readmodel"
	"maglane/internal/support"
)

const (
	scrapeSitesPerPage    = 40
	maxScrapeSitesPerPage = 100
)

var ErrNoScrapeSourcesSelected = errors.New("no scraping sources selected for deletion")

// GetScrapingSourcesOfUsers returns all URLs associated with the given user.
func GetScrapingSourcesOfUsers(userID uint) []string {
	var sources []string
	if err := pg.DB.Table("scrape_sites").
		Select("scrape_sites.url").
		Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = scrape_sites.id").
		Where("uss.workspace_id = ?", userID).
		Order("uss.created_at DESC").
		Scan(&sources).Error; err != nil {
		return nil
	}

	return sources
}

// SaveScrapingSourcesOfUsers appends new sources to the user without removing existing ones.
func SaveScrapingSourcesOfUsers(userID uint, sources []string) ([]domain.ScrapeSite, error) {
	return SaveScrapingSourcesWithMode(userID, sources, domain.ScrapeFetchHTTP)
}

func SaveScrapingSourcesWithMode(userID uint, sources []string, mode string) ([]domain.ScrapeSite, error) {
	return SaveScrapingSourcesWithSettings(userID, sources, mode, nil)
}

func SaveScrapingSourcesWithSettings(userID uint, sources []string, mode string, tagIDs []uint64) ([]domain.ScrapeSite, error) {
	return saveScrapingSources(context.Background(), userID, sources, mode, tagIDs, "", nil)
}

// SaveManagedScrapingSources subscribes workspaceID to sources like
// SaveScrapingSourcesWithSettings and marks the new subscriptions with
// managedBy. URLs the workspace already subscribes to keep their existing
// subscription. afterSave runs in the same transaction with the newly
// subscribed sites, so a plugin can commit its own records atomically. The
// transaction holds the workspace row's FOR UPDATE lock by then. A new member
// or invitation takes a foreign-key lock on that row, so afterSave can recheck
// who has access to the workspace. Canceling ctx rolls the transaction back.
func SaveManagedScrapingSources(ctx context.Context, workspaceID uint, sources []string, mode string, tagIDs []uint64, managedBy string, afterSave func(tx *gorm.DB, sites []domain.ScrapeSite) error) ([]domain.ScrapeSite, error) {
	if strings.TrimSpace(managedBy) == "" {
		return nil, fmt.Errorf("managed scrape sources need a manager name")
	}
	return saveScrapingSources(ctx, workspaceID, sources, mode, tagIDs, managedBy, afterSave)
}

func saveScrapingSources(ctx context.Context, userID uint, sources []string, mode string, tagIDs []uint64, managedBy string, afterSave func(tx *gorm.DB, sites []domain.ScrapeSite) error) ([]domain.ScrapeSite, error) {
	if !domain.ValidScrapeFetchMode(mode) {
		return nil, fmt.Errorf("invalid fetch mode")
	}
	var sites []domain.ScrapeSite
	err := pg.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, id := range tagIDs {
			if id == 0 {
				return database.ErrProxyTagNotFound
			}
		}
		tagIDs = database.NormalizeUint64IDs(tagIDs)
		if err := validateScrapeSourceTags(tx, userID, tagIDs); err != nil {
			return err
		}
		sites = make([]domain.ScrapeSite, 0, len(sources))
		siteIDs := make([]uint64, 0, len(sources))

		// Load the user and existing associations
		var user domain.Workspace
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Preload("ScrapeSites").First(&user, userID).Error; err != nil {
			return err
		}

		existing := make(map[string]struct{}, len(user.ScrapeSites))
		for _, s := range user.ScrapeSites {
			existing[s.URL] = struct{}{}
		}

		seen := make(map[string]struct{}, len(sources))

		// Create or find each ScrapeSite that is not already associated
		for _, raw := range sources {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" || !support.IsValidURL(trimmed) {
				continue
			}
			if config.IsWebsiteBlocked(trimmed) {
				log.Info("Skipped blocked scrape source", "url", trimmed)
				continue
			}
			if _, ok := existing[trimmed]; ok {
				continue
			}
			if _, ok := seen[trimmed]; ok {
				continue
			}
			seen[trimmed] = struct{}{}

			var site domain.ScrapeSite
			if err := tx.Where("url = ?", trimmed).
				FirstOrCreate(&site, &domain.ScrapeSite{URL: trimmed}).Error; err != nil {
				return err
			}
			sites = append(sites, site)
			siteIDs = append(siteIDs, site.ID)
		}

		// Append only new associations
		if len(sites) > 0 {
			associations := make([]domain.WorkspaceScrapeSite, 0, len(sites))
			for _, site := range sites {
				associations = append(associations, domain.WorkspaceScrapeSite{WorkspaceID: userID, ScrapeSiteID: site.ID, FetchMode: mode, ManagedBy: managedBy})
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(&associations, 500).Error; err != nil {
				return err
			}
			if err := createScrapeSourceTags(tx, userID, siteIDs, tagIDs); err != nil {
				return err
			}

			// Reload newly touched sites with Users preloaded
			var loaded []domain.ScrapeSite
			if err := tx.
				Preload("Workspaces", database.PreloadWorkspaceIDsOnly).
				Where("id IN ?", siteIDs).
				Find(&loaded).Error; err != nil {
				return err
			}
			sites = loaded

			if err := readmodel.RefreshWorkspaceScrapeSourceStatsForWorkspaceSites(tx, userID, siteIDs); err != nil {
				return err
			}
			if afterSave != nil {
				if err := afterSave(tx, sites); err != nil {
					return err
				}
			}
		}

		return nil
	})

	return sites, err
}

func GetAllScrapeSites() ([]domain.ScrapeSite, error) {
	var allProxies []domain.ScrapeSite
	const batchSize = database.MaxParamsPerBatch

	collectedProxies := make([]domain.ScrapeSite, 0)

	err := pg.DB.
		Model(&domain.ScrapeSite{}).
		Distinct("scrape_sites.*").
		Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = scrape_sites.id").
		Preload("Workspaces", database.PreloadWorkspaceIDsOnly).
		Order("scrape_sites.id").
		FindInBatches(&allProxies, batchSize, func(tx *gorm.DB, batch int) error {
			collectedProxies = append(collectedProxies, allProxies...)
			return nil
		})

	if err.Error != nil {
		return nil, err.Error
	}

	return collectedProxies, nil
}

func GetAllScrapeSiteCountOfUser(userId uint) int64 {
	return GetAllScrapeSiteCountOfUserWithSearch(userId, "")
}

func GetAllScrapeSiteCountOfUserWithSearch(userId uint, search string) int64 {
	return GetAllScrapeSiteCountOfUserWithSearchAndFilters(userId, search, dto.ScrapeSourceListFilters{})
}

func GetAllScrapeSiteCountOfUserWithSearchAndFilters(userId uint, search string, filters dto.ScrapeSourceListFilters) int64 {
	var count int64
	query := buildScrapeSiteInfoQuery(userId)
	query = applyScrapeSiteSearch(query, search)
	query = applyScrapeSiteListFilters(query, filters)
	query.Count(&count)
	return count
}

func GetScrapeSiteInfoPage(userId uint, page int) []dto.ScrapeSiteInfo {
	return GetScrapeSiteInfoPageWithSearch(userId, page, "")
}

func GetScrapeSiteInfoPageWithSearch(userId uint, page int, search string) []dto.ScrapeSiteInfo {
	return GetScrapeSiteInfoPageWithSearchAndFilters(userId, page, search, dto.ScrapeSourceListFilters{})
}

func GetScrapeSiteInfoPageWithSearchAndFilters(userId uint, page int, search string, filters dto.ScrapeSourceListFilters) []dto.ScrapeSiteInfo {
	return GetScrapeSiteInfoPageWithOptions(userId, page, scrapeSitesPerPage, search, filters, ScrapeSourcePageQueryOptions{})
}

type ScrapeSourcePageQueryOptions struct {
	SortField string
	SortOrder string
}

func GetScrapeSiteInfoPageWithOptions(userId uint, page int, pageSize int, search string, filters dto.ScrapeSourceListFilters, options ScrapeSourcePageQueryOptions) []dto.ScrapeSiteInfo {
	page, pageSize = normalizeScrapeSitePage(page, pageSize)
	offset := (page - 1) * pageSize

	var results []dto.ScrapeSiteInfo

	query := buildScrapeSiteInfoQuery(userId).Select(
		"usss.scrape_site_id AS id, " +
			"usss.url AS url, " +
			"usss.proxy_count AS proxy_count, " +
			"CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END AS alive_count, " +
			"CASE WHEN cw.checker_dirty THEN 0 ELSE usss.dead_count END AS dead_count, " +
			"CASE WHEN cw.checker_dirty THEN usss.proxy_count ELSE usss.unknown_count END AS unknown_count, " +
			"usss.added_at AS added_at, uss.fetch_mode, uss.last_scraped_at, uss.last_scrape_status, uss.last_scrape_error, uss.last_scrape_proxy_count",
	)

	query = applyScrapeSiteSearch(query, search)
	query = applyScrapeSiteListFilters(query, filters)

	applyScrapeSourcePageSort(query, options).
		Offset(offset).
		Limit(pageSize).
		Scan(&results)

	return results
}

func applyScrapeSourcePageSort(query *gorm.DB, options ScrapeSourcePageQueryOptions) *gorm.DB {
	expression := ""
	switch options.SortField {
	case "url":
		expression = "LOWER(usss.url)"
	case "proxy_count":
		expression = "usss.proxy_count"
	case "alive_count":
		expression = "CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END"
	case "health":
		// Keep sources without data below zero health, and avoid integer division.
		expression = "CASE WHEN cw.checker_dirty THEN -1 WHEN usss.proxy_count > 0 THEN 1.0 * usss.alive_count / usss.proxy_count ELSE -1 END"
	}
	direction := strings.ToLower(strings.TrimSpace(options.SortOrder))
	if expression == "" || (direction != "asc" && direction != "desc") {
		return query.Order("usss.added_at DESC, usss.scrape_site_id ASC")
	}
	// Only allowlisted expressions and directions enter SQL. A unique tie-breaker
	// keeps equal values in a stable order across pages.
	return query.Order(expression + " " + strings.ToUpper(direction) + ", usss.scrape_site_id ASC")
}

func normalizeScrapeSitePage(page int, pageSize int) (int, int) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 || pageSize > maxScrapeSitesPerPage {
		pageSize = scrapeSitesPerPage
	}
	return page, pageSize
}

func GetScrapeSiteInfoForExport(userId uint, settings dto.ScrapeSourceExportSettings) ([]dto.ScrapeSiteInfo, error) {
	var results []dto.ScrapeSiteInfo

	query := buildScrapeSiteInfoQuery(userId).Select(
		"usss.scrape_site_id AS id, " +
			"usss.url AS url, " +
			"usss.proxy_count AS proxy_count, " +
			"CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END AS alive_count, " +
			"CASE WHEN cw.checker_dirty THEN 0 ELSE usss.dead_count END AS dead_count, " +
			"CASE WHEN cw.checker_dirty THEN usss.proxy_count ELSE usss.unknown_count END AS unknown_count, " +
			"usss.added_at AS added_at, uss.fetch_mode, uss.last_scraped_at, uss.last_scrape_status, uss.last_scrape_error, uss.last_scrape_proxy_count",
	)

	if len(settings.ScrapeSources) > 0 {
		query = query.Where("usss.scrape_site_id IN ?", settings.ScrapeSources)
	}

	if settings.Filter {
		protocols := scrapeSourceProtocolsForExport(settings)
		if len(protocols) > 0 {
			query = query.Where("usss.protocol_key IN ?", protocols)
		}
		proxyCount := settings.ProxyCount
		if proxyCount == 0 {
			proxyCount = settings.MinProxyCount
		}
		if proxyCount > 0 {
			if exportCountOperator(settings.ProxyCountOperator, settings.ProxyCountMode) == "<" {
				query = query.Where("usss.proxy_count < ?", proxyCount)
			} else {
				query = query.Where("usss.proxy_count > ?", proxyCount)
			}
		}
		aliveCount := settings.AliveCount
		if aliveCount == 0 {
			aliveCount = settings.MinAliveCount
		}
		if aliveCount > 0 {
			if exportCountOperator(settings.AliveCountOperator, "") == "<" {
				query = query.Where("CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END < ?", aliveCount)
			} else {
				query = query.Where("CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END > ?", aliveCount)
			}
		}
	}

	err := query.Order("usss.added_at DESC").Scan(&results).Error
	return results, err
}

func scrapeSourceProtocolsForExport(settings dto.ScrapeSourceExportSettings) []string {
	if !settings.Filter {
		return nil
	}

	protocols := make([]string, 0, 2)
	if settings.Http {
		protocols = append(protocols, "http")
	}
	if settings.Https {
		protocols = append(protocols, "https")
	}

	return protocols
}

func applyScrapeSiteSearch(query *gorm.DB, search string) *gorm.DB {
	normalized := strings.TrimSpace(search)
	if normalized == "" {
		return query
	}

	return query.Where("usss.url ILIKE ?", "%"+normalized+"%")
}

func applyScrapeSiteListFilters(query *gorm.DB, filters dto.ScrapeSourceListFilters) *gorm.DB {
	protocols := normalizeScrapeSourceProtocolFilters(filters.Protocols)
	if len(protocols) > 0 {
		query = query.Where("usss.protocol_key IN ?", protocols)
	}

	if filters.ProxyCount > 0 {
		if exportCountOperator(filters.ProxyCountOperator, "") == "<" {
			query = query.Where("usss.proxy_count < ?", filters.ProxyCount)
		} else {
			query = query.Where("usss.proxy_count > ?", filters.ProxyCount)
		}
	}

	if filters.AliveCount > 0 {
		if exportCountOperator(filters.AliveCountOperator, "") == "<" {
			query = query.Where("CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END < ?", filters.AliveCount)
		} else {
			query = query.Where("CASE WHEN cw.checker_dirty THEN 0 ELSE usss.alive_count END > ?", filters.AliveCount)
		}
	}

	return query
}

func normalizeScrapeSourceProtocolFilters(protocols []string) []string {
	if len(protocols) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(protocols))
	out := make([]string, 0, len(protocols))
	for _, protocol := range protocols {
		trimmed := strings.ToLower(strings.TrimSpace(protocol))
		if trimmed != "http" && trimmed != "https" {
			continue
		}
		if _, exists := seen[trimmed]; exists {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func exportCountOperator(operator string, legacyMode string) string {
	trimmed := strings.TrimSpace(operator)
	if trimmed == "<" || trimmed == ">" {
		return trimmed
	}
	if strings.EqualFold(legacyMode, "max") {
		return "<"
	}
	return ">"
}

func buildScrapeSiteInfoQuery(userId uint) *gorm.DB {
	return pg.DB.Table("user_scrape_source_stats usss").
		Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = usss.scrape_site_id AND uss.workspace_id = usss.workspace_id").
		Joins("JOIN workspaces cw ON cw.id = usss.workspace_id").
		Where("usss.workspace_id = ?", userId)
}

func DeleteScrapeSiteRelation(userId uint, scrapeSite []int) (int64, []domain.ScrapeSite, error) {
	if len(scrapeSite) == 0 {
		return 0, nil, nil
	}

	chunkSize := pg.DeleteChunkSize
	if chunkSize > len(scrapeSite) {
		chunkSize = len(scrapeSite)
	}
	if chunkSize <= 0 {
		chunkSize = len(scrapeSite)
	}

	var totalDeleted int64
	orphanSet := make(map[uint64]struct{})

	for start := 0; start < len(scrapeSite); start += chunkSize {
		end := start + chunkSize
		if end > len(scrapeSite) {
			end = len(scrapeSite)
		}

		chunk := scrapeSite[start:end]
		result := pg.DB.
			Where("scrape_site_id IN ?", chunk).
			Where("workspace_id = ?", userId).
			Delete(&domain.WorkspaceScrapeSite{})

		if result.Error != nil {
			return totalDeleted, nil, result.Error
		}

		if pg.DB.Migrator().HasTable(&domain.WorkspaceScrapeSourceStat{}) {
			if err := pg.DB.
				Where("workspace_id = ?", userId).
				Where("scrape_site_id IN ?", chunk).
				Delete(&domain.WorkspaceScrapeSourceStat{}).Error; err != nil {
				return totalDeleted, nil, err
			}
		}

		totalDeleted += result.RowsAffected

		orphanIDs, err := collectOrphanScrapeSiteIDs(chunk)
		if err != nil {
			return totalDeleted, nil, err
		}

		for _, id := range orphanIDs {
			orphanSet[id] = struct{}{}
		}
	}

	if len(orphanSet) == 0 {
		return totalDeleted, nil, nil
	}

	uniqueIDs := make([]uint64, 0, len(orphanSet))
	for id := range orphanSet {
		uniqueIDs = append(uniqueIDs, id)
	}

	var orphans []domain.ScrapeSite
	if err := pg.DB.Where("id IN ?", uniqueIDs).Find(&orphans).Error; err != nil {
		return totalDeleted, nil, err
	}

	return totalDeleted, orphans, nil
}

// DeleteManagedScrapeSiteRelations removes workspaceID's subscriptions to
// siteIDs that managedBy created and leaves subscriptions the workspace added
// itself. afterDelete runs in the same transaction with the site IDs whose
// subscription was removed. It returns the removed sites that no workspace
// subscribes to anymore.
func DeleteManagedScrapeSiteRelations(ctx context.Context, workspaceID uint, siteIDs []uint64, managedBy string, afterDelete func(tx *gorm.DB, deleted []uint64) error) ([]domain.ScrapeSite, error) {
	if len(siteIDs) == 0 {
		return nil, nil
	}
	if strings.TrimSpace(managedBy) == "" {
		return nil, fmt.Errorf("managed scrape sources need a manager name")
	}
	var deleted []uint64
	err := pg.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		deleted = deleted[:0]
		for start := 0; start < len(siteIDs); start += pg.DeleteChunkSize {
			chunk := siteIDs[start:min(start+pg.DeleteChunkSize, len(siteIDs))]
			// RETURNING reports exactly the rows this statement removed, so a
			// manual subscription created concurrently is never treated as one.
			var removed []domain.WorkspaceScrapeSite
			if err := tx.Clauses(clause.Returning{Columns: []clause.Column{{Name: "scrape_site_id"}}}).
				Where("workspace_id = ? AND managed_by = ? AND scrape_site_id IN ?", workspaceID, managedBy, chunk).
				Delete(&removed).Error; err != nil {
				return err
			}
			if len(removed) == 0 {
				continue
			}
			managed := make([]uint64, 0, len(removed))
			for _, row := range removed {
				managed = append(managed, row.ScrapeSiteID)
			}
			if tx.Migrator().HasTable(&domain.WorkspaceScrapeSourceStat{}) {
				if err := tx.Where("workspace_id = ? AND scrape_site_id IN ?", workspaceID, managed).
					Delete(&domain.WorkspaceScrapeSourceStat{}).Error; err != nil {
					return err
				}
			}
			deleted = append(deleted, managed...)
		}
		if afterDelete != nil && len(deleted) > 0 {
			return afterDelete(tx, deleted)
		}
		return nil
	})
	if err != nil || len(deleted) == 0 {
		return nil, err
	}

	candidates := make([]int, 0, len(deleted))
	for _, id := range deleted {
		candidates = append(candidates, int(id))
	}
	orphanIDs, err := collectOrphanScrapeSiteIDs(candidates)
	if err != nil || len(orphanIDs) == 0 {
		return nil, err
	}
	var orphans []domain.ScrapeSite
	if err := pg.DB.WithContext(ctx).Where("id IN ?", orphanIDs).Find(&orphans).Error; err != nil {
		return nil, err
	}
	return orphans, nil
}

func DeleteScrapeSitesWithSettings(userID uint, settings dto.ScrapeSourceDeleteSettings) (int64, []domain.ScrapeSite, error) {
	if settings.Scope == "selected" && len(settings.ScrapeSources) == 0 {
		return 0, nil, ErrNoScrapeSourcesSelected
	}

	exportSettings := dto.ScrapeSourceExportSettings{
		ScrapeSources:      settings.ScrapeSources,
		Filter:             settings.Filter,
		Http:               settings.Http,
		Https:              settings.Https,
		ProxyCountOperator: settings.ProxyCountOperator,
		ProxyCount:         settings.ProxyCount,
		AliveCountOperator: settings.AliveCountOperator,
		AliveCount:         settings.AliveCount,
	}

	sources, err := GetScrapeSiteInfoForExport(userID, exportSettings)
	if err != nil {
		return 0, nil, err
	}

	if len(sources) == 0 {
		return 0, nil, nil
	}

	sourceIDs := make([]int, 0, len(sources))
	for _, source := range sources {
		sourceIDs = append(sourceIDs, int(source.Id))
	}

	return DeleteScrapeSiteRelation(userID, sourceIDs)
}

func collectOrphanScrapeSiteIDs(candidateIDs []int) ([]uint64, error) {
	if len(candidateIDs) == 0 {
		return nil, nil
	}

	var stillInUse []int
	if err := pg.DB.Model(&domain.WorkspaceScrapeSite{}).
		Where("scrape_site_id IN ?", candidateIDs).
		Distinct("scrape_site_id").
		Pluck("scrape_site_id", &stillInUse).Error; err != nil {
		return nil, err
	}

	inUseSet := make(map[int]struct{}, len(stillInUse))
	for _, id := range stillInUse {
		inUseSet[id] = struct{}{}
	}

	seen := make(map[int]struct{}, len(candidateIDs))
	orphanIDs := make([]uint64, 0, len(candidateIDs))
	for _, candidate := range candidateIDs {
		if _, alreadySeen := seen[candidate]; alreadySeen {
			continue
		}
		seen[candidate] = struct{}{}

		if _, ok := inUseSet[candidate]; ok {
			continue
		}

		orphanIDs = append(orphanIDs, uint64(candidate))
	}

	if len(orphanIDs) == 0 {
		return nil, nil
	}

	return orphanIDs, nil
}

func DeleteOrphanScrapeSites(ctx context.Context) (int64, error) {
	if pg.DB == nil {
		return 0, fmt.Errorf("database not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	result := db.
		Where("NOT EXISTS (SELECT 1 FROM user_scrape_site us WHERE us.scrape_site_id = scrape_sites.id)").
		Delete(&domain.ScrapeSite{})
	if result.Error != nil {
		return 0, result.Error
	}

	return result.RowsAffected, nil
}

func ScrapeSiteHasUsers(siteID uint64) (bool, error) {
	var count int64
	if err := pg.DB.Model(&domain.WorkspaceScrapeSite{}).
		Where("scrape_site_id = ?", siteID).
		Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
}

// GetScrapeSiteSubscriptions reads current ownership and mode. Queue payloads
// may predate a settings change or workspace removal.
func GetScrapeSiteSubscriptions(ctx context.Context, siteID uint64) ([]domain.WorkspaceScrapeSite, error) {
	var subscriptions []domain.WorkspaceScrapeSite
	err := pg.DB.WithContext(ctx).Where("scrape_site_id = ?", siteID).Find(&subscriptions).Error
	return subscriptions, err
}

func UpdateScrapeSourceFetchMode(ctx context.Context, workspaceID uint, siteID uint64, mode string) (bool, error) {
	if !domain.ValidScrapeFetchMode(mode) {
		return false, fmt.Errorf("invalid fetch mode")
	}
	result := pg.DB.WithContext(ctx).Model(&domain.WorkspaceScrapeSite{}).
		Where("workspace_id = ? AND scrape_site_id = ?", workspaceID, siteID).
		Updates(map[string]any{"fetch_mode": mode, "last_scraped_at": nil, "last_scrape_status": "", "last_scrape_error": "", "last_scrape_proxy_count": 0})
	return result.RowsAffected > 0, result.Error
}

func RecordScrapeResult(ctx context.Context, siteID uint64, workspaceIDs []uint, mode, status string, count int, scrapeErr error, attemptedAt time.Time) error {
	if len(workspaceIDs) == 0 {
		return nil
	}
	message := ""
	if scrapeErr != nil {
		message = scrapeErr.Error()
		if len(message) > 2000 {
			runes := []rune(message)
			message = string(runes[:min(500, len(runes))])
		}
	}
	return pg.DB.WithContext(ctx).Model(&domain.WorkspaceScrapeSite{}).
		Where("scrape_site_id = ? AND workspace_id IN ? AND fetch_mode = ?", siteID, workspaceIDs, mode).
		Where("last_scraped_at IS NULL OR last_scraped_at <= ?", attemptedAt).
		Updates(map[string]any{"last_scraped_at": attemptedAt, "last_scrape_status": status, "last_scrape_error": message, "last_scrape_proxy_count": count}).Error
}

package database

import (
	"context"
	"errors"
	"slices"
	"time"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

type WorkspaceJudgeAssignment struct {
	JudgeID    uint
	FullString string
	Regex      string
	CreatedAt  time.Time
}

type WebsiteBlacklistCleanupResult struct {
	JudgeRelationsRemoved  int64
	ScrapeRelationsRemoved int64
	BlockedScrapeSites     []domain.ScrapeSite
	// Keep the historical Go field name for compatibility; keys identify workspaces.
	UpdatedUserJudges map[uint][]WorkspaceJudgeAssignment
}

// RemoveBlockedWebsitesFromWorkspaces deletes workspace judge assignments and
// source subscriptions that resolve to blocked hosts. It returns enough detail
// for callers to refresh caches and queues.
func RemoveBlockedWebsitesFromWorkspaces(ctx context.Context, blockedWebsites []string) (*WebsiteBlacklistCleanupResult, error) {
	if pg.DB == nil {
		return nil, errors.New("database not initialised")
	}

	blockedSet := config.NewWebsiteBlocklistSet(blockedWebsites)
	if len(blockedSet) == 0 {
		return &WebsiteBlacklistCleanupResult{}, nil
	}

	result := &WebsiteBlacklistCleanupResult{}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	err := db.Transaction(func(tx *gorm.DB) error {
		blockedJudgeIDs, affectedWorkspaces, err := findBlockedJudgeIDs(tx, blockedSet)
		if err != nil {
			return err
		}
		result.JudgeRelationsRemoved, err = deleteBlockedRelations(tx, &domain.WorkspaceJudge{}, "judge_id IN ?", blockedJudgeIDs)
		if err != nil {
			return err
		}

		blockedSites, err := findBlockedScrapeSites(tx, blockedSet)
		if err != nil {
			return err
		}
		result.BlockedScrapeSites = blockedSites.sites
		result.ScrapeRelationsRemoved, err = deleteBlockedRelations(tx, &domain.WorkspaceScrapeSite{}, "scrape_site_id IN ?", blockedSites.siteIDs)
		if err != nil {
			return err
		}

		if len(affectedWorkspaces) > 0 {
			updates, err := loadRemainingWorkspaceJudges(tx, affectedWorkspaces)
			if err != nil {
				return err
			}
			result.UpdatedUserJudges = updates
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return result, nil
}

func findBlockedJudgeIDs(tx *gorm.DB, blockedSet map[string]struct{}) ([]uint, map[uint]struct{}, error) {
	var rows []struct {
		WorkspaceID uint
		JudgeID     uint
		URL         string
	}

	if err := tx.Table("user_judges").
		Select("user_judges.workspace_id, user_judges.judge_id, judges.full_string AS url").
		Joins("JOIN judges ON judges.id = user_judges.judge_id").
		Find(&rows).Error; err != nil {
		return nil, nil, err
	}

	blocked := make(map[uint]struct{}, len(rows))
	affectedWorkspaces := make(map[uint]struct{})

	for _, row := range rows {
		if !config.IsWebsiteBlockedForSet(row.URL, blockedSet) {
			continue
		}
		blocked[row.JudgeID] = struct{}{}
		affectedWorkspaces[row.WorkspaceID] = struct{}{}
	}

	return setIDs(blocked), affectedWorkspaces, nil
}

type blockedScrapeSites struct {
	siteIDs []uint64
	sites   []domain.ScrapeSite
}

func findBlockedScrapeSites(tx *gorm.DB, blockedSet map[string]struct{}) (blockedScrapeSites, error) {
	var rows []struct {
		SiteID uint64
		URL    string
	}

	if err := tx.Table("user_scrape_site").
		Select("DISTINCT scrape_sites.id AS site_id, scrape_sites.url").
		Joins("JOIN scrape_sites ON scrape_sites.id = user_scrape_site.scrape_site_id").
		Find(&rows).Error; err != nil {
		return blockedScrapeSites{}, err
	}

	blockedSiteIDs := make(map[uint64]struct{}, len(rows))
	for _, row := range rows {
		if config.IsWebsiteBlockedForSet(row.URL, blockedSet) {
			blockedSiteIDs[row.SiteID] = struct{}{}
		}
	}

	if len(blockedSiteIDs) == 0 {
		return blockedScrapeSites{}, nil
	}

	ids := setIDs(blockedSiteIDs)

	var sites []domain.ScrapeSite
	if err := tx.Where("id IN ?", ids).Find(&sites).Error; err != nil {
		return blockedScrapeSites{}, err
	}

	return blockedScrapeSites{
		siteIDs: ids,
		sites:   sites,
	}, nil
}

func deleteBlockedRelations[T uint | uint64](tx *gorm.DB, model any, predicate string, ids []T) (int64, error) {
	var removed int64
	for chunk := range slices.Chunk(ids, pg.DeleteChunkSize) {
		result := tx.Where(predicate, chunk).Delete(model)
		if result.Error != nil {
			return 0, result.Error
		}
		removed += result.RowsAffected
	}
	return removed, nil
}

func loadRemainingWorkspaceJudges(tx *gorm.DB, workspaceSet map[uint]struct{}) (map[uint][]WorkspaceJudgeAssignment, error) {
	workspaceIDs := setIDs(workspaceSet)

	var rows []struct {
		WorkspaceID uint
		JudgeID     uint
		FullString  string
		CreatedAt   time.Time
		Regex       string
	}

	if err := tx.Table("user_judges").
		Select("user_judges.workspace_id, judges.id AS judge_id, judges.full_string, judges.created_at, user_judges.regex").
		Joins("JOIN judges ON judges.id = user_judges.judge_id").
		Where("user_judges.workspace_id IN ?", workspaceIDs).
		Order("user_judges.workspace_id, judges.id").
		Find(&rows).Error; err != nil {
		return nil, err
	}

	result := make(map[uint][]WorkspaceJudgeAssignment, len(workspaceIDs))
	for _, id := range workspaceIDs {
		result[id] = nil
	}
	for _, row := range rows {
		result[row.WorkspaceID] = append(result[row.WorkspaceID], WorkspaceJudgeAssignment{
			JudgeID:    row.JudgeID,
			FullString: row.FullString,
			Regex:      row.Regex,
			CreatedAt:  row.CreatedAt,
		})
	}

	return result, nil
}

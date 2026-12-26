package database

import (
	"context"
	"fmt"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/evidence"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

const (
	defaultProxySnapshotLimit = 96
	maxProxySnapshotLimit     = 720
)

// SaveProxySnapshots stores snapshots for active routes in every workspace. A
// workspace whose checker settings are still being applied gets no alive
// sample: its count is unknown, and a zero would show a drop that never was.
func SaveProxySnapshots(ctx context.Context) error {
	if pg.DB == nil {
		return fmt.Errorf("database: connection was not configured")
	}

	tx := pg.DB
	if ctx != nil {
		tx = tx.WithContext(ctx)
	}

	var workspaceIDs []uint
	if err := tx.Model(&domain.Workspace{}).Pluck("id", &workspaceIDs).Error; err != nil {
		return fmt.Errorf("proxy snapshot: fetch workspace ids: %w", err)
	}

	if len(workspaceIDs) == 0 {
		return nil
	}

	aliveCountByWorkspace, err := evidence.AliveProxyCountByWorkspace(tx, workspaceIDs)
	if err != nil {
		return err
	}

	scrapedCountByWorkspace, err := ScrapedProxyCountByWorkspace(tx, workspaceIDs)
	if err != nil {
		return err
	}

	snapshots := make([]domain.ProxySnapshot, 0, len(workspaceIDs)*2)
	for _, workspaceID := range workspaceIDs {
		if alive, known := aliveCountByWorkspace[workspaceID]; known {
			snapshots = append(snapshots, domain.ProxySnapshot{
				WorkspaceID: workspaceID,
				Metric:      domain.ProxySnapshotMetricAlive,
				Count:       alive,
			})
		}
		snapshots = append(snapshots, domain.ProxySnapshot{
			WorkspaceID: workspaceID,
			Metric:      domain.ProxySnapshotMetricScraped,
			Count:       scrapedCountByWorkspace[workspaceID],
		})
	}

	if len(snapshots) == 0 {
		return nil
	}

	if err := tx.Create(&snapshots).Error; err != nil {
		return fmt.Errorf("proxy snapshot: insert rows: %w", err)
	}

	return nil
}

// GetProxySnapshotEntries returns the most recent snapshots for a workspace and metric.
func GetProxySnapshotEntries(workspaceID uint, metric string, limit int) []dto.ProxySnapshotEntry {
	if pg.DB == nil {
		return nil
	}

	if metric != domain.ProxySnapshotMetricAlive && metric != domain.ProxySnapshotMetricScraped {
		return nil
	}

	limit = normalizeProxySnapshotLimit(limit)

	rows := make([]domain.ProxySnapshot, 0, limit)

	pg.DB.Where("workspace_id = ? AND metric = ?", workspaceID, metric).
		Order("created_at DESC").
		Limit(limit).
		Find(&rows)

	if len(rows) == 0 {
		return nil
	}

	entries := make([]dto.ProxySnapshotEntry, len(rows))
	for index := range rows {
		row := rows[len(rows)-1-index]
		entries[index] = dto.ProxySnapshotEntry{
			Count:      row.Count,
			RecordedAt: row.CreatedAt,
		}
	}

	return entries
}

func normalizeProxySnapshotLimit(limit int) int {
	if limit <= 0 {
		return defaultProxySnapshotLimit
	}
	if limit > maxProxySnapshotLimit {
		return maxProxySnapshotLimit
	}
	return limit
}

func ScrapedProxyCountByWorkspace(tx *gorm.DB, workspaceIDs []uint) (map[uint]int64, error) {
	var rows []struct {
		WorkspaceID  uint
		ScrapedCount int64
	}

	if err := tx.Table("user_proxies AS up").
		Select("up.workspace_id AS workspace_id, COUNT(*) AS scraped_count").
		Where("up.workspace_id IN ? AND up.state = ?", workspaceIDs, domain.ManagedProxyStateActive).
		Where("EXISTS (SELECT 1 FROM proxy_scrape_site ps WHERE ps.proxy_id = up.proxy_id)").
		Group("up.workspace_id").
		Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("proxy snapshot: aggregate scraped counts: %w", err)
	}

	counts := make(map[uint]int64, len(workspaceIDs))
	for _, workspaceID := range workspaceIDs {
		counts[workspaceID] = 0
	}

	for _, row := range rows {
		counts[row.WorkspaceID] = row.ScrapedCount
	}

	return counts, nil
}

func GetCurrentScrapedProxyCount(workspaceID uint) int64 {
	if pg.DB == nil {
		return 0
	}

	counts, err := ScrapedProxyCountByWorkspace(pg.DB, []uint{workspaceID})
	if err != nil {
		return 0
	}

	return counts[workspaceID]
}

type ProxySnapshotCountSummary struct {
	Current  int64
	Increase int64
	Found    bool
}

func getProxySnapshotCountSummary(workspaceID uint, metric string, since time.Time) ProxySnapshotCountSummary {
	summary, _ := GetProxySnapshotCountSummaryWithDB(pg.DB, workspaceID, metric, since)
	return summary
}

func GetProxySnapshotCountSummaryWithDB(db *gorm.DB, workspaceID uint, metric string, since time.Time) (ProxySnapshotCountSummary, error) {
	if db == nil || workspaceID == 0 {
		return ProxySnapshotCountSummary{}, nil
	}

	var latest domain.ProxySnapshot
	latestResult := db.
		Where("workspace_id = ? AND metric = ?", workspaceID, metric).
		Order("created_at DESC, id DESC").
		Limit(1).
		Find(&latest)
	if latestResult.Error != nil || latestResult.RowsAffected == 0 {
		return ProxySnapshotCountSummary{}, latestResult.Error
	}

	var baseline domain.ProxySnapshot
	baselineResult := db.
		Where("workspace_id = ? AND metric = ? AND created_at >= ?", workspaceID, metric, since).
		Order("created_at ASC, id ASC").
		Limit(1).
		Find(&baseline)

	increase := int64(0)
	if baselineResult.Error == nil && baselineResult.RowsAffected > 0 && latest.Count > baseline.Count {
		increase = latest.Count - baseline.Count
	}

	return ProxySnapshotCountSummary{
		Current:  latest.Count,
		Increase: increase,
		Found:    true,
	}, baselineResult.Error
}

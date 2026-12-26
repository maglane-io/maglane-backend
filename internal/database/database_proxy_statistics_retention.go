package database

import (
	"context"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"maglane/internal/platform/pg"
)

func DeleteOldProxyStatistics(ctx context.Context, olderThan time.Time, limit int) (int64, error) {
	if pg.DB == nil {
		return 0, fmt.Errorf("proxy statistics retention: database not initialised")
	}

	if olderThan.IsZero() {
		return 0, nil
	}

	if limit <= 0 {
		limit = pg.DeleteChunkSize
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var query string
	if retentionSupportsSkipLocked(db) {
		query = `
DELETE FROM proxy_statistics
WHERE (created_at, id) IN (
	SELECT created_at, id FROM (
		SELECT ps.created_at, ps.id
		FROM proxy_statistics ps
		WHERE ps.created_at < ?
		  AND NOT EXISTS (
			  SELECT 1
			  FROM proxy_latest_statistics pls
			  WHERE pls.statistic_id = ps.id
		  )
		ORDER BY ps.created_at ASC, ps.id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	) AS deletable
)
`
	} else {
		query = `
DELETE FROM proxy_statistics
WHERE id IN (
	SELECT id FROM (
		SELECT ps.id
		FROM proxy_statistics ps
		WHERE ps.created_at < ?
		  AND NOT EXISTS (
			  SELECT 1
			  FROM proxy_latest_statistics pls
			  WHERE pls.statistic_id = ps.id
		  )
		ORDER BY ps.created_at ASC, ps.id ASC
		LIMIT ?
	) AS deletable
)
`
	}

	result := db.Exec(query, olderThan.UTC(), limit)

	if result.Error != nil {
		return 0, result.Error
	}

	return result.RowsAffected, nil
}

func PruneProxyStatisticResponseBodies(ctx context.Context, olderThan time.Time, limit int) (int64, error) {
	if pg.DB == nil {
		return 0, fmt.Errorf("proxy statistic response retention: database not initialised")
	}

	if olderThan.IsZero() {
		return 0, nil
	}

	if limit <= 0 {
		limit = pg.DeleteChunkSize
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var query string
	if retentionSupportsSkipLocked(db) {
		query = `
UPDATE proxy_statistics
SET response_body_id = NULL
WHERE (created_at, id) IN (
	SELECT created_at, id FROM (
		SELECT ps.created_at, ps.id
		FROM proxy_statistics ps
		WHERE ps.created_at < ?
		  AND ps.response_body_id IS NOT NULL
		ORDER BY ps.created_at ASC, ps.id ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED
	) AS prunable
)
`
	} else {
		query = `
UPDATE proxy_statistics
SET response_body_id = NULL
WHERE id IN (
	SELECT id FROM (
		SELECT ps.id
		FROM proxy_statistics ps
		WHERE ps.created_at < ?
		  AND ps.response_body_id IS NOT NULL
		ORDER BY ps.created_at ASC, ps.id ASC
		LIMIT ?
	) AS prunable
)
`
	}

	result := db.Exec(query, olderThan.UTC(), limit)

	if result.Error != nil {
		return 0, result.Error
	}

	return result.RowsAffected, nil
}

// DeleteExpiredProxyResponseBodies removes deduplicated response bodies whose
// last_seen_at predates olderThan. Callers must only invoke this once no
// proxy_statistics row older than olderThan still references a response body.
func DeleteExpiredProxyResponseBodies(ctx context.Context, olderThan time.Time, limit int) (int64, error) {
	if pg.DB == nil {
		return 0, fmt.Errorf("proxy response body retention: database not initialised")
	}
	if olderThan.IsZero() {
		return 0, nil
	}
	if limit <= 0 {
		limit = pg.DeleteChunkSize
	}
	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}
	skipLocked := ""
	if retentionSupportsSkipLocked(db) {
		skipLocked = "FOR UPDATE SKIP LOCKED"
	}
	query := fmt.Sprintf(`
DELETE FROM proxy_response_bodies
WHERE id IN (
	SELECT id FROM (
		SELECT id
		FROM proxy_response_bodies
		WHERE last_seen_at < ?
		ORDER BY last_seen_at ASC, id ASC
		LIMIT ?
		%s
	) AS expired
)
`, skipLocked)
	result := db.Exec(query, olderThan.UTC(), limit)
	if result.Error != nil {
		return 0, result.Error
	}
	return result.RowsAffected, nil
}

func retentionSupportsSkipLocked(db *gorm.DB) bool {
	if db == nil || db.Dialector == nil {
		return false
	}

	name := strings.ToLower(strings.TrimSpace(db.Dialector.Name()))
	return strings.Contains(name, "postgres")
}

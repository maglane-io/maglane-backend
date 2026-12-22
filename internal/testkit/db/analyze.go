package testdb

import (
	"errors"

	"gorm.io/gorm"
)

// AnalyzeSchema refreshes planner statistics for the tables in the handle's
// current schema. Tests must use it instead of a bare ANALYZE, which covers the
// whole database: packages share one PostgreSQL database, and a bare ANALYZE
// deadlocks with another package's CREATE INDEX CONCURRENTLY.
func AnalyzeSchema(db *gorm.DB) error {
	var tables string
	// Analyzing a partitioned table also analyzes its partitions.
	if err := db.Raw(`SELECT COALESCE(string_agg(format('%I.%I', n.nspname, c.relname), ', ' ORDER BY c.relname), '')
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p') AND NOT c.relispartition`).Scan(&tables).Error; err != nil {
		return err
	}
	if tables == "" {
		return errors.New("testdb: the current schema has no tables to analyze")
	}
	return db.Exec("ANALYZE " + tables).Error
}

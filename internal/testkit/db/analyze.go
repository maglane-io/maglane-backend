package testdb

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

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

// ExplainProxyRead runs the production read with EXPLAIN ANALYZE and returns its root plan.
func ExplainProxyRead(t *testing.T, db *gorm.DB, name, query string) map[string]any {
	t.Helper()
	var encoded string
	if err := db.Raw("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query).Row().Scan(&encoded); err != nil {
		t.Fatal(err)
	}
	WriteProxyReadEvidence(t, name, []byte(encoded))
	var documents []map[string]any
	if err := json.Unmarshal([]byte(encoded), &documents); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s execution_ms=%v", name, documents[0]["Execution Time"])
	return documents[0]["Plan"].(map[string]any)
}

// VisitPlan visits each PostgreSQL plan node in depth-first order.
func VisitPlan(node map[string]any, visit func(map[string]any)) {
	visit(node)
	if children, ok := node["Plans"].([]any); ok {
		for _, child := range children {
			VisitPlan(child.(map[string]any), visit)
		}
	}
}

// WriteProxyReadEvidence saves query evidence when an output directory is configured.
func WriteProxyReadEvidence(t testing.TB, name string, data []byte) {
	t.Helper()
	dir := os.Getenv("MAGLANE_TEST_PROXY_READ_EVIDENCE_DIR")
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), append(data, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
}

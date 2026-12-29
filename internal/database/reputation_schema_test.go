package database

import (
	"slices"
	"testing"

	"maglane/internal/platform/schema"
)

func TestEnsureProxyReputationSchema_SQLite(t *testing.T) {
	db := setupProxyAccessStorage(t)
	// Legacy rows predate the composite primary key. Insert the newest row first.
	if err := db.Exec(`CREATE TABLE proxy_reputations (
  id INTEGER PRIMARY KEY, proxy_id INTEGER, kind TEXT, calculated_at DATETIME
 )`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_reputations VALUES
 (1, 7, 'overall', '2026-03-02'), (2, 7, 'overall', '2026-03-01'), (3, 7, 'http', '2026-03-01')`).Error; err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureProxyReputationSchema(db); err != nil {
		t.Fatal(err)
	}
	var ids []int
	if err := db.Table("proxy_reputations").Order("id").Pluck("id", &ids).Error; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ids, []int{1, 3}) {
		t.Fatalf("retained reputation IDs = %v, want [1 3]", ids)
	}
	if err := db.Exec(`INSERT INTO proxy_reputations VALUES (4, 7, 'overall', '2026-03-03')`).Error; err == nil {
		t.Fatal("duplicate proxy reputation accepted after migration")
	}

}

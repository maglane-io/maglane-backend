package readmodel

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"maglane/internal/domain"

	"gorm.io/gorm"
)

var errSchemaProbe = errors.New("injected catalog failure")

// failSchemaProbes makes the catalog lookup of one table fail, as a dropped
// connection or an overloaded server would, until the returned function runs.
func failSchemaProbes(t *testing.T, db *gorm.DB, table string) func() {
	t.Helper()
	const callback = "test:fail_schema_probe"
	fail := func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "information_schema.tables") && slices.Contains(tx.Statement.Vars, any(table)) {
			tx.AddError(errSchemaProbe)
		}
	}
	if err := db.Callback().Row().Before("gorm:row").Register(callback, fail); err != nil {
		t.Fatal(err)
	}
	if err := db.Callback().Query().Before("gorm:query").Register(callback, fail); err != nil {
		t.Fatal(err)
	}
	removed := false
	remove := func() {
		if !removed {
			removed = true
			_ = db.Callback().Row().Remove(callback)
			_ = db.Callback().Query().Remove(callback)
		}
	}
	t.Cleanup(remove)
	return remove
}

// The worker drops a pair prefix once its refresh returns nil, so a catalog
// failure must keep the pairs instead of passing for a missing table.
func TestReadModelProbeFailureKeepsProjectionBatchPostgres(t *testing.T) {
	db, proxyID, _ := seedReadModelFanoutTest(t)
	t.Setenv("READ_MODEL_REFRESH_BATCH_SIZE", "8")
	restore := failSchemaProbes(t, db, "user_proxy_filter_indexes")
	flushReadModelDirtyProxyIDs(context.Background(), false)
	requireReadModelSubprefixState(t, 0, 8, 0, 0)
	restore()
	finishReadModelSubprefixDrain(t)
	var alive int64
	if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Where("proxy_id = ? AND alive", proxyID).Count(&alive).Error; err != nil || alive != 8 {
		t.Fatalf("projected owners after recovery = %d, want 8 (%v)", alive, err)
	}
}

func TestReadModelProbeFailureKeepsSourceStatsPostgres(t *testing.T) {
	db, keys := setupSourceStatsShutdownTest(t)
	restore := failSchemaProbes(t, db, "user_scrape_source_stats")
	flushReadModelDirtyProxyIDs(context.Background(), false)
	if !readModelProxyWorkPending() {
		t.Fatal("source discovery was acknowledged although its table lookup failed")
	}
	sourceStatsDirtyMu.Lock()
	for _, key := range keys {
		sourceStatsDirty[key] = struct{}{}
	}
	sourceStatsDirtyMu.Unlock()
	if flushDirtySourceStats(context.Background()) {
		t.Fatal("a source stats batch was reported stored although its table lookup failed")
	}
	sourceStatsDirtyMu.Lock()
	pending := len(sourceStatsDirty)
	sourceStatsDirtyMu.Unlock()
	if pending != len(keys) {
		t.Fatalf("source pairs left for retry = %d, want %d", pending, len(keys))
	}
	restore()
	finishReadModelSubprefixDrain(t)
	assertSourceStatsCounts(t, db, keys, 1, 0)
}

func TestReadModelRequiredRefreshesReportProbeFailurePostgres(t *testing.T) {
	db, proxyID, owners := seedReadModelFanoutTest(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name, table string
		run         func() error
	}{
		{"workspace routes", "user_proxy_filter_indexes", func() error {
			return RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(db, owners[0], []uint64{proxyID})
		}},
		{"workspace routes' sources", "user_scrape_source_stats", func() error {
			return RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(db, owners[0], []uint64{proxyID})
		}},
		{"index backfill", "user_proxy_filter_indexes", func() error { return EnsureReadModelBackfill(db) }},
		{"source backfill", "user_scrape_source_stats", func() error { return EnsureReadModelBackfill(db) }},
		{"index rebuild", "user_proxy_filter_indexes", func() error { return refreshAllWorkspaceProxyFilterIndexesBounded(db) }},
		{"index repair", "user_proxy_filter_indexes", func() error { return RefreshReadModelIndexes(ctx) }},
		{"source repair", "user_scrape_source_stats", func() error { return RefreshReadModelIndexes(ctx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := failSchemaProbes(t, db, tc.table)
			err := tc.run()
			restore()
			if !errors.Is(err, errSchemaProbe) {
				t.Fatalf("error = %v, want the catalog failure", err)
			}
			if err := tc.run(); err != nil {
				t.Fatalf("retry after recovery: %v", err)
			}
		})
	}
}

// A canceled lookup reports the cancellation itself, which the retry window
// tells apart from other failures.
func TestReadModelProbeReportsCancellationPostgres(t *testing.T) {
	db, proxyID, owners := seedReadModelFanoutTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pairs := []readModelProjectionPair{{WorkspaceID: owners[0], ProxyID: proxyID}}
	if err := refreshWorkspaceProxyFilterPairs(db.WithContext(ctx), pairs); err != context.Canceled {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

// Installations and tests without the derived tables keep working: a table that
// is known to be absent leaves nothing to refresh.
func TestReadModelSkipsAbsentTablesPostgres(t *testing.T) {
	db, proxyID, owners := seedReadModelFanoutTest(t)
	if err := db.Exec("DROP TABLE user_proxy_filter_indexes, user_scrape_source_stats").Error; err != nil {
		t.Fatal(err)
	}
	flushReadModelDirtyProxyIDs(context.Background(), true)
	if readModelProxyWorkPending() {
		t.Fatal("absent tables left projection work pending")
	}
	if err := errors.Join(
		RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(db, owners[0], []uint64{proxyID}),
		RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(db, owners[0], []uint64{proxyID}),
		RefreshWorkspaceScrapeSourceStatsForSites(db, []uint64{1}),
	); err != nil {
		t.Fatal(err)
	}
}

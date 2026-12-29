package database

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type bulkDeleteQueryLog struct {
	logger.Interface
	mu       sync.Mutex
	counts   map[string]int
	duration map[string]time.Duration
}

func (l *bulkDeleteQueryLog) Trace(_ context.Context, begin time.Time, fc func() (string, int64), _ error) {
	sql, _ := fc()
	category := "other"
	switch {
	case strings.Contains(sql, "INSERT INTO user_scrape_source_stats"):
		category = "source health"
	case strings.Contains(sql, "WITH target AS MATERIALIZED") || strings.Contains(sql, "WITH affected AS MATERIALIZED"):
		category = "ownership delete"
	case strings.Contains(sql, `DELETE FROM "user_proxy_filter_indexes"`) || strings.Contains(sql, `DELETE FROM user_proxy_filter_indexes`):
		category = "filter delete"
	case strings.HasPrefix(sql, "SELECT DISTINCT proxy_id"):
		category = "orphan IDs"
	case strings.HasPrefix(sql, `SELECT * FROM "proxies"`) || strings.HasPrefix(sql, "SELECT p.id, p.hash FROM proxies"):
		category = "orphan routes"
	}
	l.mu.Lock()
	l.counts[category]++
	l.duration[category] += time.Since(begin)
	l.mu.Unlock()
}

func seedBulkDeletePostgres(t *testing.T, routes int) (*gorm.DB, domain.Workspace, domain.Workspace) {
	t.Helper()
	db := setupProxyIngestionPostgresTest(t)
	a, b, _, _ := seedCheckerEvidenceTest(t, db)
	a.CheckerConfig.Rules = make([]dto.TagCheckerRule, 4)
	for i := range a.CheckerConfig.Rules {
		tag := seedCheckerTag(t, db, a.ID, fmt.Sprintf("Checker %d", i))
		timeout := uint16(2000)
		a.CheckerConfig.Rules[i] = dto.TagCheckerRule{TagID: tag.ID, Mode: "replace", Protocols: []string{"http"}, Timeout: &timeout}
	}
	bulkDefaultID := testdb.EnsureConfigID(t, db, a.ID, "bulk-default")
	bulkOverrideID := testdb.EnsureConfigID(t, db, a.ID, "bulk-override")
	otherDefaultID := testdb.EnsureConfigID(t, db, b.ID, "other-default")
	if err := db.Model(&a).Updates(map[string]any{"checker_config": a.CheckerConfig, "checker_generation": 1, "checker_http_key": "bulk-default", "checker_http_config_id": bulkDefaultID}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&b).Updates(map[string]any{"checker_generation": 1, "checker_http_key": "other-default", "checker_http_config_id": otherDefaultID}).Error; err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureReadModelSchema(db); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO proxies (id,host,port,country,estimated_type,hash)
SELECT n,'192.0.2.2',8080,'','',decode(md5(n::text),'hex') FROM generate_series(2,?) n`, []any{routes}},
		{`INSERT INTO user_proxies (workspace_id,proxy_id,state)
SELECT ?,n,'active' FROM generate_series(2,?) n`, []any{a.ID, routes}},
		// Foreign-key plans must see the populated ownership table.
		{`ANALYZE user_proxies`, nil},
		{`INSERT INTO proxy_checker_plans (workspace_id,proxy_id,protocol_id,config_id,transport)
SELECT workspace_id,proxy_id,1,?,'tcp' FROM user_proxies WHERE workspace_id=? AND proxy_id%4<>0`, []any{bulkOverrideID, a.ID}},
		{`INSERT INTO scrape_sites (id,url)
SELECT n,'https://source-'||n||'.example.test/proxies' FROM generate_series(1,41) n`, nil},
		{`INSERT INTO user_scrape_site (workspace_id,scrape_site_id,fetch_mode)
SELECT ?,n,'http' FROM generate_series(1,41) n`, []any{a.ID}},
		{`INSERT INTO user_scrape_site (workspace_id,scrape_site_id,fetch_mode) VALUES (?,1,'http')`, []any{b.ID}},
		{`INSERT INTO proxy_scrape_site (proxy_id,scrape_site_id)
SELECT n,1 FROM generate_series(1,?) n UNION ALL
SELECT n,2+((n/2)%40) FROM generate_series(1,?) n WHERE n%2=0`, []any{routes, routes}},
		{`INSERT INTO proxy_latest_statistics (workspace_id,config_id,proxy_id,protocol_id,alive,statistic_id,checked_at)
SELECT workspace_id,CASE WHEN workspace_id=? THEN CASE WHEN proxy_id%4<>0 THEN CAST(? AS integer) ELSE CAST(? AS integer) END ELSE CAST(? AS integer) END,
proxy_id,1,proxy_id%2=0,proxy_id,CURRENT_TIMESTAMP FROM user_proxies`, []any{a.ID, bulkOverrideID, bulkDefaultID, otherDefaultID}},
		{`INSERT INTO user_proxy_filter_indexes (workspace_id,proxy_id,host,port,state,alive)
SELECT workspace_id,proxy_id,'192.0.2.2',8080,'active',proxy_id%2=0 FROM user_proxies`, nil},
	} {
		if err := db.Exec(statement.sql, statement.args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, rule := range a.CheckerConfig.Rules {
		if err := db.Exec(`INSERT INTO proxy_tag_assignments (workspace_id,proxy_id,proxy_tag_id)
SELECT workspace_id,proxy_id,? FROM user_proxies WHERE workspace_id=? AND proxy_id%4<>0 AND (proxy_id/4)%4=?`, rule.TagID, a.ID, (rule.TagID-1)%4).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := testdb.AnalyzeSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := readmodel.RefreshWorkspaceScrapeSourceStats(db, ""); err != nil {
		t.Fatal(err)
	}
	if err := refreshWorkspaceUsageActiveRoutes(db, a.ID); err != nil {
		t.Fatal(err)
	}
	return db, a, b
}

// Increase MAGLANE_TEST_BULK_DELETE_ROUTES to 70000 to cover the reported scale
// and the extended-protocol limit, using an isolated schema and real cascades.
func TestBulkProxyDeletionPostgres(t *testing.T) {
	routes := 2*pg.DeleteChunkSize + 1
	if value := os.Getenv("MAGLANE_TEST_BULK_DELETE_ROUTES"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < routes {
			t.Fatalf("invalid bulk deletion size %q", value)
		}
		routes = parsed
	}
	db, a, b := seedBulkDeletePostgres(t, routes)
	queries := &bulkDeleteQueryLog{Interface: db.Logger, counts: make(map[string]int), duration: make(map[string]time.Duration)}
	pg.DB = db.Session(&gorm.Session{Logger: queries})
	started := time.Now()
	deleted, orphans, err := DeleteProxiesWithSettings(a.ID, dto.DeleteSettings{Scope: "all"})
	t.Logf("routes=%d sources=41 elapsed=%s statements=%v SQL_time=%v", routes, time.Since(started), queries.counts, queries.duration)
	if err != nil || deleted != int64(routes) || len(orphans) != routes-1 {
		t.Fatalf("deleted=%d orphans=%d want=%d error=%v", deleted, len(orphans), routes, err)
	}
	if queries.counts["source health"] != 1 {
		t.Fatalf("recalculated the same sources %d times", queries.counts["source health"])
	}
	seen := make(map[uint64]bool, len(orphans))
	for _, orphan := range orphans {
		if orphan.ID == 1 || seen[orphan.ID] || len(orphan.Hash) == 0 {
			t.Fatalf("invalid orphan ID=%d", orphan.ID)
		}
		seen[orphan.ID] = true
	}
	assertBulkDeleteState(t, db, a.ID, b.ID, 0, int64(routes-routes/4))
}

func TestBulkProxyDeletionRefreshesCommittedBatchesOnErrorPostgres(t *testing.T) {
	db, a, b := seedBulkDeletePostgres(t, pg.DeleteChunkSize+1)
	if err := db.Exec(fmt.Sprintf(`CREATE FUNCTION reject_delete_batch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF OLD.workspace_id=%d AND OLD.proxy_id>%d THEN RAISE EXCEPTION 'rejected test batch'; END IF; RETURN OLD; END $$;
CREATE TRIGGER reject_delete_batch BEFORE DELETE ON user_proxies FOR EACH ROW EXECUTE FUNCTION reject_delete_batch()`, a.ID, pg.DeleteChunkSize)).Error; err != nil {
		t.Fatal(err)
	}
	ids := make([]int, pg.DeleteChunkSize+1)
	for i := range ids {
		ids[i] = i + 1
	}
	deleted, _, err := DeleteProxyRelation(a.ID, ids)
	if err == nil || !strings.Contains(err.Error(), "rejected test batch") || deleted != pg.DeleteChunkSize {
		t.Fatalf("deleted=%d error=%v", deleted, err)
	}
	assertBulkDeleteState(t, db, a.ID, b.ID, 1, int64(pg.DeleteChunkSize-pg.DeleteChunkSize/4))
}

func TestBulkProxyDeletionPartialByStatusAndReputationPostgres(t *testing.T) {
	t.Run("filter_false_status_dead_and_reputation", func(t *testing.T) {
		const routes = 2000
		db, a, b := seedBulkDeletePostgres(t, routes)
		if err := db.Exec(`INSERT INTO proxy_reputations (proxy_id, kind, score, label)
SELECT n, 'overall', CASE WHEN n%4=1 THEN 10.0 ELSE 90.0 END, CASE WHEN n%4=1 THEN 'poor' ELSE 'good' END
FROM generate_series(1, ?) n`, routes).Error; err != nil {
			t.Fatal(err)
		}
		if err := testdb.AnalyzeSchema(db); err != nil {
			t.Fatal(err)
		}

		// Dead proxies are odd IDs (proxy_id % 2 = 1); poor reputation is proxy_id % 4 = 1.
		wantDeleted := int64(routes / 4)
		deleted, orphans, err := DeleteProxiesWithSettings(a.ID, dto.DeleteSettings{
			Scope: "all",
			ProxySelection: dto.ProxySelection{
				Filter:           false,
				ProxyStatus:      "dead",
				ReputationLabels: []string{"poor"},
			},
		})
		if err != nil || deleted != wantDeleted {
			t.Fatalf("deleted=%d want=%d error=%v", deleted, wantDeleted, err)
		}
		// Route 1 is also owned by workspace b, so orphans = wantDeleted - 1.
		if int64(len(orphans)) != wantDeleted-1 {
			t.Fatalf("orphans=%d want=%d", len(orphans), wantDeleted-1)
		}
		var stat domain.WorkspaceScrapeSourceStat
		if err := db.First(&stat, "workspace_id=? AND scrape_site_id=1", a.ID).Error; err != nil {
			t.Fatal(err)
		}
		wantRemaining := int64(routes) - wantDeleted
		if int64(stat.ProxyCount) != wantRemaining || int64(stat.AliveCount) != int64(routes/2) || int64(stat.DeadCount) != wantRemaining-int64(routes/2) || stat.UnknownCount != 0 {
			t.Fatalf("source 1 stats=%+v want total=%d alive=%d dead=%d", stat, wantRemaining, routes/2, wantRemaining-int64(routes/2))
		}
		var otherCount int64
		if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id=?", b.ID).Count(&otherCount).Error; err != nil || otherCount != 1 {
			t.Fatalf("other workspace managed=%d err=%v", otherCount, err)
		}
	})

	for _, filterMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_dead_parallel_filter_%t", filterMode), func(t *testing.T) {
			// 6 * DeleteChunkSize routes => 3 * DeleteChunkSize dead (triggers parallel
			// workers) and 3 * DeleteChunkSize alive remaining across all 41 sources.
			routes := 6 * pg.DeleteChunkSize
			if value := os.Getenv("MAGLANE_TEST_PARTIAL_DELETE_ROUTES"); value != "" {
				parsed, err := strconv.Atoi(value)
				if err != nil || parsed < routes || parsed%2 != 0 {
					t.Fatalf("invalid partial deletion size %q", value)
				}
				routes = parsed
			}
			db, a, b := seedBulkDeletePostgres(t, routes)
			if err := db.Exec(`UPDATE user_proxy_filter_indexes SET health_overall = CASE WHEN alive THEN 100.0 ELSE 0.0 END`).Error; err != nil {
				t.Fatal(err)
			}
			if err := testdb.AnalyzeSchema(db); err != nil {
				t.Fatal(err)
			}

			wantDeleted := int64(routes / 2)
			started := time.Now()
			deleted, orphans, err := DeleteProxiesWithSettings(a.ID, dto.DeleteSettings{
				Scope: "all",
				ProxySelection: dto.ProxySelection{
					Filter:      filterMode,
					ProxyStatus: "dead",
				},
			})
			t.Logf("partial filter=%t total=%d deleted=%d remaining=%d elapsed=%s", filterMode, routes, deleted, int64(routes)-deleted, time.Since(started))
			if err != nil || deleted != wantDeleted || int64(len(orphans)) != wantDeleted-1 {
				t.Fatalf("filter=%t deleted=%d orphans=%d want=%d error=%v", filterMode, deleted, len(orphans), wantDeleted, err)
			}

			wantRemaining := int64(routes) - wantDeleted
			var stat domain.WorkspaceScrapeSourceStat
			if err := db.First(&stat, "workspace_id=? AND scrape_site_id=1", a.ID).Error; err != nil {
				t.Fatal(err)
			}
			if int64(stat.ProxyCount) != wantRemaining || int64(stat.AliveCount) != wantRemaining || stat.DeadCount != 0 || stat.UnknownCount != 0 {
				t.Fatalf("source 1 stats=%+v want total=%d alive=%d", stat, wantRemaining, wantRemaining)
			}
			var usage domain.WorkspaceUsagePeriod
			if err := db.First(&usage, "workspace_id=?", a.ID).Error; err != nil || int64(usage.ActiveRoutes) != wantRemaining {
				t.Fatalf("usage active=%d want=%d err=%v", usage.ActiveRoutes, wantRemaining, err)
			}
			var otherCount int64
			if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id=?", b.ID).Count(&otherCount).Error; err != nil || otherCount != 1 {
				t.Fatalf("other workspace managed=%d err=%v", otherCount, err)
			}
		})
	}
}

func TestBulkProxyDeletionParallelPartialErrorPostgres(t *testing.T) {
	routes := 3*pg.DeleteChunkSize + 1
	db, a, b := seedBulkDeletePostgres(t, routes)
	// Reject chunks above the first two chunks so parallel workers encounter a
	// mid-wave error while earlier chunks commit.
	rejectAbove := 2 * pg.DeleteChunkSize
	if err := db.Exec(fmt.Sprintf(`CREATE FUNCTION reject_parallel_batch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF OLD.workspace_id=%d AND OLD.proxy_id>%d THEN RAISE EXCEPTION 'rejected parallel batch'; END IF; RETURN OLD; END $$;
CREATE TRIGGER reject_parallel_batch BEFORE DELETE ON user_proxies FOR EACH ROW EXECUTE FUNCTION reject_parallel_batch()`, a.ID, rejectAbove)).Error; err != nil {
		t.Fatal(err)
	}
	ids := make([]int, routes)
	for i := range ids {
		ids[i] = i + 1
	}
	deleted, orphans, err := DeleteProxyRelation(a.ID, ids)
	if err == nil || !strings.Contains(err.Error(), "rejected parallel batch") {
		t.Fatalf("expected trigger error, got deleted=%d err=%v", deleted, err)
	}
	if len(orphans) != 0 {
		t.Fatalf("expected nil orphans on error, got %d", len(orphans))
	}
	remaining := int64(routes) - deleted
	for _, model := range []any{&domain.ManagedProxy{}, &domain.WorkspaceProxyFilterIndex{}} {
		var count int64
		if err := db.Model(model).Where("workspace_id=?", a.ID).Count(&count).Error; err != nil || count != remaining {
			t.Fatalf("%T remaining=%d want=%d err=%v", model, count, remaining, err)
		}
		if err := db.Model(model).Where("workspace_id=?", b.ID).Count(&count).Error; err != nil || count != 1 {
			t.Fatalf("other workspace %T count=%d err=%v", model, count, err)
		}
	}
	var stat domain.WorkspaceScrapeSourceStat
	if err := db.First(&stat, "workspace_id=? AND scrape_site_id=1", a.ID).Error; err != nil || int64(stat.ProxyCount) != remaining {
		t.Fatalf("source 1 proxy_count=%d want=%d err=%v", stat.ProxyCount, remaining, err)
	}
	var usage domain.WorkspaceUsagePeriod
	if err := db.First(&usage, "workspace_id=?", a.ID).Error; err != nil || int64(usage.ActiveRoutes) != remaining {
		t.Fatalf("usage active=%d want=%d err=%v", usage.ActiveRoutes, remaining, err)
	}
}

func TestBulkProxyDeletionParallelConcurrentRevisionReconcilePostgres(t *testing.T) {
	db, a, _ := seedBulkDeletePostgres(t, 100)
	sharedRev, wasDirty, err := reserveBulkDeleteCheckerRevision(db, a.ID, 1, 100)
	if err != nil || sharedRev == 0 || wasDirty {
		t.Fatalf("reserve: rev=%d wasDirty=%v err=%v", sharedRev, wasDirty, err)
	}
	// Simulate a chunk committing tombstones at sharedRev while a concurrent
	// LoadCheckerWorkspace projects sharedRev and clears checker_dirty.
	committed := []uint64{1, 2, 3, 5}
	if err := db.Exec(`INSERT INTO checker_proxy_changes (workspace_id, proxy_id, revision, deleted)
SELECT ?, id, ?, TRUE FROM unnest(CAST(? AS bigint[])) id`, a.ID, sharedRev, pg.UintArrayLiteral(committed)).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.Workspace{}).Where("id=?", a.ID).UpdateColumns(map[string]any{
		"checker_dirty":              false,
		"checker_projected_revision": sharedRev,
	}).Error; err != nil {
		t.Fatal(err)
	}

	if err := reconcileBulkDeleteCheckerRevision(db, a.ID, sharedRev, wasDirty, true, committed); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var ws domain.Workspace
	if err := db.First(&ws, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	if !ws.CheckerDirty || ws.CheckerRevision <= sharedRev {
		t.Fatalf("workspace not bumped after concurrent projection: dirty=%v rev=%d shared=%d", ws.CheckerDirty, ws.CheckerRevision, sharedRev)
	}
	var updated int64
	if err := db.Model(&domain.CheckerProxyChange{}).
		Where("workspace_id=? AND revision=? AND deleted", a.ID, ws.CheckerRevision).
		Count(&updated).Error; err != nil || updated != int64(len(committed)) {
		t.Fatalf("advanced tombstones=%d want=%d err=%v", updated, len(committed), err)
	}
}

func TestBulkProxyDeletionParallelUntaggedRestoresDirtyFlagPostgres(t *testing.T) {
	routes := 3*pg.DeleteChunkSize + 4
	db, a, _ := seedBulkDeletePostgres(t, routes)
	// Remove checker plans/tags for all routes except proxy_id=1 so deleting
	// the remaining untagged routes takes the parallel path with zero affected
	// checker overrides.
	if err := db.Where("workspace_id=? AND proxy_id>1", a.ID).Delete(&domain.ProxyCheckerPlan{}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Where("workspace_id=? AND proxy_id>1", a.ID).Delete(&domain.ProxyTagAssignment{}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.Workspace{}).Where("id=?", a.ID).UpdateColumn("checker_dirty", false).Error; err != nil {
		t.Fatal(err)
	}

	// Place one checker plan inside the [minID, maxID] range (proxy_id=4) while
	// excluding proxy_id=4 from the deleted slice so reserveBulkDeleteCheckerRevision
	// reserves a revision, parallel chunks find zero affected routes, and
	// reconcileBulkDeleteCheckerRevision cleanly restores checker_dirty=false.
	bulkOverrideID := testdb.EnsureConfigID(t, db, a.ID, "bulk-override")
	if err := db.Exec(`INSERT INTO proxy_checker_plans (workspace_id,proxy_id,protocol_id,config_id,transport) VALUES (?,4,1,?,'tcp')`, a.ID, bulkOverrideID).Error; err != nil {
		t.Fatal(err)
	}
	deleteIDs := make([]int, 0, routes-2)
	for id := 2; id <= routes; id++ {
		if id != 4 {
			deleteIDs = append(deleteIDs, id)
		}
	}
	deleted, _, err := DeleteProxyRelation(a.ID, deleteIDs)
	if err != nil || deleted != int64(len(deleteIDs)) {
		t.Fatalf("deleted=%d want=%d err=%v", deleted, len(deleteIDs), err)
	}
	var ws domain.Workspace
	if err := db.First(&ws, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	if ws.CheckerDirty {
		t.Fatalf("expected checker_dirty=false when no affected routes were deleted")
	}
}

func TestBulkProxyDeletionSelectedUnsortedDuplicatesPostgres(t *testing.T) {
	routes := pg.DeleteChunkSize + 50
	db, a, _ := seedBulkDeletePostgres(t, routes)
	selected := make([]uint, 0, routes*2)
	for id := routes; id >= 2; id-- {
		selected = append(selected, uint(id), uint(id))
	}
	deleted, orphans, err := DeleteProxiesWithSettings(a.ID, dto.DeleteSettings{
		Scope: "selected",
		ProxySelection: dto.ProxySelection{
			Proxies: selected,
		},
	})
	want := int64(routes - 1)
	if err != nil || deleted != want || int64(len(orphans)) != want {
		t.Fatalf("deleted=%d orphans=%d want=%d err=%v", deleted, len(orphans), want, err)
	}
	var remaining int64
	if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id=?", a.ID).Count(&remaining).Error; err != nil || remaining != 1 {
		t.Fatalf("remaining=%d want=1 err=%v", remaining, err)
	}
}

func assertBulkDeleteState(t *testing.T, db *gorm.DB, workspaceID, otherWorkspaceID uint, remaining, tombstones int64) {
	t.Helper()
	for _, model := range []any{&domain.ManagedProxy{}, &domain.WorkspaceProxyFilterIndex{}} {
		var count int64
		if err := db.Model(model).Where("workspace_id=?", workspaceID).Count(&count).Error; err != nil || count != remaining {
			t.Fatalf("%T remaining=%d want=%d error=%v", model, count, remaining, err)
		}
		if err := db.Model(model).Where("workspace_id=?", otherWorkspaceID).Count(&count).Error; err != nil || count != 1 {
			t.Fatalf("changed other workspace %T count=%d error=%v", model, count, err)
		}
	}
	for _, model := range []any{&domain.ProxyTagAssignment{}, &domain.ProxyCheckerPlan{}} {
		var count int64
		if err := db.Model(model).Where("workspace_id=?", workspaceID).Count(&count).Error; err != nil || count != remaining {
			t.Fatalf("%T remaining=%d want=%d error=%v", model, count, remaining, err)
		}
	}
	var deletedChanges int64
	if err := db.Model(&domain.CheckerProxyChange{}).Where("workspace_id=? AND deleted", workspaceID).Count(&deletedChanges).Error; err != nil || deletedChanges != tombstones {
		t.Fatalf("deleted checker changes=%d want=%d error=%v", deletedChanges, tombstones, err)
	}
	var stat domain.WorkspaceScrapeSourceStat
	if err := db.First(&stat, "workspace_id=? AND scrape_site_id=1", workspaceID).Error; err != nil || int64(stat.ProxyCount) != remaining {
		t.Fatalf("source count=%d want=%d error=%v", stat.ProxyCount, remaining, err)
	}
	if stat.AliveCount != 0 || int64(stat.DeadCount) != remaining || stat.UnknownCount != 0 {
		t.Fatalf("source health alive=%d dead=%d unknown=%d", stat.AliveCount, stat.DeadCount, stat.UnknownCount)
	}
	stat = domain.WorkspaceScrapeSourceStat{}
	if err := db.First(&stat, "workspace_id=? AND scrape_site_id=1", otherWorkspaceID).Error; err != nil || stat.ProxyCount != 1 {
		t.Fatalf("other workspace source count=%d error=%v", stat.ProxyCount, err)
	}
	if stat.AliveCount != 0 || stat.DeadCount != 1 || stat.UnknownCount != 0 {
		t.Fatalf("other workspace source health alive=%d dead=%d unknown=%d", stat.AliveCount, stat.DeadCount, stat.UnknownCount)
	}
	var usage domain.WorkspaceUsagePeriod
	if err := db.First(&usage, "workspace_id=?", workspaceID).Error; err != nil || int64(usage.ActiveRoutes) != remaining {
		t.Fatalf("usage active=%d want=%d error=%v", usage.ActiveRoutes, remaining, err)
	}
}

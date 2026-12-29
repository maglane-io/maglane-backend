package database

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/checkerconfig"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func seedCheckerTag(t *testing.T, db *gorm.DB, workspaceID uint, name string) domain.ProxyTag {
	t.Helper()
	tag := domain.ProxyTag{WorkspaceID: workspaceID, Name: name, Color: "#22C55E"}
	if err := tag.Normalize(); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&tag).Error; err != nil {
		t.Fatal(err)
	}
	return tag
}

func TestCheckerTagProjectionWritesOnlyChangedRoutesPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	// This fixture writes real evidence below, and ingestion queues a
	// read-model refresh for it. Finish that work against this test's schema
	// before the package handle is restored, so later tests do not receive it.
	t.Cleanup(func() { drainReadModel(t) })
	ruleTag := seedCheckerTag(t, db, a.ID, "Checker")
	classTag := seedCheckerTag(t, db, a.ID, "Classification")
	a.CheckerConfig.Rules = []dto.TagCheckerRule{{TagID: ruleTag.ID, Mode: "remove", Protocols: []string{"http"}}}
	if err := db.Model(&a).Select("CheckerConfig").Updates(a).Error; err != nil {
		t.Fatal(err)
	}
	// A large untagged population must not be rewritten by one tag edit.
	if err := db.Exec(`INSERT INTO proxies (id, host, ip_address, port, country, estimated_type) SELECT n, '192.0.2.2', '192.0.2.2', 8080, '', '' FROM generate_series(100,10099) n`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO user_proxies (workspace_id,proxy_id,state) SELECT ?, n,'active' FROM generate_series(100,10099) n`, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	snapshot, err := LoadCheckerWorkspace(context.Background(), a.ID)
	if err != nil {
		t.Fatal(err)
	}
	checkedAt := time.Now().UTC().Truncate(time.Microsecond)
	stat := domain.ProxyStatistic{
		ProxyID: proxy.ID, ProtocolID: 1, JudgeID: judge.ID, Alive: true,
		TransportProtocol: "tcp", CheckTimeout: 1000, CreatedAt: checkedAt,
		WorkspaceIDs:  []uint{a.ID},
		CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: a.ID, ConfigKey: snapshot.Default.Keys[0], Alive: true}},
	}
	if err := InsertProxyStatistics(context.Background(), []domain.ProxyStatistic{stat}, 100); err != nil {
		t.Fatal(err)
	}
	// Give the tag-removal path genuine current health to invalidate. Without
	// evidence, unknown-to-unknown reconciliation correctly performs no update.
	if err := readmodel.RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(db, a.ID, []uint64{proxy.ID}); err != nil {
		t.Fatal(err)
	}
	assertHealth := func(healthy bool) {
		t.Helper()
		var indexed domain.WorkspaceProxyFilterIndex
		if err := db.First(&indexed, "workspace_id=? AND proxy_id=?", a.ID, proxy.ID).Error; err != nil {
			t.Fatal(err)
		}
		if indexed.Alive != healthy || indexed.AliveHTTP != healthy || (indexed.HealthOverall != nil) != healthy || (indexed.HealthHTTP != nil) != healthy {
			t.Fatalf("indexed HTTP health=%+v want healthy=%t", indexed, healthy)
		}
		if healthy && (*indexed.HealthOverall != 100 || *indexed.HealthHTTP != 100) {
			t.Fatal("successful single-protocol evidence did not project 100% health", indexed.HealthOverall, indexed.HealthHTTP)
		}
		// Exercise the public health query without launching an unrelated,
		// asynchronous missing-reputation backfill past fixture teardown.
		rows, total := GetProxyInfoPageWithFiltersAndOptions(a.ID, 1, 40, proxy.GetIp(), dto.ProxyListFilters{}, ProxyPageQueryOptions{
			IncludeHealth: true, IncludeReputation: false,
		})
		if total != 1 || len(rows) != 1 || rows[0].Id != int(proxy.ID) || rows[0].Alive != healthy || rows[0].HealthKnown != healthy {
			t.Fatalf("visible tag health=%+v total=%d want healthy=%t", rows, total, healthy)
		}
		if healthy {
			if !indexed.LatestCheck.Equal(checkedAt) || !rows[0].LatestCheck.Equal(checkedAt) {
				t.Fatal("matching current evidence was not projected", indexed.LatestCheck, rows[0].LatestCheck, checkedAt)
			}
		} else if !indexed.LatestCheck.IsZero() || !rows[0].LatestCheck.IsZero() {
			t.Fatal("disabled HTTP check retained visible evidence", indexed.LatestCheck, rows[0].LatestCheck)
		}
	}
	assertHealth(true)
	var projected int64
	if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Where("workspace_id=?", a.ID).Count(&projected).Error; err != nil || projected != 10001 {
		t.Fatal("untouched control population was not projected before auditing", projected, err)
	}
	for _, sql := range []string{
		`CREATE TABLE checker_projection_updates (proxy_id bigint)`,
		`CREATE FUNCTION count_checker_projection_update() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO checker_projection_updates VALUES (NEW.proxy_id); RETURN NEW; END $$`,
		`CREATE TRIGGER count_checker_projection_updates AFTER UPDATE ON user_proxy_filter_indexes FOR EACH ROW EXECUTE FUNCTION count_checker_projection_update()`,
	} {
		if err := db.Exec(sql).Error; err != nil {
			t.Fatal(err)
		}
	}
	assertCheckerClean := func(message string) {
		t.Helper()
		var workspace domain.Workspace
		if err := db.Select("checker_dirty").First(&workspace, a.ID).Error; err != nil {
			t.Fatal(err)
		}
		if workspace.CheckerDirty {
			t.Fatal(message)
		}
	}
	assertUpdates := func(want int64) {
		t.Helper()
		var got int64
		if err := db.Table("checker_projection_updates").Count(&got).Error; err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("filter rows rewritten=%d want=%d", got, want)
		}
		var unrelated int64
		if err := db.Table("checker_projection_updates").Where("proxy_id <> ?", proxy.ID).Count(&unrelated).Error; err != nil || unrelated != 0 {
			t.Fatal("tag edit rewrote an unrelated route", unrelated, err)
		}
		if err := db.Exec("TRUNCATE checker_projection_updates").Error; err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	if err := AddProxyTagsToProxies(a.ID, []uint64{proxy.ID}, []uint64{classTag.ID}); err != nil {
		t.Fatal(err)
	}
	assertCheckerClean("classification tag invalidated checker")
	if _, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	assertUpdates(0)
	assertHealth(true)
	t.Logf("classification edit plus explicit reconciliation, 10,001 routes: %s; filter writes=0", time.Since(start))
	if err := AddProxyTagsToProxies(a.ID, []uint64{proxy.ID}, []uint64{ruleTag.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	assertUpdates(1)
	assertHealth(false)
	// Keep the checker tag while editing only classification membership.
	if _, err := ReplaceProxyTags(a.ID, proxy.ID, []uint64{ruleTag.ID}); err != nil {
		t.Fatal(err)
	}
	assertCheckerClean("unchanged checker membership invalidated")
	if _, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	assertUpdates(0)
	assertHealth(false)
	if _, err := ReplaceProxyTags(a.ID, proxy.ID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	assertUpdates(1)
	assertHealth(true)
	// A fresh process reading the already-projected generation writes nothing.
	if _, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	assertUpdates(0)
	assertHealth(true)
}

func TestCheckerSharedDefaultReversionReloadsAllOverridesPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, proxy, _ := seedCheckerEvidenceTest(t, db)
	tag := seedCheckerTag(t, db, a.ID, "Inherited checks")
	a.CheckerConfig.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "add", Protocols: []string{"socks5"}}}
	if err := db.Model(&a).Select("CheckerConfig").Updates(a).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ProxyTagAssignment{WorkspaceID: a.ID, ProxyID: proxy.ID, ProxyTagID: tag.ID}).Error; err != nil {
		t.Fatal(err)
	}
	original, err := LoadCheckerWorkspace(context.Background(), a.ID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := checkerconfig.Initialize(ctx, nil, func(context.Context, uint) (*checkerconfig.Workspace, error) { return original, nil }, func(context.Context) ([]uint, error) { return []uint{a.ID}, nil }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		stopped, stop := context.WithCancel(context.Background())
		stop()
		_ = checkerconfig.Initialize(stopped, nil, nil, func(context.Context) ([]uint, error) { return nil, nil })
	})
	for _, timeout := range []uint16{2000, 1000} {
		settings := *a.CheckerConfig
		settings.Defaults.Timeout = timeout
		if err := UpdateWorkspaceSettings(a.ID, 1, dto.UserSettings{ProvidedFields: map[string]bool{"checker_settings": true}, CheckerSettings: &settings}); err != nil {
			t.Fatal(err)
		}
		current, err := LoadCheckerWorkspace(context.Background(), a.ID)
		if err != nil {
			t.Fatal(err)
		}
		if current.Value.CheckerFullRevision <= original.Value.CheckerRevision || current.Plan(proxy.ID).Settings[3].Timeout != timeout {
			t.Fatal("shared change did not advance the full-refresh watermark or reload inherited settings")
		}
		var persisted domain.ProxyCheckerPlan
		if err := db.Where("workspace_id=? AND proxy_id=? AND protocol_id=4", a.ID, proxy.ID).First(&persisted).Error; err != nil {
			t.Fatal(err)
		}
		if persisted.ConfigID != current.Plan(proxy.ID).KeyIDs[3] || persisted.ConfigID == 0 {
			t.Fatal("a missed shared change left an obsolete override")
		}
	}
}

func TestCheckerRemovedMembershipDoesNotSurviveReimportPostgres(t *testing.T) {
	for _, automatic := range []bool{false, true} {
		for _, prune := range []bool{false, true} {
			t.Run(fmt.Sprintf("automatic=%t/prune=%t", automatic, prune), func(t *testing.T) {
				db := setupProxyIngestionPostgresTest(t)
				a, _, proxy, _ := seedCheckerEvidenceTest(t, db)
				if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
					t.Fatal(err)
				}
				tag := seedCheckerTag(t, db, a.ID, "Former membership")
				timeout := uint16(2000)
				a.CheckerConfig.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "add", Protocols: []string{"http"}, Timeout: &timeout}}
				if err := db.Model(&a).Select("CheckerConfig").Updates(a).Error; err != nil {
					t.Fatal(err)
				}
				if err := db.Create(&domain.ProxyTagAssignment{WorkspaceID: a.ID, ProxyID: proxy.ID, ProxyTagID: tag.ID}).Error; err != nil {
					t.Fatal(err)
				}
				original, err := LoadCheckerWorkspace(context.Background(), a.ID)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				// Keep a process at the preceding revision, missing deletion messages.
				if err := checkerconfig.Initialize(ctx, nil, func(context.Context, uint) (*checkerconfig.Workspace, error) { return original, nil }, func(context.Context) ([]uint, error) { return []uint{a.ID}, nil }); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					cancel()
					stopped, stop := context.WithCancel(context.Background())
					stop()
					_ = checkerconfig.Initialize(stopped, nil, nil, func(context.Context) ([]uint, error) { return nil, nil })
				})
				if automatic {
					deleted, _, err := DeleteActiveManagedProxy(a.ID, proxy.ID)
					if err != nil || !deleted {
						t.Fatal("failure deletion failed", deleted, err)
					}
				} else if count, _, err := DeleteProxyRelation(a.ID, []int{int(proxy.ID)}); err != nil || count != 1 {
					t.Fatal("manual deletion failed", count, err)
				}
				if err := db.Model(&domain.CheckerProxyChange{}).Where("workspace_id=?", a.ID).Update("updated_at", time.Now().Add(-48*time.Hour)).Error; err != nil {
					t.Fatal(err)
				}
				if count, err := PruneDeletedCheckerRoutes(context.Background(), time.Now().Add(-24*time.Hour), 10); err != nil || count != 0 {
					t.Fatal("pending removal tombstone was pruned", count, err)
				}
				removed, err := LoadCheckerWorkspace(context.Background(), a.ID)
				if err != nil || removed.Proxies.Len() != 0 || original.Plan(proxy.ID).Settings[0].Timeout != timeout {
					t.Fatal("removal failed or mutated a published plan", err)
				}
				if prune {
					if count, err := PruneDeletedCheckerRoutes(context.Background(), time.Now().Add(-24*time.Hour), 10); err != nil || count != 1 {
						t.Fatal("committed removal did not expire", count, err)
					}
				}
				if err := db.Create(&domain.ManagedProxy{WorkspaceID: a.ID, ProxyID: proxy.ID}).Error; err != nil {
					t.Fatal(err)
				}
				reimported, err := LoadCheckerWorkspace(context.Background(), a.ID)
				if err != nil || reimported.Plan(proxy.ID) != reimported.Default || reimported.Plan(proxy.ID).Settings[0].Timeout != 1000 {
					t.Fatal("reimport reused old checker tags", err)
				}
				if !prune {
					if count, err := PruneDeletedCheckerRoutes(context.Background(), time.Now().Add(-24*time.Hour), 10); err != nil || count != 0 {
						t.Fatal("reimported membership journal was pruned", count, err)
					}
					var change domain.CheckerProxyChange
					if err := db.Where("workspace_id=? AND proxy_id=?", a.ID, proxy.ID).First(&change).Error; err != nil || change.Deleted {
						t.Fatal("reimported membership still marked removed", change, err)
					}
				}
			})
		}
	}
}

func TestCheckerMissedChangeAndReversionReconcilesPersistedProjectionPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	tag := seedCheckerTag(t, db, a.ID, "Timeout")
	timeout := uint16(2000)
	a.CheckerConfig.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "add", Protocols: []string{"http"}, Timeout: &timeout}}
	if err := db.Model(&a).Select("CheckerConfig").Updates(a).Error; err != nil {
		t.Fatal(err)
	}
	original, err := LoadCheckerWorkspace(context.Background(), a.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Install the original snapshot as a process that misses both notifications.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := checkerconfig.Initialize(ctx, nil, func(context.Context, uint) (*checkerconfig.Workspace, error) { return original, nil }, func(context.Context) ([]uint, error) { return []uint{a.ID}, nil }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		stopped, c := context.WithCancel(context.Background())
		c()
		_ = checkerconfig.Initialize(stopped, nil, nil, func(context.Context) ([]uint, error) { return nil, nil })
	})
	if err := AddProxyTagsToProxies(a.ID, []uint64{proxy.ID}, []uint64{tag.ID}); err != nil {
		t.Fatal(err)
	}
	changed, err := LoadCheckerWorkspace(context.Background(), a.ID)
	if err != nil || changed.Plan(proxy.ID).Settings[0].Timeout != timeout {
		t.Fatal("missed addition was not projected", changed, err)
	}
	if _, err := ReplaceProxyTags(a.ID, proxy.ID, nil); err != nil {
		t.Fatal(err)
	}
	// Its local snapshot already matches the reverted configuration, but SQL does not.
	reverted, err := LoadCheckerWorkspace(context.Background(), a.ID)
	if err != nil {
		t.Fatal(err)
	}
	var overrides int64
	if err := db.Model(&domain.ProxyCheckerPlan{}).Where("workspace_id = ?", a.ID).Count(&overrides).Error; err != nil || overrides != 0 {
		t.Fatal("stale overrides", overrides, err)
	}
	if reverted.Generation <= original.Generation {
		t.Fatal("persisted generation did not advance")
	}
	stat := domain.ProxyStatistic{ProxyID: proxy.ID, ProtocolID: 1, JudgeID: judge.ID, Alive: true, CreatedAt: time.Now().UTC(), WorkspaceIDs: []uint{a.ID}, CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: a.ID, ConfigKey: reverted.Default.Keys[0], Alive: true}}}
	if err := InsertProxyStatistics(context.Background(), []domain.ProxyStatistic{stat}, 100); err != nil {
		t.Fatal(err)
	}
	detail, err := GetProxyDetail(a.ID, proxy.ID)
	if err != nil || detail.Alive == nil || !*detail.Alive {
		t.Fatal("current success rejected after reversion", detail, err)
	}
}

func TestSmallSourceHealthAggregatesCandidatesPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, proxy, _ := seedCheckerEvidenceTest(t, db)
	if _, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	// Increase this to one million for the review's synthetic workload.
	routes := 10000
	if value := os.Getenv("MAGLANE_TEST_CHECKER_SOURCE_ROUTES"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 {
			t.Fatal("invalid source benchmark size", value)
		}
		routes = parsed
	}
	// Populate enough unrelated evidence to expose an unbounded aggregate plan.
	if err := db.Exec(`INSERT INTO proxies (id, host, ip_address, port, country, estimated_type) SELECT n, '192.0.2.2', '192.0.2.2', 8080, '', '' FROM generate_series(100,?) n`, 99+routes).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO user_proxies (workspace_id,proxy_id,state) SELECT ?, n,'active' FROM generate_series(100,?) n`, a.ID, 99+routes).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_latest_statistics (workspace_id,config_id,proxy_id,protocol_id,alive,statistic_id,checked_at) SELECT ?, w.checker_http_config_id,n,1,true,n,CURRENT_TIMESTAMP FROM generate_series(100,?) n CROSS JOIN workspaces w WHERE w.id = ?`, a.ID, 99+routes, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_latest_statistics (workspace_id,config_id,proxy_id,protocol_id,alive,statistic_id,checked_at) SELECT id,checker_http_config_id,?,1,true,?,CURRENT_TIMESTAMP FROM workspaces WHERE id=?`, proxy.ID, proxy.ID, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	site := domain.ScrapeSite{URL: "https://example.test/small"}
	if err := db.Create(&site).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: a.ID, ScrapeSiteID: site.ID, FetchMode: "http"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_scrape_site (proxy_id,scrape_site_id,created_at) VALUES (?,?,CURRENT_TIMESTAMP)`, proxy.ID, site.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := testdb.AnalyzeSchema(db); err != nil {
		t.Fatal(err)
	}
	capture := &checkerSourceQueryLogger{Interface: db.Logger}
	pg.DB = db.Session(&gorm.Session{Logger: capture})
	detail, err := GetScrapeSiteDetail(a.ID, site.ID)
	pg.DB = db
	if err != nil || detail.ProxyCount != 1 || detail.AliveCount != 1 {
		t.Fatal(fmt.Sprint(detail), err)
	}
	if capture.query == "" {
		t.Fatal("source detail did not query health")
	}
	var lines []string
	if err := db.Raw("EXPLAIN (ANALYZE, BUFFERS) " + capture.query).Scan(&lines).Error; err != nil {
		t.Fatal(err)
	}
	plan := strings.Join(lines, "\n")
	if strings.Contains(plan, "Seq Scan on proxy_latest_statistics") {
		t.Fatal("small source scanned workspace evidence", plan)
	}
	t.Log(plan)

}

type checkerSourceQueryLogger struct {
	logger.Interface
	query string
}

func (l *checkerSourceQueryLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	sql, _ := fc()
	if strings.Contains(sql, "COUNT(DISTINCT pss.proxy_id) AS proxy_count") {
		l.query = sql
	}
	l.Interface.Trace(ctx, begin, fc, err)
}

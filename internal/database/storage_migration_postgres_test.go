package database

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/evidence"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
	testdb "maglane/internal/testkit/db"
)

func TestCompactStorageUpgradeMigrationPreservesAllDataPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, b, proxy, judge := seedCheckerEvidenceTest(t, db)
	elite := domain.AnonymityLevel{ID: 1, Name: "elite"}
	if err := db.Create(&elite).Error; err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	longBody := strings.Repeat("REMOTE_ADDR=192.0.2.1\nHTTP_HOST=judge.example.test\nHTTP_ACCEPT=*/*\n", 6)
	shortBody := "OK-1"

	// Reconstruct the legacy pre-optimization table layouts on this isolated schema.
	legacyDDL := []string{
		`DROP TABLE IF EXISTS proxy_statistics CASCADE`,
		`DROP TABLE IF EXISTS proxy_latest_statistics CASCADE`,
		`DROP TABLE IF EXISTS proxy_checker_plans CASCADE`,
		`DROP TABLE IF EXISTS proxy_reputations CASCADE`,
		`DROP TABLE IF EXISTS user_proxy_filter_indexes CASCADE`,
		`DROP TABLE IF EXISTS checker_configs CASCADE`,
		`DROP TABLE IF EXISTS proxy_response_bodies CASCADE`,
		`ALTER TABLE workspaces DROP COLUMN IF EXISTS checker_http_config_id, DROP COLUMN IF EXISTS checker_https_config_id, DROP COLUMN IF EXISTS checker_socks4_config_id, DROP COLUMN IF EXISTS checker_socks5_config_id`,
		`CREATE TABLE proxy_statistics (
			id bigserial NOT NULL,
			alive boolean NOT NULL,
			attempt bigint NOT NULL,
			response_time bigint NOT NULL,
			response_body text,
			transport_protocol varchar(8) NOT NULL DEFAULT '',
			check_timeout integer NOT NULL DEFAULT 0,
			check_retries smallint NOT NULL DEFAULT 0,
			check_evidence jsonb,
			protocol_id bigint NOT NULL,
			proxy_id bigint NOT NULL,
			level_id bigint,
			judge_id bigint NOT NULL,
			created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (id, created_at)
		) PARTITION BY RANGE (created_at)`,
		`CREATE TABLE proxy_statistics_legacy_default PARTITION OF proxy_statistics DEFAULT`,
		`CREATE INDEX idx_proxy_statistics_created_at_id ON proxy_statistics (created_at, id)`,
		`CREATE INDEX idx_proxy_statistics_proxy_created_id ON proxy_statistics (proxy_id, created_at DESC, id DESC)`,
		`CREATE TABLE proxy_latest_statistics (
			workspace_id bigint NOT NULL DEFAULT 0,
			config_key varchar(64) NOT NULL DEFAULT '',
			transport_protocol varchar(8) NOT NULL DEFAULT '',
			proxy_id bigint NOT NULL,
			protocol_id bigint NOT NULL,
			alive boolean NOT NULL,
			statistic_id bigint NOT NULL,
			response_time integer,
			attempt integer,
			level_id bigint,
			judge_id bigint,
			checked_at timestamptz NOT NULL,
			created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (workspace_id, config_key, proxy_id, protocol_id)
		)`,
		`CREATE INDEX idx_proxy_latest_statistics_checked_at ON proxy_latest_statistics (checked_at)`,
		`CREATE INDEX idx_proxy_latest_statistics_proxy_checked_stat ON proxy_latest_statistics (proxy_id, checked_at DESC, statistic_id DESC)`,
		`CREATE TABLE proxy_checker_plans (
			workspace_id bigint NOT NULL,
			proxy_id bigint NOT NULL,
			protocol_id integer NOT NULL,
			config_key varchar(64) NOT NULL,
			transport varchar(8) NOT NULL DEFAULT '',
			PRIMARY KEY (workspace_id, proxy_id, protocol_id)
		)`,
		`CREATE TABLE proxy_reputations (
			id bigserial PRIMARY KEY,
			proxy_id bigint NOT NULL,
			kind varchar(16) NOT NULL,
			score numeric NOT NULL,
			label varchar(16) NOT NULL,
			signals jsonb,
			calculated_at timestamptz NOT NULL,
			updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE UNIQUE INDEX idx_proxy_reputation_proxy_kind ON proxy_reputations (proxy_id, kind)`,
		`CREATE TABLE user_proxy_filter_indexes (
			workspace_id bigint NOT NULL,
			proxy_id bigint NOT NULL,
			state varchar(16) NOT NULL DEFAULT 'active',
			pause_reason varchar(24) NOT NULL DEFAULT '',
			host varchar(253) NOT NULL DEFAULT '',
			ip_address inet,
			port integer NOT NULL DEFAULT 0,
			country varchar(56) NOT NULL DEFAULT 'N/A',
			country_key varchar(56) NOT NULL DEFAULT 'n/a',
			estimated_type varchar(20) NOT NULL DEFAULT 'N/A',
			type_key varchar(20) NOT NULL DEFAULT 'n/a',
			anonymity_level varchar(50) NOT NULL DEFAULT 'N/A',
			anonymity_key varchar(50) NOT NULL DEFAULT 'n/a',
			alive boolean NOT NULL DEFAULT false,
			latest_check timestamptz NOT NULL DEFAULT '0001-01-01 00:00:00+00',
			response_time integer NOT NULL DEFAULT 0,
			attempt integer NOT NULL DEFAULT 0,
			health_overall numeric,
			health_http numeric,
			health_https numeric,
			health_socks4 numeric,
			health_socks5 numeric,
			alive_http boolean NOT NULL DEFAULT false,
			alive_https boolean NOT NULL DEFAULT false,
			alive_socks4 boolean NOT NULL DEFAULT false,
			alive_socks5 boolean NOT NULL DEFAULT false,
			reputation_label varchar(16) NOT NULL DEFAULT 'unknown',
			reputation_score numeric,
			created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (workspace_id, proxy_id)
		)`,
		`CREATE INDEX idx_user_proxy_filter_host ON user_proxy_filter_indexes (host)`,
		`CREATE INDEX idx_user_proxy_filter_port ON user_proxy_filter_indexes (port)`,
	}
	for _, stmt := range legacyDDL {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatalf("legacy DDL failed (%s): %v", stmt, err)
		}
	}

	// Populate legacy rows covering every edge case: single-ws, multi-ws, empty key,
	// legacy unattributed, duplicate/unique response bodies, plans, reputations, geo JSON.
	if err := db.Exec(`UPDATE workspaces SET checker_generation = 1, checker_http_key = ? WHERE id = ?`, "legacy-a-http", a.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE workspaces SET checker_generation = 1, checker_http_key = ? WHERE id = ?`, "legacy-b-http", b.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_checker_plans (workspace_id, proxy_id, protocol_id, config_key, transport) VALUES (?, ?, 2, 'legacy-a-https-override', 'quic')`, a.ID, proxy.ID).Error; err != nil {
		t.Fatal(err)
	}

	multiEv, _ := json.Marshal([]domain.WorkspaceCheckEvidence{
		{WorkspaceID: a.ID, ConfigKey: "legacy-a-http", Alive: true},
		{WorkspaceID: b.ID, ConfigKey: "legacy-b-http", Alive: false},
	})
	singleEv, _ := json.Marshal([]domain.WorkspaceCheckEvidence{
		{WorkspaceID: a.ID, ConfigKey: "legacy-a-old", Alive: false},
	})
	emptyKeyEv, _ := json.Marshal([]domain.WorkspaceCheckEvidence{
		{WorkspaceID: a.ID, ConfigKey: "", Alive: true},
	})
	seedStats := []struct {
		id        int64
		alive     bool
		ms        int
		body      string
		evidence  *string
		createdAt time.Time
	}{
		{101, true, 120, longBody, new(string(multiEv)), now.Add(-1 * time.Minute)},
		{102, true, 140, longBody, new(string(singleEv)), now.Add(-2 * time.Minute)},
		{103, false, 900, shortBody, new(string(emptyKeyEv)), now.Add(-3 * time.Minute)},
		{104, true, 210, "", nil, now.Add(-4 * time.Minute)},
	}
	for _, s := range seedStats {
		if err := db.Exec(`INSERT INTO proxy_statistics (id, alive, attempt, response_time, response_body, transport_protocol, check_timeout, check_retries, check_evidence, protocol_id, proxy_id, level_id, judge_id, created_at)
			VALUES (?, ?, 1, ?, ?, 'tcp', 1000, 1, ?::jsonb, 1, ?, 1, ?, ?)`,
			s.id, s.alive, s.ms, s.body, s.evidence, proxy.ID, judge.ID, s.createdAt).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec(`SELECT setval(pg_get_serial_sequence('proxy_statistics', 'id'), 200)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_latest_statistics (workspace_id, config_key, transport_protocol, proxy_id, protocol_id, alive, statistic_id, response_time, attempt, level_id, judge_id, checked_at)
		VALUES (?, 'legacy-a-http', 'tcp', ?, 1, true, 101, 120, 1, 1, ?, ?),
		       (?, 'legacy-b-http', 'tcp', ?, 1, false, 101, 120, 1, 1, ?, ?)`,
		a.ID, proxy.ID, judge.ID, now.Add(-1*time.Minute),
		b.ID, proxy.ID, judge.ID, now.Add(-1*time.Minute)).Error; err != nil {
		t.Fatal(err)
	}
	wantSignals := map[string]any{
		"check_count":          float64(25),
		"recent_alive":         true,
		"consecutive_failures": float64(0),
		"avg_latency_ms":       float64(134.5),
		"stability_ratio":      float64(0.92),
		"weighted_alive_ratio": float64(0.96),
		"protocols_alive":      float64(2),
		"protocols_checked":    float64(3),
		"abuseipdb": map[string]any{
			"confidence_score": float64(12),
			"total_reports":    float64(3),
			"is_tor":           false,
		},
		"sources": []any{
			map[string]any{"name": "blacklist-a", "listed": true, "weight": float64(-15)},
		},
		"custom_extra": "preserved-losslessly",
	}
	signalsJSON, err := json.Marshal(wantSignals)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_reputations (proxy_id, kind, score, label, signals, calculated_at, updated_at)
		VALUES (?, 'overall', 88.5, 'good', ?::jsonb, ?, CURRENT_TIMESTAMP)`,
		proxy.ID, string(signalsJSON), now).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE proxies SET country = 'Germany', estimated_type = 'Residential' WHERE id = ?`, proxy.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO user_proxy_filter_indexes (workspace_id, proxy_id, state, host, ip_address, port, country, country_key, estimated_type, type_key, anonymity_level, anonymity_key, alive, latest_check, health_overall, reputation_label, reputation_score)
		VALUES (?, ?, 'active', '192.0.2.1', '192.0.2.1', 8080, 'Germany', 'germany', 'Residential', 'residential', 'elite', 'elite', true, ?, 100.0, 'good', 88.5)`,
		a.ID, proxy.ID, now.Add(-1*time.Minute)).Error; err != nil {
		t.Fatal(err)
	}

	// Run the full production upgrade migration pipeline twice to verify idempotency.
	runUpgrade := func(pass int) {
		t.Helper()
		if err := schema.PrepareCheckerSettingsSchema(db); err != nil {
			t.Fatalf("pass %d PrepareCheckerSettingsSchema: %v", pass, err)
		}
		migrations := schema.DefaultMigrations()
		if schema.ShouldSkipProxyStatisticsAutoMigrate(db) {
			migrations = schema.RemoveMigrationModel(migrations, domain.ProxyStatistic{})
		}
		if err := db.AutoMigrate(migrations...); err != nil {
			t.Fatalf("pass %d AutoMigrate: %v", pass, err)
		}
		for name, step := range map[string]func() error{
			"EnsureCheckerSettingsSchema":          func() error { return schema.EnsureCheckerSettingsSchema(db) },
			"EnsureProxyStatisticsPartitionSchema": func() error { return schema.EnsureProxyStatisticsPartitionSchema(db) },
			"EnsureProxyListPerformanceSchema":     func() error { return schema.EnsureProxyListPerformanceSchema(db) },
			"EnsureProxyStatisticsRetentionSchema": func() error { return schema.EnsureProxyStatisticsRetentionSchema(db) },
			"EnsureProxyReputationSchema":          func() error { return schema.EnsureProxyReputationSchema(db) },
			"EnsureReadModelSchema":                func() error { return schema.EnsureReadModelSchema(db) },
			"EnsureProxyQueryIndexSchema":          func() error { return schema.EnsureProxyQueryIndexSchema(db) },
		} {
			if err := step(); err != nil {
				t.Fatalf("pass %d %s: %v", pass, name, err)
			}
		}
	}
	runUpgrade(1)
	runUpgrade(2)

	// Verify retired bloat columns and redundant indexes were removed.
	for _, retired := range []struct{ table, column string }{
		{"proxy_statistics", "check_evidence"},
		{"proxy_statistics", "response_body"},
		{"proxy_latest_statistics", "config_key"},
		{"proxy_latest_statistics", "created_at"},
		{"proxy_latest_statistics", "updated_at"},
		{"proxy_checker_plans", "config_key"},
		{"proxy_reputations", "id"},
		{"proxy_reputations", "updated_at"},
		{"user_proxy_filter_indexes", "country_key"},
		{"user_proxy_filter_indexes", "type_key"},
		{"user_proxy_filter_indexes", "anonymity_key"},
		{"user_proxy_filter_indexes", "created_at"},
	} {
		if db.Migrator().HasColumn(retired.table, retired.column) {
			t.Fatalf("retired column %s.%s still exists after upgrade", retired.table, retired.column)
		}
	}

	// Verify 100% lossless preservation of response bodies (and deduplication of the 2 identical long bodies).
	var bodyCount int64
	if err := db.Model(&domain.ProxyResponseBody{}).Count(&bodyCount).Error; err != nil || bodyCount != 2 {
		t.Fatalf("deduplicated proxy_response_bodies count = %d (err=%v), want 2", bodyCount, err)
	}
	var allStats []domain.ProxyStatistic
	if err := db.Order("id ASC").Find(&allStats).Error; err != nil || len(allStats) != 4 {
		t.Fatalf("migrated statistics count = %d (err=%v), want 4", len(allStats), err)
	}
	if err := evidence.HydrateProxyStatistics(db, allStats); err != nil {
		t.Fatal(err)
	}
	if allStats[0].ResponseBody != longBody || allStats[1].ResponseBody != longBody || allStats[2].ResponseBody != shortBody || allStats[3].ResponseBody != "" {
		t.Fatalf("response bodies changed after migration: %q / %q / %q / %q", allStats[0].ResponseBody, allStats[1].ResponseBody, allStats[2].ResponseBody, allStats[3].ResponseBody)
	}
	if len(allStats[0].CheckEvidence) != 2 ||
		allStats[0].CheckEvidence[0] != (domain.WorkspaceCheckEvidence{WorkspaceID: a.ID, ConfigKey: "legacy-a-http", Alive: true}) ||
		allStats[0].CheckEvidence[1] != (domain.WorkspaceCheckEvidence{WorkspaceID: b.ID, ConfigKey: "legacy-b-http", Alive: false}) {
		t.Fatalf("multi-workspace check_evidence changed: %+v", allStats[0].CheckEvidence)
	}
	if len(allStats[1].CheckEvidence) != 1 || allStats[1].CheckEvidence[0] != (domain.WorkspaceCheckEvidence{WorkspaceID: a.ID, ConfigKey: "legacy-a-old", Alive: false}) {
		t.Fatalf("single-workspace check_evidence changed: %+v", allStats[1].CheckEvidence)
	}
	if len(allStats[2].CheckEvidence) != 1 || allStats[2].CheckEvidence[0] != (domain.WorkspaceCheckEvidence{WorkspaceID: a.ID, ConfigKey: "", Alive: true}) {
		t.Fatalf("empty-key check_evidence changed: %+v", allStats[2].CheckEvidence)
	}
	if len(allStats[3].CheckEvidence) != 0 {
		t.Fatalf("legacy unattributed check_evidence changed: %+v", allStats[3].CheckEvidence)
	}

	// Verify workspace-scoped reads (history, detail, response body, reputation, filter list).
	pageA, err := GetProxyStatisticsPage(a.ID, proxy.ID, dto.ProxyStatisticsQuery{Page: 1, PageSize: 20})
	if err != nil || pageA.Total != 4 || pageA.Counts.Alive != 3 || pageA.Counts.Dead != 1 {
		t.Fatalf("workspace A history page = %+v, err = %v", pageA, err)
	}
	currentPageA, err := GetProxyStatisticsPage(a.ID, proxy.ID, dto.ProxyStatisticsQuery{Page: 1, Settings: "current"})
	if err != nil || currentPageA.Total != 1 || !currentPageA.Statistics[0].Current {
		t.Fatalf("workspace A current settings page = %+v, err = %v", currentPageA, err)
	}
	prevPageA, err := GetProxyStatisticsPage(a.ID, proxy.ID, dto.ProxyStatisticsQuery{Page: 1, Settings: "previous"})
	if err != nil || prevPageA.Total != 3 {
		t.Fatalf("workspace A previous settings page = %+v, err = %v", prevPageA, err)
	}
	statDetail, err := GetProxyStatisticResponseBody(a.ID, proxy.ID, 101)
	if err != nil || statDetail.ResponseBody != longBody {
		t.Fatalf("migrated stat detail body mismatch: %+v err=%v", statDetail, err)
	}
	detailA, err := GetProxyDetail(a.ID, proxy.ID)
	if err != nil || detailA == nil || detailA.Alive == nil || !*detailA.Alive {
		t.Fatalf("workspace A detail = %+v err=%v", detailA, err)
	}
	detailB, err := GetProxyDetail(b.ID, proxy.ID)
	if err != nil || detailB == nil || detailB.Alive == nil || *detailB.Alive {
		t.Fatalf("workspace B detail = %+v err=%v", detailB, err)
	}

	// Verify reputation signals round-tripped losslessly through binary encoding.
	reps, err := GetProxyReputations(context.Background(), []uint64{proxy.ID})
	if err != nil || len(reps[proxy.ID]) != 1 {
		t.Fatalf("migrated reputations = %+v err=%v", reps, err)
	}
	gotRep := reps[proxy.ID][0]
	gotSignals, err := domain.DecodeReputationSignals(gotRep.Signals)
	if err != nil {
		t.Fatalf("decode migrated reputation signals: %v", err)
	}
	if gotRep.Score != 88.5 || gotRep.Label != "good" || !reflect.DeepEqual(gotSignals, wantSignals) {
		t.Fatalf("migrated reputation mismatch: got=%+v decoded=%+v wantSignals=%+v", gotRep, gotSignals, wantSignals)
	}

	// Verify read model refresh + case-insensitive filters still work cleanly after upgrade.
	if err := readmodel.RefreshWorkspaceProxyFilterIndexes(db, "WHERE up.workspace_id = ?", a.ID); err != nil {
		t.Fatal(err)
	}
	if err := testdb.AnalyzeSchema(db); err != nil {
		t.Fatal(err)
	}
	filtered, total := GetProxyInfoPageWithFilters(a.ID, 1, 20, "germany", dto.ProxyListFilters{
		Countries:       []string{"germany"},
		Types:           []string{"residential"},
		AnonymityLevels: []string{"elite"},
		Status:          "alive",
	})
	if total != 1 || len(filtered) != 1 || uint64(filtered[0].Id) != proxy.ID {
		t.Fatalf("filtered list after upgrade = %+v (total=%d)", filtered, total)
	}
	if snapshot, err := LoadCheckerWorkspace(context.Background(), a.ID); err != nil || snapshot == nil || snapshot.Default.KeyIDs[0] == 0 {
		t.Fatalf("LoadCheckerWorkspace after upgrade = %+v err=%v", snapshot, err)
	}
}

func TestInsertProxyStatisticsConcurrentOverlappingResponseBodiesNoDeadlockPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	now := time.Now().UTC().Truncate(time.Microsecond)

	// Pre-create one stale body so concurrent workers also race on last_seen_at bumps.
	staleBody := strings.Repeat("REMOTE_ADDR=198.51.100.1\nSTALE=true\n", 4)
	if _, err := evidence.EnsureResponseBodyIDs(db, map[string]time.Time{staleBody: now.Add(-24 * time.Hour)}); err != nil {
		t.Fatal(err)
	}

	// Build a shared pool of 80 new response bodies and 4 workers × 8 batches (32 total)
	// with heavy overlap to stress unique-index locking on proxy_response_bodies(body_hash).
	const workers = 4
	const batchesPerWorker = 8
	const bodiesPerBatch = 40
	sharedBodies := make([]string, 80)
	for i := range sharedBodies {
		sharedBodies[i] = fmt.Sprintf("HTTP/1.1 200 OK\r\nREMOTE_ADDR=198.51.100.%d\r\nHTTP_HOST=judge-%d.example.test\r\nHTTP_ACCEPT=*/*\r\nBODY_INDEX=%d\r\n", i%250+1, i%4, i)
	}

	errCh := make(chan error, workers*batchesPerWorker)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for b := 0; b < batchesPerWorker; b++ {
				stats := make([]domain.ProxyStatistic, 0, bodiesPerBatch+1)
				base := (b * 10) % len(sharedBodies)
				for i := 0; i < bodiesPerBatch; i++ {
					idx := (base + i + worker*3) % len(sharedBodies)
					stats = append(stats, domain.ProxyStatistic{
						ProxyID:           proxy.ID,
						ProtocolID:        1,
						JudgeID:           judge.ID,
						Alive:             true,
						ResponseTime:      42,
						Attempt:           1,
						TransportProtocol: "tcp",
						ResponseBody:      sharedBodies[idx],
						CheckEvidence: []domain.WorkspaceCheckEvidence{
							{WorkspaceID: a.ID, ConfigKey: a.CheckerHTTPKey, Alive: true},
						},
						CreatedAt: now.Add(time.Duration(worker*1000+b*100+i) * time.Millisecond),
					})
				}
				stats = append(stats, domain.ProxyStatistic{
					ProxyID:           proxy.ID,
					ProtocolID:        1,
					JudgeID:           judge.ID,
					Alive:             true,
					ResponseTime:      55,
					Attempt:           1,
					TransportProtocol: "tcp",
					ResponseBody:      staleBody,
					CheckEvidence: []domain.WorkspaceCheckEvidence{
						{WorkspaceID: a.ID, ConfigKey: a.CheckerHTTPKey, Alive: true},
					},
					CreatedAt: now.Add(time.Duration(worker*1000+b*100+bodiesPerBatch) * time.Millisecond),
				})
				if err := InsertProxyStatistics(context.Background(), stats, len(stats)); err != nil {
					errCh <- fmt.Errorf("worker %d batch %d: %w", worker, b, err)
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	var statCount int64
	if err := db.Model(&domain.ProxyStatistic{}).Count(&statCount).Error; err != nil {
		t.Fatal(err)
	}
	if want := int64(workers * batchesPerWorker * (bodiesPerBatch + 1)); statCount != want {
		t.Fatalf("inserted statistics = %d, want %d", statCount, want)
	}
	var bodyCount int64
	if err := db.Model(&domain.ProxyResponseBody{}).Count(&bodyCount).Error; err != nil {
		t.Fatal(err)
	}
	if bodyCount != int64(len(sharedBodies)+1) {
		t.Fatalf("deduplicated proxy_response_bodies = %d, want %d", bodyCount, len(sharedBodies)+1)
	}
}

func TestProxySearchFilterSortAndMultiVersionHistoryPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	now := time.Now().UTC().Truncate(time.Microsecond)

	p2 := domain.Proxy{IP: "203.0.113.50", IPAddress: new("203.0.113.50"), Port: 3128, Country: "Germany", EstimatedType: "Datacenter"}
	if err := db.Create(&p2).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ManagedProxy{WorkspaceID: a.ID, ProxyID: p2.ID, State: domain.ManagedProxyStateActive}).Error; err != nil {
		t.Fatal(err)
	}
	p3 := domain.Proxy{IP: "203.0.113.51", IPAddress: new("203.0.113.51"), Port: 3129, Country: "Brazil", EstimatedType: "Datacenter"}
	if err := db.Create(&p3).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ManagedProxy{WorkspaceID: a.ID, ProxyID: p3.ID, State: domain.ManagedProxyStateActive}).Error; err != nil {
		t.Fatal(err)
	}
	tag := domain.ProxyTag{WorkspaceID: a.ID, Name: "198.51-special", NameKey: "198.51-special", Color: "#22C55E"}
	if err := db.Create(&tag).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ProxyTagAssignment{WorkspaceID: a.ID, ProxyID: p2.ID, ProxyTagID: tag.ID}).Error; err != nil {
		t.Fatal(err)
	}

	// Seed filter read model rows directly.
	if err := db.Exec(`INSERT INTO user_proxy_filter_indexes (workspace_id, proxy_id, state, host, ip_address, port, country, estimated_type, anonymity_level, alive, latest_check, response_time, health_overall, reputation_label, reputation_score)
		VALUES
		(?, ?, 'active', '192.0.2.1', '192.0.2.1', 8080, 'France', 'Residential', 'anonymous', true, ?, 350, 90, 'good', 80),
		(?, ?, 'active', '203.0.113.50', '203.0.113.50', 3128, 'Germany', 'Datacenter', 'elite', true, ?, 80, 95, 'good', 90),
		(?, ?, 'active', '203.0.113.51', '203.0.113.51', 3129, 'Brazil', 'Datacenter', 'anonymous', true, ?, 200, 75, 'bad', 30)`,
		a.ID, proxy.ID, now, a.ID, p2.ID, now, a.ID, p3.ID, now).Error; err != nil {
		t.Fatal(err)
	}

	// Text search matches host, country, reputation, and tag via indexed UNION without false negatives.
	got, total := GetProxyInfoPageWithFilters(a.ID, 1, 20, "germany", dto.ProxyListFilters{})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != p2.ID {
		t.Fatalf("text search germany = %+v (total=%d)", got, total)
	}
	got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, "special", dto.ProxyListFilters{})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != p2.ID {
		t.Fatalf("text search tag special = %+v (total=%d)", got, total)
	}
	got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, "no-such-term", dto.ProxyListFilters{})
	if total != 0 || len(got) != 0 {
		t.Fatalf("text search no-match = %+v (total=%d)", got, total)
	}
	// LIKE wildcards/escapes must evaluate per column rather than across concatenated fields.
	for _, crossColumnWildcard := range []string{"a%b", "a%g", "r_g", "a%e%d"} {
		got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, crossColumnWildcard, dto.ProxyListFilters{})
		if total != 0 || len(got) != 0 {
			t.Fatalf("cross-column wildcard search %q = %+v (total=%d), want 0", crossColumnWildcard, got, total)
		}
	}
	got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, "g%y", dto.ProxyListFilters{})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != p2.ID {
		t.Fatalf("within-column wildcard search g%%y = %+v (total=%d)", got, total)
	}

	// IP CIDR search matches IP via GiST index AND tag via UNION branch.
	got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, "192.0.2.", dto.ProxyListFilters{})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != proxy.ID {
		t.Fatalf("IP search 192.0.2. = %+v (total=%d)", got, total)
	}
	got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, "198.51", dto.ProxyListFilters{})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != p2.ID {
		t.Fatalf("IP search matching tag 198.51 = %+v (total=%d)", got, total)
	}
	got, total = GetProxyInfoPageWithFilters(a.ID, 1, 20, "203.0.113.50", dto.ProxyListFilters{AnonymityLevels: []string{"elite"}})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != p2.ID {
		t.Fatalf("IP search with anonymity filter = %+v (total=%d)", got, total)
	}

	// Anonymity filter + response_time sort (ASC and DESC).
	got, total = GetProxyInfoPageWithFiltersAndOptions(a.ID, 1, 20, "", dto.ProxyListFilters{AnonymityLevels: []string{"elite"}}, ProxyPageQueryOptions{SortField: "response_time", SortOrder: "asc"})
	if total != 1 || len(got) != 1 || uint64(got[0].Id) != p2.ID {
		t.Fatalf("anonymity filter = %+v (total=%d)", got, total)
	}
	gotAsc, totalAsc := GetProxyInfoPageWithFiltersAndOptions(a.ID, 1, 20, "", dto.ProxyListFilters{}, ProxyPageQueryOptions{SortField: "response_time", SortOrder: "asc"})
	if totalAsc != 3 || len(gotAsc) != 3 || uint64(gotAsc[0].Id) != p2.ID || uint64(gotAsc[1].Id) != p3.ID || uint64(gotAsc[2].Id) != proxy.ID {
		t.Fatalf("sort response_time asc = %+v (total=%d)", gotAsc, totalAsc)
	}
	gotDesc, totalDesc := GetProxyInfoPageWithFiltersAndOptions(a.ID, 1, 20, "", dto.ProxyListFilters{}, ProxyPageQueryOptions{SortField: "response_time", SortOrder: "desc"})
	if totalDesc != 3 || len(gotDesc) != 3 || uint64(gotDesc[0].Id) != proxy.ID || uint64(gotDesc[1].Id) != p3.ID || uint64(gotDesc[2].Id) != p2.ID {
		t.Fatalf("sort response_time desc = %+v (total=%d)", gotDesc, totalDesc)
	}

	// History & hourly chart with 200 extra checker_configs versions for workspace A.
	if err := db.Exec(`INSERT INTO checker_configs (workspace_id, config_key) SELECT ?, 'old-ver-' || n FROM generate_series(1, 200) n`, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	stats := []domain.ProxyStatistic{
		{
			ProxyID: proxy.ID, ProtocolID: 1, JudgeID: judge.ID, Alive: true, ResponseTime: 100, Attempt: 1, TransportProtocol: "tcp",
			CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: a.ID, ConfigKey: a.CheckerHTTPKey, Alive: true}},
			CreatedAt:     now.Add(-2 * time.Hour),
		},
		{
			ProxyID: proxy.ID, ProtocolID: 1, JudgeID: judge.ID, Alive: false, ResponseTime: 500, Attempt: 2, TransportProtocol: "tcp",
			CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: a.ID, ConfigKey: "old-ver-1", Alive: false}},
			CreatedAt:     now.Add(-1 * time.Hour),
		},
	}
	if err := InsertProxyStatistics(context.Background(), stats, len(stats)); err != nil {
		t.Fatal(err)
	}
	hist, err := GetProxyStatisticsPage(a.ID, proxy.ID, dto.ProxyStatisticsQuery{Page: 1, PageSize: 20})
	if err != nil || hist.Total != 2 || hist.Counts.Alive != 1 || hist.Counts.Dead != 1 {
		t.Fatalf("multi-version history = %+v err=%v", hist, err)
	}
	hours, err := GetProxyStatisticHours(a.ID, proxy.ID, now.Add(-24*time.Hour))
	if err != nil || len(hours) != 2 {
		t.Fatalf("multi-version hourly chart = %+v err=%v", hours, err)
	}
}

func TestBulkInsertNanosecondTimestampsPreserveExportAndLatestMatchPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	a, _, firstProxy, judge := seedCheckerEvidenceTest(t, db)
	ctx := context.Background()
	a.CheckerConfig = (&domain.Workspace{
		HTTPProtocol:      true,
		HTTPSProtocol:     true,
		Timeout:           1000,
		Retries:           0,
		TransportProtocol: "tcp",
	}).DefaultCheckerSettings()
	if err := db.Model(&a).Update("checker_config", a.CheckerConfig).Error; err != nil {
		t.Fatalf("enable HTTPS checker config: %v", err)
	}
	sa, err := LoadCheckerWorkspace(ctx, a.ID)
	if err != nil {
		t.Fatalf("LoadCheckerWorkspace: %v", err)
	}
	if sa.Default.Keys[0] == "" || sa.Default.Keys[1] == "" {
		t.Fatalf("expected non-empty HTTP and HTTPS config keys, got %q / %q", sa.Default.Keys[0], sa.Default.Keys[1])
	}

	// Seed 40 proxies (80 checks across 2 protocols) to exercise the PostgreSQL
	// unnest bulk upsert path (>= 32 rows) in upsertProxyLatestStatistics.
	proxies := []domain.Proxy{firstProxy}
	for i := 1; i < 40; i++ {
		ip := fmt.Sprintf("198.51.100.%d", i)
		p := domain.Proxy{IP: ip, IPAddress: &ip, Port: 8080 + uint16(i), Country: "Germany", EstimatedType: "Datacenter"}
		if err := db.Create(&p).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&domain.ManagedProxy{WorkspaceID: a.ID, ProxyID: p.ID, State: domain.ManagedProxyStateActive}).Error; err != nil {
			t.Fatal(err)
		}
		proxies = append(proxies, p)
	}

	// First batch: 40 checks (>= 32 unnest threshold) in an earlier monthly
	// partition where EVERY timestamp has ns % 1000 >= 500 (including a
	// 999,999,999 ns second boundary). If timestamptz[] rounded instead of
	// truncated, every row in this partition would miss its latest match and
	// PartitionHasLatestStatisticReferences would return false.
	prevMonth := schema.MonthStartUTC(time.Now().UTC()).AddDate(0, -1, 0)
	if err := schema.EnsureProxyStatisticsPartitionSchema(db); err != nil {
		t.Fatalf("EnsureProxyStatisticsPartitionSchema: %v", err)
	}
	if err := schema.EnsureProxyStatisticsMonthlyPartition(db, prevMonth); err != nil {
		t.Fatalf("EnsureProxyStatisticsMonthlyPartition: %v", err)
	}
	roundUpOffsets := []int{500, 789, 999}
	prevBase := prevMonth.Add(12 * time.Hour)
	prevStats := make([]domain.ProxyStatistic, 0, len(proxies))
	for i, p := range proxies {
		var ts time.Time
		if i == 0 {
			ts = prevBase.Add(999999999 * time.Nanosecond)
		} else {
			offsetNs := roundUpOffsets[i%len(roundUpOffsets)]
			ts = prevBase.Add(time.Duration(i*10)*time.Millisecond + 123456*time.Microsecond + time.Duration(offsetNs)*time.Nanosecond)
		}
		prevStats = append(prevStats, domain.ProxyStatistic{
			ProxyID:           p.ID,
			ProtocolID:        1,
			JudgeID:           judge.ID,
			Alive:             true,
			ResponseTime:      uint16(40 + i),
			Attempt:           1,
			TransportProtocol: "tcp",
			CheckEvidence: []domain.WorkspaceCheckEvidence{
				{WorkspaceID: a.ID, ConfigKey: sa.Default.Keys[0], Alive: true},
			},
			CreatedAt: ts,
		})
	}
	if err := InsertProxyStatistics(ctx, prevStats, len(prevStats)); err != nil {
		t.Fatalf("InsertProxyStatistics(prevMonth): %v", err)
	}

	// Second batch: 40 checks for protocol 2 in the current month mixing
	// < 500 ns and >= 500 ns sub-microsecond offsets.
	curBase := time.Now().UTC().Truncate(time.Second).Add(-5 * time.Minute)
	subMicroOffsets := []int{0, 123, 499, 500, 789, 999}
	curStats := make([]domain.ProxyStatistic, 0, len(proxies))
	for i, p := range proxies {
		offsetNs := subMicroOffsets[i%len(subMicroOffsets)]
		ts := curBase.Add(time.Duration(i*10)*time.Millisecond + 123456*time.Microsecond + time.Duration(offsetNs)*time.Nanosecond)
		curStats = append(curStats, domain.ProxyStatistic{
			ProxyID:           p.ID,
			ProtocolID:        2,
			JudgeID:           judge.ID,
			Alive:             true,
			ResponseTime:      uint16(50 + i),
			Attempt:           1,
			TransportProtocol: "tcp",
			CheckEvidence: []domain.WorkspaceCheckEvidence{
				{WorkspaceID: a.ID, ConfigKey: sa.Default.Keys[1], Alive: true},
			},
			CreatedAt: ts,
		})
	}
	if err := InsertProxyStatistics(ctx, curStats, len(curStats)); err != nil {
		t.Fatalf("InsertProxyStatistics(current): %v", err)
	}
	totalStats := len(prevStats) + len(curStats)

	// Every proxy_latest_statistics row must join exact-match on (created_at, id).
	var exactMatches int64
	if err := db.Raw(`
		SELECT COUNT(*)
		FROM proxy_latest_statistics pls
		JOIN proxy_statistics ps
		  ON ps.created_at = pls.checked_at AND ps.id = pls.statistic_id
		WHERE pls.workspace_id = ?
	`, a.ID).Scan(&exactMatches).Error; err != nil {
		t.Fatal(err)
	}
	if exactMatches != int64(totalStats) {
		t.Fatalf("exact latest-to-statistics timestamp matches = %d, want %d", exactMatches, totalStats)
	}

	// Partition retention protection relies on the same exact timestamp match.
	prevPartition := fmt.Sprintf("proxy_statistics_%04d_%02d", prevMonth.Year(), int(prevMonth.Month()))
	hasRefs, err := schema.PartitionHasLatestStatisticReferences(db, prevPartition)
	if err != nil {
		t.Fatalf("PartitionHasLatestStatisticReferences(%s): %v", prevPartition, err)
	}
	if !hasRefs {
		t.Fatalf("PartitionHasLatestStatisticReferences(%s) = false, want true", prevPartition)
	}

	// Proxy export must return every proxy with all 2 latest check results.
	var exportedProxies int
	var exportedResults int
	var proxiesWithoutResults int
	err = StreamProxiesForExport(ctx, a.ID, dto.ExportSettings{}, 100, func(batch []domain.Proxy) error {
		for _, p := range batch {
			exportedProxies++
			exportedResults += len(p.Statistics)
			if len(p.Statistics) == 0 {
				proxiesWithoutResults++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamProxiesForExport: %v", err)
	}
	if exportedProxies != len(proxies) || exportedResults != totalStats || proxiesWithoutResults != 0 {
		t.Fatalf("export = %d proxies, %d results, %d missing; want %d proxies, %d results, 0 missing",
			exportedProxies, exportedResults, proxiesWithoutResults, len(proxies), totalStats)
	}
}

package database

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/platform/schema"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
)

func TestRecalculateProxyReputationsExactTop20AndParityPostgres(t *testing.T) {
	for _, partitioned := range []bool{true, false} {
		name := "partitioned"
		if !partitioned {
			name = "unpartitioned"
		}
		t.Run(name, func(t *testing.T) {
			if partitioned {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "true")
			} else {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "false")
			}
			db := setupProxyIngestionPostgresTest(t)
			if err := schema.SeedDefaults(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsurePostMigrateSchemas(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsureProxyListPerformanceSchema(db); err != nil {
				t.Fatal(err)
			}

			ws1 := domain.Workspace{Name: "WS 1"}
			ws2 := domain.Workspace{Name: "WS 2"}
			if err := db.Create(&ws1).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&ws2).Error; err != nil {
				t.Fatal(err)
			}
			judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
			if err := db.Create(&judge).Error; err != nil {
				t.Fatal(err)
			}

			var levels []domain.AnonymityLevel
			if err := db.Order("id").Find(&levels).Error; err != nil {
				t.Fatal(err)
			}
			levelIDByName := make(map[string]int, len(levels))
			for _, lvl := range levels {
				levelIDByName[strings.ToLower(lvl.Name)] = lvl.ID
			}
			eliteID := levelIDByName["elite"]
			anonID := levelIDByName["anonymous"]
			transID := levelIDByName["transparent"]

			proxies := []domain.Proxy{
				{IP: "192.0.2.10", Port: 8080, EstimatedType: "residential"}, // multi-month >20 history, 2 protocols
				{IP: "192.0.2.11", Port: 8080, EstimatedType: "isp"},         // tied created_at timestamps
				{IP: "192.0.2.12", Port: 8080, EstimatedType: "datacenter"},  // all dead, fast failures
				{IP: "192.0.2.13", Port: 8080, EstimatedType: "mobile"},      // AbuseIPDB only (no stats)
				{IP: "192.0.2.14", Port: 8080, EstimatedType: "residential"}, // AbuseIPDB + stats + multi-workspace failure streak
				{IP: "192.0.2.15", Port: 8080, EstimatedType: "residential"}, // no stats, no AbuseIPDB (should produce 0 rows)
			}
			if err := db.Create(&proxies).Error; err != nil {
				t.Fatal(err)
			}

			// Multi-workspace failure streak on proxy 4 (max of 1 and 4 = 4).
			managed := []domain.ManagedProxy{
				{WorkspaceID: ws1.ID, ProxyID: proxies[0].ID, ConsecutiveFailures: 2},
				{WorkspaceID: ws1.ID, ProxyID: proxies[4].ID, ConsecutiveFailures: 1},
				{WorkspaceID: ws2.ID, ProxyID: proxies[4].ID, ConsecutiveFailures: 4},
			}
			if err := db.Create(&managed).Error; err != nil {
				t.Fatal(err)
			}

			now := time.Now().UTC().Truncate(time.Microsecond)
			lastReported := now.Add(-3 * time.Hour)
			whitelisted := true
			abuseChecks := []domain.AbuseIPDBCheck{
				{
					ProxyID:              proxies[3].ID,
					AbuseConfidenceScore: 25,
					TotalReports:         3,
					NumDistinctUsers:     2,
					UsageType:            "ISP",
					ISP:                  `Example "Quoted" \ ISP`,
					Domain:               "example.test",
					CountryCode:          "US",
					IsWhitelisted:        nil,
					IsTor:                false,
					LastReportedAt:       nil,
					CheckedAt:            now.Add(-time.Hour),
				},
				{
					ProxyID:              proxies[4].ID,
					AbuseConfidenceScore: 10,
					TotalReports:         1,
					NumDistinctUsers:     1,
					UsageType:            "Residential",
					ISP:                  "Clean Net",
					Domain:               "clean.test",
					CountryCode:          "DE",
					IsWhitelisted:        &whitelisted,
					IsTor:                true,
					LastReportedAt:       &lastReported,
					CheckedAt:            now.Add(-30 * time.Minute),
				},
			}
			if err := db.Create(&abuseChecks).Error; err != nil {
				t.Fatal(err)
			}

			var stats []domain.ProxyStatistic
			// Proxy 0: 45 checks per protocol across 2 months (newest 20 are slow/transparent/mixed,
			// older 25 are fast/elite/alive so any leakage beyond top 20 would change every metric).
			for proto := 1; proto <= 2; proto++ {
				for i := 0; i < 45; i++ {
					ts := now.Add(-time.Duration(i*36) * time.Hour) // spans ~67 days across partitions
					if i < 20 {
						alive := i%2 == 0
						var lvl *int
						if alive {
							lvl = &transID
						}
						stats = append(stats, domain.ProxyStatistic{
							ProxyID: proxies[0].ID, JudgeID: judge.ID, ProtocolID: proto,
							LevelID: lvl, Alive: alive, ResponseTime: uint16(800 + i*20), CreatedAt: ts,
						})
					} else {
						stats = append(stats, domain.ProxyStatistic{
							ProxyID: proxies[0].ID, JudgeID: judge.ID, ProtocolID: proto,
							LevelID: &eliteID, Alive: true, ResponseTime: 40, CreatedAt: ts,
						})
					}
				}
			}

			// Proxy 1: 25 checks sharing the exact same created_at timestamp; highest 20 IDs must win.
			tiedTime := now.Add(-5 * time.Minute)
			for i := 0; i < 25; i++ {
				alive := i >= 5
				resp := uint16(2900)
				lvl := &eliteID
				if alive {
					resp = 120
					lvl = &anonID
				}
				stats = append(stats, domain.ProxyStatistic{
					ProxyID: proxies[1].ID, JudgeID: judge.ID, ProtocolID: 1,
					LevelID: lvl, Alive: alive, ResponseTime: resp, CreatedAt: tiedTime,
				})
			}

			// Proxy 2: 5 dead checks that failed within 3 ms, with NULL level_id.
			for i := 0; i < 5; i++ {
				stats = append(stats, domain.ProxyStatistic{
					ProxyID: proxies[2].ID, JudgeID: judge.ID, ProtocolID: 3,
					LevelID: nil, Alive: false, ResponseTime: 3, CreatedAt: now.Add(-time.Duration(i) * time.Minute),
				})
			}

			// Proxy 4: 25 checks on HTTP + 3 checks on HTTPS.
			for i := 0; i < 25; i++ {
				stats = append(stats, domain.ProxyStatistic{
					ProxyID: proxies[4].ID, JudgeID: judge.ID, ProtocolID: 1,
					LevelID: &anonID, Alive: i%3 != 0, ResponseTime: uint16(200 + i*10),
					CreatedAt: now.Add(-time.Duration(i*15) * time.Minute),
				})
			}
			for i := 0; i < 3; i++ {
				stats = append(stats, domain.ProxyStatistic{
					ProxyID: proxies[4].ID, JudgeID: judge.ID, ProtocolID: 2,
					LevelID: &eliteID, Alive: true, ResponseTime: 90,
					CreatedAt: now.Add(-time.Duration(i*10) * time.Minute),
				})
			}

			if err := db.CreateInBatches(&stats, 500).Error; err != nil {
				t.Fatal(err)
			}

			allIDs := make([]uint64, 0, len(proxies)+3)
			for i := len(proxies) - 1; i >= 0; i-- {
				allIDs = append(allIDs, proxies[i].ID)
			}
			allIDs = append(allIDs, proxies[0].ID, 0, 9999999)

			// 1. Verify cold PostgreSQL path matches generic path bit-for-bit.
			deduped := dedupeAndSortProxyIDs(allIDs)
			fixedNow := now.Add(time.Minute)
			assertPostgresGenericParity(t, db, deduped, nil, fixedNow)

			// Execute cold RecalculateProxyReputations (populates proxy_reputations + proxy_reputation_windows).
			if err := RecalculateProxyReputations(context.Background(), allIDs); err != nil {
				t.Fatalf("cold RecalculateProxyReputations: %v", err)
			}

			var stored []domain.ProxyReputation
			if err := db.Order("proxy_id, kind").Find(&stored).Error; err != nil {
				t.Fatal(err)
			}
			byKey := make(map[string]domain.ProxyReputation, len(stored))
			for _, row := range stored {
				byKey[fmt.Sprintf("%d:%s", row.ProxyID, row.Kind)] = row
			}

			// Proxy 0: older elite checks (#21..#45) must not leak.
			p0HTTP := decodeReputationSignals(byKey[fmt.Sprintf("%d:http", proxies[0].ID)].Signals)
			if p0HTTP["sample_checks"] != float64(20) || p0HTTP["sample_successes"] != float64(10) || p0HTTP["anonymity"] != "transparent" {
				t.Fatalf("proxy 0 http leaked checks beyond top 20: %+v", p0HTTP)
			}
			// Its 10 successful checks took 800, 840, ... 1160 ms. The failed ones must not count.
			if p0HTTP["latency_median_ms"] != float64(980) {
				t.Fatalf("latency_median_ms = %v, want 980: %+v", p0HTTP["latency_median_ms"], p0HTTP)
			}
			if score, _ := p0HTTP["latency_score"].(float64); score <= 0 || score >= 1 {
				t.Fatalf("latency_score = %v, want a partial score: %+v", p0HTTP["latency_score"], p0HTTP)
			}

			// Verify proxy_reputation_windows still captured the real response times.
			var p0Window domain.ProxyReputationWindow
			if err := db.First(&p0Window, "proxy_id = ?", proxies[0].ID).Error; err != nil {
				t.Fatalf("expected proxy_reputation_windows row for proxy 0: %v", err)
			}
			decodedWin, ok := decodeReputationWindowSamples(p0Window.Samples)
			if !ok || len(decodedWin) != 2 || len(decodedWin[0].Samples) != 20 || decodedWin[0].Samples[0].ResponseMS != 800 {
				t.Fatalf("expected captured response_time=800 in rolling window, got ok=%v win=%+v", ok, decodedWin)
			}

			// Proxy 1: tie-breaker must keep the 20 highest IDs (all alive, anonymous).
			p1HTTP := decodeReputationSignals(byKey[fmt.Sprintf("%d:http", proxies[1].ID)].Signals)
			if p1HTTP["sample_checks"] != float64(20) || p1HTTP["sample_successes"] != float64(20) || p1HTTP["anonymity"] != "anonymous" {
				t.Fatalf("proxy 1 tie-break failed: %+v", p1HTTP)
			}

			// Proxy 2: all dead -> omit recency_minutes, and failing fast earns no latency score.
			p2Socks := decodeReputationSignals(byKey[fmt.Sprintf("%d:socks4", proxies[2].ID)].Signals)
			if _, ok := p2Socks["recency_minutes"]; ok {
				t.Fatalf("expected recency_minutes omitted for all-dead proxy: %+v", p2Socks)
			}
			if _, ok := p2Socks["latency_median_ms"]; ok || p2Socks["latency_score"] != float64(0) {
				t.Fatalf("expected no latency score for all-dead proxy: %+v", p2Socks)
			}

			// Proxy 3: AbuseIPDB-only -> only overall row, score = 75, no rolling window needed.
			p3Overall, ok := byKey[fmt.Sprintf("%d:overall", proxies[3].ID)]
			if !ok || p3Overall.Score != 75 || p3Overall.Label != "neutral" {
				t.Fatalf("unexpected AbuseIPDB-only reputation: %+v", p3Overall)
			}
			p3Signals := decodeReputationSignals(p3Overall.Signals)
			abuseSig, _ := p3Signals["abuseipdb"].(map[string]any)
			if abuseSig["isp"] != `Example "Quoted" \ ISP` {
				t.Fatalf("escaped ISP corrupted in upsert: %+v", abuseSig)
			}

			// Proxy 4: max failure streak across workspaces = 4.
			p4HTTP := decodeReputationSignals(byKey[fmt.Sprintf("%d:http", proxies[4].ID)].Signals)
			if p4HTTP["failure_streak"] != float64(4) {
				t.Fatalf("proxy 4 failure_streak = %v, want 4", p4HTTP["failure_streak"])
			}

			// Proxy 5: no stats and no AbuseIPDB -> 0 rows.
			if _, exists := byKey[fmt.Sprintf("%d:overall", proxies[5].ID)]; exists {
				t.Fatalf("expected no reputation row for proxy 5")
			}

			// 2. Warm incremental update: insert 1 newer check on HTTP + 1 brand-new protocol (SOCKS5) on Proxy 0.
			newStats := []domain.ProxyStatistic{
				{ProxyID: proxies[0].ID, JudgeID: judge.ID, ProtocolID: 1, LevelID: &eliteID, Alive: true, ResponseTime: 60, CreatedAt: now.Add(2 * time.Minute)},
				{ProxyID: proxies[0].ID, JudgeID: judge.ID, ProtocolID: 4, LevelID: &eliteID, Alive: true, ResponseTime: 70, CreatedAt: now.Add(2 * time.Minute)},
			}
			if err := db.Create(&newStats).Error; err != nil {
				t.Fatal(err)
			}

			assertPostgresGenericParity(t, db, deduped, nil, now.Add(3*time.Minute))
			if err := RecalculateProxyReputations(context.Background(), allIDs); err != nil {
				t.Fatalf("warm RecalculateProxyReputations: %v", err)
			}

			var updated []domain.ProxyReputation
			if err := db.Order("proxy_id, kind").Find(&updated).Error; err != nil {
				t.Fatal(err)
			}
			if len(updated) != len(stored)+1 {
				t.Fatalf("updated row count = %d, want %d", len(updated), len(stored)+1)
			}
			for _, row := range updated {
				key := fmt.Sprintf("%d:%s", row.ProxyID, row.Kind)
				if _, existed := byKey[key]; !existed && key != fmt.Sprintf("%d:socks5", proxies[0].ID) {
					t.Fatalf("unexpected new row %s after update", key)
				}
				if row.ProxyID == proxies[0].ID && row.Kind == "http" {
					sig := decodeReputationSignals(row.Signals)
					if sig["anonymity"] != "elite" || sig["sample_checks"] != float64(20) {
						t.Fatalf("warm update did not reflect newest check: %+v", sig)
					}
				}
			}

			// 3. Delayed out-of-order check arriving via InsertProxyStatistics:
			// Insert a delayed elite alive check on Proxy 0 HTTPS with created_at OLDER
			// than Proxy 0's watermark (now+2m) and verify Claim + RecalculateProxyReputationsForRefreshes
			// rewinds the incremental scan using MinCreatedAt and matches full recomputation.
			delayedAt := now.Add(-1 * time.Hour)
			delayedStat := []domain.ProxyStatistic{
				{
					ProxyID:           proxies[0].ID,
					JudgeID:           judge.ID,
					ProtocolID:        2, // https (previously all transparent in top 20)
					LevelID:           &eliteID,
					Alive:             true,
					ResponseTime:      55,
					TransportProtocol: "tcp",
					CreatedAt:         delayedAt,
				},
			}
			if err := InsertProxyStatistics(context.Background(), delayedStat, 100); err != nil {
				t.Fatalf("InsertProxyStatistics delayed check: %v", err)
			}
			jobs, err := ClaimProxyReputationRefreshes(context.Background(), 10, time.Minute)
			if err != nil || len(jobs) != 1 || jobs[0].ProxyID != proxies[0].ID {
				t.Fatalf("unexpected claimed delayed job: jobs=%+v err=%v", jobs, err)
			}
			if jobs[0].MinCreatedAt == nil || !jobs[0].MinCreatedAt.UTC().Equal(delayedAt) {
				t.Fatalf("expected MinCreatedAt=%v, got %+v", delayedAt, jobs[0].MinCreatedAt)
			}
			assertPostgresGenericParity(t, db, []uint64{proxies[0].ID}, map[uint64]time.Time{proxies[0].ID: delayedAt}, now.Add(4*time.Minute))
			if err := RecalculateProxyReputationsForRefreshes(context.Background(), jobs); err != nil {
				t.Fatalf("RecalculateProxyReputationsForRefreshes: %v", err)
			}
			if err := CompleteProxyReputationRefreshes(context.Background(), jobs, true); err != nil {
				t.Fatalf("CompleteProxyReputationRefreshes: %v", err)
			}
			var p0HTTPS domain.ProxyReputation
			if err := db.First(&p0HTTPS, "proxy_id = ? AND kind = 'https'", proxies[0].ID).Error; err != nil {
				t.Fatal(err)
			}
			p0HTTPSSig := decodeReputationSignals(p0HTTPS.Signals)
			if p0HTTPSSig["anonymity"] != "elite" {
				t.Fatalf("delayed out-of-order check was missed by incremental rewind: %+v", p0HTTPSSig)
			}
		})
	}
}

// Results arriving late in one bulk ingest (32 or more routes take the unnest
// queue path) must rewind every route's rolling window, not only small batches.
func TestBulkDelayedChecksRewindReputationWindowsPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	if err := schema.SeedDefaults(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsurePostMigrateSchemas(db); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
	if err := db.Create(&judge).Error; err != nil {
		t.Fatal(err)
	}
	var elite, transparent domain.AnonymityLevel
	if err := db.First(&elite, "LOWER(name) = 'elite'").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.First(&transparent, "LOWER(name) = 'transparent'").Error; err != nil {
		t.Fatal(err)
	}

	const routes = 40
	proxies := make([]domain.Proxy, routes)
	ids := make([]uint64, routes)
	for i := range proxies {
		proxies[i] = domain.Proxy{IP: fmt.Sprintf("192.0.2.%d", i+1), Port: 8080, EstimatedType: "residential"}
	}
	if err := db.Create(&proxies).Error; err != nil {
		t.Fatal(err)
	}
	for i := range proxies {
		ids[i] = proxies[i].ID
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	ingest := func(at time.Time, level int, alive bool) {
		t.Helper()
		stats := make([]domain.ProxyStatistic, routes)
		for i, id := range ids {
			stats[i] = domain.ProxyStatistic{
				ProxyID: id, JudgeID: judge.ID, ProtocolID: 1, LevelID: &level, Alive: alive, ResponseTime: 100,
				TransportProtocol: "tcp",
				// A sub-microsecond remainder must not move the stored minimum.
				CreatedAt: at.Add(time.Duration(i)*time.Second + 789*time.Nanosecond),
			}
		}
		if err := InsertProxyStatistics(ctx, stats, 100); err != nil {
			t.Fatal(err)
		}
	}
	refresh := func(wantMin time.Time) {
		t.Helper()
		jobs, err := ClaimProxyReputationRefreshes(ctx, routes*2, time.Minute)
		if err != nil || len(jobs) != routes {
			t.Fatalf("claimed %d jobs, want %d: %v", len(jobs), routes, err)
		}
		minByProxy := make(map[uint64]time.Time, routes)
		for _, job := range jobs {
			if job.MinCreatedAt == nil {
				t.Fatalf("proxy %d lost min_created_at in the bulk queue path", job.ProxyID)
			}
			minByProxy[job.ProxyID] = job.MinCreatedAt.UTC()
		}
		for i, id := range ids {
			if want := wantMin.Add(time.Duration(i) * time.Second); !minByProxy[id].Equal(want) {
				t.Fatalf("proxy %d min_created_at = %v, want %v", id, minByProxy[id], want)
			}
		}
		assertPostgresGenericParity(t, db, dedupeAndSortProxyIDs(ids), minByProxy, now.Add(time.Hour))
		if err := RecalculateProxyReputationsForRefreshes(ctx, jobs); err != nil {
			t.Fatal(err)
		}
		if err := CompleteProxyReputationRefreshes(ctx, jobs, true); err != nil {
			t.Fatal(err)
		}
	}
	assertStored := func(wantChecks float64, wantAnonymity string) {
		t.Helper()
		var rows []domain.ProxyReputation
		if err := db.Where("kind = 'http'").Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		if len(rows) != routes {
			t.Fatalf("stored %d http reputations, want %d", len(rows), routes)
		}
		for _, row := range rows {
			signals, err := domain.DecodeReputationSignals(row.Signals)
			if err != nil {
				t.Fatalf("proxy %d stored undecodable signals: %v", row.ProxyID, err)
			}
			if signals["sample_checks"] != wantChecks || signals["anonymity"] != wantAnonymity {
				t.Fatalf("proxy %d signals = %+v, want %v checks and %s", row.ProxyID, signals, wantChecks, wantAnonymity)
			}
			reencoded, err := domain.EncodeReputationSignals(signals)
			if err != nil || !reflect.DeepEqual(reencoded, row.Signals) {
				t.Fatalf("proxy %d signals are not stored in the compact encoding: %x", row.ProxyID, row.Signals)
			}
		}
	}

	ingest(now, transparent.ID, true)
	refresh(now)
	assertStored(1, "transparent")

	// A late batch must win over the newer ones queued before and after it.
	late := now.Add(-2 * time.Hour)
	ingest(now.Add(10*time.Minute), transparent.ID, true)
	ingest(late, elite.ID, true)
	ingest(now.Add(15*time.Minute), transparent.ID, true)
	refresh(late)
	assertStored(4, "elite")

	// A request without a known time must not erase the pending minimum.
	later := now.Add(20 * time.Minute)
	ingest(later, transparent.ID, true)
	if err := queueProxyReputationRefresh(db, ids); err != nil {
		t.Fatal(err)
	}
	refresh(later)
	assertStored(5, "elite")
}

func assertPostgresGenericParity(t *testing.T, db *gorm.DB, dedupedIDs []uint64, minCreatedByProxy map[uint64]time.Time, fixedNow time.Time) {
	t.Helper()
	pgInputs, err := loadProxyReputationInputsPostgres(db, dedupedIDs, minCreatedByProxy, fixedNow)
	if err != nil {
		t.Fatalf("loadProxyReputationInputsPostgres: %v", err)
	}
	genericInputs, err := loadProxyReputationInputsGeneric(db, dedupedIDs)
	if err != nil {
		t.Fatalf("loadProxyReputationInputsGeneric: %v", err)
	}
	pgReps := buildReputationsFromInputs(pgInputs, fixedNow)
	genericReps := buildReputationsFromInputs(genericInputs, fixedNow)
	if len(pgReps) != len(genericReps) {
		t.Fatalf("reputation count mismatch: pg=%d generic=%d", len(pgReps), len(genericReps))
	}
	for i := range pgReps {
		a, b := pgReps[i], genericReps[i]
		if a.ProxyID != b.ProxyID || a.Kind != b.Kind || a.Label != b.Label || math.Abs(float64(a.Score-b.Score)) > 1e-5 {
			t.Fatalf("row %d mismatch:\npg:      %+v\ngeneric: %+v", i, a, b)
		}
		sigA, err := domain.DecodeReputationSignals(a.Signals)
		if err != nil {
			t.Fatalf("decode pg signals: %v", err)
		}
		sigB, err := domain.DecodeReputationSignals(b.Signals)
		if err != nil {
			t.Fatalf("decode generic signals: %v", err)
		}
		if !reflect.DeepEqual(sigA, sigB) {
			t.Fatalf("signals mismatch for proxy=%d kind=%s:\npg:      %+v\ngeneric: %+v", a.ProxyID, a.Kind, sigA, sigB)
		}
	}
}

func TestReputationRefreshUsesExistingIndexWithoutExtraStatisticsIndexPostgres(t *testing.T) {
	for _, partitioned := range []bool{true, false} {
		name := "partitioned"
		if !partitioned {
			name = "unpartitioned"
		}
		t.Run(name, func(t *testing.T) {
			if partitioned {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "true")
			} else {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "false")
			}
			db := setupProxyIngestionPostgresTest(t)
			if err := schema.SeedDefaults(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsurePostMigrateSchemas(db); err != nil {
				t.Fatal(err)
			}

			// Verify NO extra protocol composite index was added on proxy_statistics.
			var extraIndexCount int64
			if err := db.Raw(`
				SELECT COUNT(*)
				FROM pg_class c
				JOIN pg_namespace n ON n.oid = c.relnamespace
				WHERE n.nspname = current_schema()
				  AND c.relname = 'idx_proxy_statistics_proxy_protocol_created_id'
			`).Scan(&extraIndexCount).Error; err != nil {
				t.Fatal(err)
			}
			if extraIndexCount != 0 {
				t.Fatalf("expected no extra index on proxy_statistics, found %d", extraIndexCount)
			}

			// Verify unused proxy_reputations trigram indexes are absent.
			var deadTrgmCount int64
			if err := db.Raw(`
				SELECT COUNT(*)
				FROM pg_class c
				JOIN pg_namespace n ON n.oid = c.relnamespace
				WHERE n.nspname = current_schema()
				  AND c.relname IN ('idx_proxy_reputations_kind_search_trgm', 'idx_proxy_reputations_label_search_trgm')
			`).Scan(&deadTrgmCount).Error; err != nil {
				t.Fatal(err)
			}
			if deadTrgmCount != 0 {
				t.Fatalf("expected unused proxy_reputations trigram indexes to be absent, found %d", deadTrgmCount)
			}

			judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
			if err := db.Create(&judge).Error; err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Microsecond)
			if err := db.Exec(`INSERT INTO proxies (id, host, ip_address, port, country, estimated_type, hash)
				SELECT n, '192.0.2.' || (1 + (n % 250)), ('192.0.2.' || (1 + (n % 250)))::inet, 8080, 'US', 'residential', decode(md5(n::text), 'hex')
				FROM generate_series(1, 200) n`).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec(`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
				SELECT (c % 4 <> 0), 0, 100 + c, NULL::integer, 'tcp', 1000, 0, proto, 1, p, ?, ?::timestamptz - ((c - 1) * interval '12 hours')
				FROM generate_series(1, 200) p
				CROSS JOIN generate_series(1, 2) proto
				CROSS JOIN generate_series(1, 150) c`, judge.ID, now).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec("VACUUM ANALYZE").Error; err != nil {
				if err := testdb.AnalyzeSchema(db); err != nil {
					t.Fatal(err)
				}
			}

			batchIDs := make([]uint64, 50)
			for i := range batchIDs {
				batchIDs[i] = uint64(i + 1)
			}
			// Cold bootstrap populates proxy_reputation_windows.
			if err := RecalculateProxyReputations(context.Background(), batchIDs); err != nil {
				t.Fatal(err)
			}
			var winCount int64
			if err := db.Model(&domain.ProxyReputationWindow{}).Where("proxy_id IN ?", batchIDs).Count(&winCount).Error; err != nil || winCount != int64(len(batchIDs)) {
				t.Fatalf("proxy_reputation_windows count=%d want=%d err=%v", winCount, len(batchIDs), err)
			}

			// Insert 1 fresh check per proxy in the current month and inspect the warm delta EXPLAIN plan.
			freshAt := now.Add(5 * time.Minute)
			if err := db.Exec(`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
				SELECT TRUE, 0, 95, NULL::integer, 'tcp', 1000, 0, 1, 1, p, ?, ?
				FROM generate_series(1, 50) p`, judge.ID, freshAt).Error; err != nil {
				t.Fatal(err)
			}

			var windows []domain.ProxyReputationWindow
			if err := db.Where("proxy_id IN ?", batchIDs).Order("proxy_id").Find(&windows).Error; err != nil {
				t.Fatal(err)
			}
			reqs := make([]warmReputationRequest, len(windows))
			minSince := windows[0].WatermarkCreatedAt.UTC()
			for i, w := range windows {
				ts := w.WatermarkCreatedAt.UTC().Truncate(time.Microsecond)
				if ts.Before(minSince) {
					minSince = ts
				}
				reqs[i] = warmReputationRequest{ProxyID: w.ProxyID, SinceAt: ts, SinceID: w.WatermarkStatID}
			}

			planJSON, err := explainWarmReputationDeltaPlanPostgres(db, reqs, minSince)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(planJSON, `"Index Scan"`) {
				t.Fatalf("expected Index Scan on existing idx_proxy_statistics_proxy_created_id:\n%s", planJSON)
			}
			if planHasNonEmptySeqScanOnRelationPrefix(t, planJSON, "proxy_statistics") {
				t.Fatalf("warm incremental plan performed a Seq Scan on a populated proxy_statistics relation:\n%s", planJSON)
			}
			if partitioned {
				prevMonth := schema.MonthStartUTC(now).AddDate(0, -1, 0)
				prevPart := fmt.Sprintf("proxy_statistics_%04d_%02d", prevMonth.Year(), int(prevMonth.Month()))
				if strings.Contains(planJSON, prevPart) {
					t.Fatalf("expected older partition %s to be pruned from warm incremental plan:\n%s", prevPart, planJSON)
				}
			}
		})
	}
}

func TestUpsertProxyReputationsMissingUniqueIndexFallbackPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	_, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	stat := domain.ProxyStatistic{
		ProxyID: proxy.ID, JudgeID: judge.ID, ProtocolID: 1,
		Alive: true, ResponseTime: 100, CreatedAt: time.Now().UTC(),
	}
	if err := db.Create(&stat).Error; err != nil {
		t.Fatal(err)
	}

	// Case 1: Unique index dropped, no duplicates -> 42P10 triggers EnsureProxyReputationIndex and retries cleanly.
	if err := db.Exec(`ALTER TABLE proxy_reputations DROP CONSTRAINT proxy_reputations_pkey`).Error; err != nil {
		t.Fatal(err)
	}
	if err := RecalculateProxyReputations(context.Background(), []uint64{proxy.ID}); err != nil {
		t.Fatalf("expected recovery after missing unique index: %v", err)
	}
	hasIndex, err := schema.HasProxyReputationIndex(db)
	if err != nil || !hasIndex {
		t.Fatalf("expected unique index to be recreated: hasIndex=%v err=%v", hasIndex, err)
	}

	// Case 2: Unique index dropped AND duplicate rows exist -> EnsureProxyReputationIndex fails,
	// so upsertProxyReputations falls back to advisory-locked constraintless upsert.
	if err := db.Exec(`DROP INDEX IF EXISTS idx_proxy_reputation_proxy_kind`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_reputations (proxy_id, kind, score, label, signals, calculated_at)
		SELECT proxy_id, kind, score, label, signals, calculated_at FROM proxy_reputations WHERE proxy_id = ?`, proxy.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := RecalculateProxyReputations(context.Background(), []uint64{proxy.ID}); err != nil {
		t.Fatalf("expected constraintless fallback to succeed with duplicates: %v", err)
	}
}

func TestRecalculateProxyReputationsPrunesExpiredWindowChecksPostgres(t *testing.T) {
	for _, partitioned := range []bool{true, false} {
		name := "partitioned"
		if !partitioned {
			name = "unpartitioned"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("PROXY_STATISTICS_RETENTION_DAYS", "30")
			if partitioned {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "true")
			} else {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "false")
			}
			db := setupProxyIngestionPostgresTest(t)
			if err := schema.SeedDefaults(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsurePostMigrateSchemas(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsureProxyListPerformanceSchema(db); err != nil {
				t.Fatal(err)
			}

			ws1 := domain.Workspace{Name: "Retention WS 1"}
			ws2 := domain.Workspace{Name: "Retention WS 2"}
			if err := db.Create(&ws1).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&ws2).Error; err != nil {
				t.Fatal(err)
			}
			judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
			if err := db.Create(&judge).Error; err != nil {
				t.Fatal(err)
			}

			var levels []domain.AnonymityLevel
			if err := db.Order("id").Find(&levels).Error; err != nil {
				t.Fatal(err)
			}
			var eliteID int
			for _, lvl := range levels {
				if strings.EqualFold(lvl.Name, "elite") {
					eliteID = lvl.ID
				}
			}

			proxies := []domain.Proxy{
				{IP: "198.51.100.1", Port: 8080, EstimatedType: "datacenter"}, // same protocol: 20 alive 40d ago -> 5 failed today
				{IP: "198.51.100.2", Port: 8080, EstimatedType: "datacenter"}, // same protocol, ws1 keeps old latest, ws2 fails 5 today
				{IP: "198.51.100.3", Port: 8080, EstimatedType: "datacenter"}, // dormant HTTP 40d ago + active failed HTTPS today
				{IP: "198.51.100.4", Port: 8080, EstimatedType: "datacenter"}, // obsolete HTTP latest pruned + AbuseIPDB present
			}
			if err := db.Create(&proxies).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.AbuseIPDBCheck{
				ProxyID:              proxies[3].ID,
				AbuseConfidenceScore: 20,
				CheckedAt:            time.Now().UTC(),
			}).Error; err != nil {
				t.Fatal(err)
			}

			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Microsecond)
			oldBase := now.Add(-40 * 24 * time.Hour)
			recentBase := now.Add(-10 * time.Minute)
			retentionCutoff := now.Add(-30 * 24 * time.Hour)

			// Seed 20 old alive HTTP checks (40 days ago) for proxies[0..2] and 10 for proxies[3].
			var oldStats []domain.ProxyStatistic
			for i := 0; i < 20; i++ {
				ts := oldBase.Add(time.Duration(i) * time.Minute)
				oldStats = append(oldStats,
					domain.ProxyStatistic{
						ProxyID: proxies[0].ID, JudgeID: judge.ID, ProtocolID: 1,
						LevelID: &eliteID, Alive: true, ResponseTime: 100, TransportProtocol: "tcp",
						CreatedAt: ts,
					},
					domain.ProxyStatistic{
						ProxyID: proxies[1].ID, JudgeID: judge.ID, ProtocolID: 1,
						LevelID: &eliteID, Alive: true, ResponseTime: 100, TransportProtocol: "tcp",
						CreatedAt:     ts,
						CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: ws1.ID, ConfigKey: "ws1-http", Alive: true}},
					},
					domain.ProxyStatistic{
						ProxyID: proxies[2].ID, JudgeID: judge.ID, ProtocolID: 1,
						LevelID: &eliteID, Alive: true, ResponseTime: 100, TransportProtocol: "tcp",
						CreatedAt: ts,
					},
				)
				if i < 10 {
					oldStats = append(oldStats, domain.ProxyStatistic{
						ProxyID: proxies[3].ID, JudgeID: judge.ID, ProtocolID: 1,
						LevelID: &eliteID, Alive: true, ResponseTime: 100, TransportProtocol: "tcp",
						CreatedAt: ts,
					})
				}
			}
			if err := InsertProxyStatistics(ctx, oldStats, 200); err != nil {
				t.Fatalf("InsertProxyStatistics old batch: %v", err)
			}

			allIDs := []uint64{proxies[0].ID, proxies[1].ID, proxies[2].ID, proxies[3].ID}

			// Populate warm rolling windows while retention is disabled (simulating windows
			// built 40 days ago before the checks crossed the 30-day retention boundary).
			t.Setenv("PROXY_STATISTICS_RETENTION_DAYS", "0")
			if err := RecalculateProxyReputations(ctx, allIDs); err != nil {
				t.Fatalf("initial warm window build: %v", err)
			}
			// Re-enable 30-day retention now that the windows contain 40-day-old samples.
			t.Setenv("PROXY_STATISTICS_RETENTION_DAYS", "30")

			// Verify windows hold the full pre-expiry sample counts before cleanup.
			var p2WinBefore domain.ProxyReputationWindow
			if err := db.First(&p2WinBefore, "proxy_id = ?", proxies[2].ID).Error; err != nil {
				t.Fatal(err)
			}
			p2DecodedBefore, ok := decodeReputationWindowSamples(p2WinBefore.Samples)
			if !ok || len(p2DecodedBefore) != 1 || len(p2DecodedBefore[0].Samples) != 20 {
				t.Fatalf("expected 20 cached old samples before expiry, got ok=%v win=%+v", ok, p2DecodedBefore)
			}
			keptDormantHTTPStatID := p2DecodedBefore[0].Samples[0].StatID

			// Simulate obsolete evidence pruning on proxies[3].
			if err := db.Where("proxy_id = ?", proxies[3].ID).Delete(&domain.ProxyLatestStatistic{}).Error; err != nil {
				t.Fatal(err)
			}

			// Run history retention cleanup: deletes 19 old rows for proxies[0..2] (keeping
			// each latest referenced row) and all 10 old rows for proxies[3].
			deleted, err := DeleteOldProxyStatistics(ctx, retentionCutoff, 1000)
			if err != nil {
				t.Fatalf("DeleteOldProxyStatistics: %v", err)
			}
			if deleted != 19*3+10 {
				t.Fatalf("deleted = %d, want %d", deleted, 19*3+10)
			}

			// Insert 5 recent failed checks for proxies[0..2]:
			// - proxies[0]: same HTTP protocol (updates proxy_latest_statistics to newest failed check)
			// - proxies[1]: same HTTP protocol for ws2 (ws1's proxy_latest_statistics still pins old #20)
			// - proxies[2]: HTTPS protocol (HTTP remains dormant with its single kept latest check)
			var recentStats []domain.ProxyStatistic
			for i := 0; i < 5; i++ {
				ts := recentBase.Add(time.Duration(i) * time.Minute)
				recentStats = append(recentStats,
					domain.ProxyStatistic{
						ProxyID: proxies[0].ID, JudgeID: judge.ID, ProtocolID: 1,
						Alive: false, ResponseTime: 0, TransportProtocol: "tcp",
						CreatedAt: ts,
					},
					domain.ProxyStatistic{
						ProxyID: proxies[1].ID, JudgeID: judge.ID, ProtocolID: 1,
						Alive: false, ResponseTime: 0, TransportProtocol: "tcp",
						CreatedAt:     ts,
						CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: ws2.ID, ConfigKey: "ws2-http", Alive: false}},
					},
					domain.ProxyStatistic{
						ProxyID: proxies[2].ID, JudgeID: judge.ID, ProtocolID: 2,
						Alive: false, ResponseTime: 0, TransportProtocol: "tcp",
						CreatedAt: ts,
					},
				)
			}
			if err := InsertProxyStatistics(ctx, recentStats, 200); err != nil {
				t.Fatalf("InsertProxyStatistics recent batch: %v", err)
			}

			if err := RecalculateProxyReputations(ctx, allIDs); err != nil {
				t.Fatalf("warm RecalculateProxyReputations after expiry: %v", err)
			}

			var stored []domain.ProxyReputation
			if err := db.Where("proxy_id IN ?", allIDs).Order("proxy_id, kind").Find(&stored).Error; err != nil {
				t.Fatal(err)
			}
			byKey := make(map[string]domain.ProxyReputation, len(stored))
			for _, row := range stored {
				byKey[fmt.Sprintf("%d:%s", row.ProxyID, row.Kind)] = row
			}

			// Proxy 0: latest moved to newest failed HTTP check, so all 20 old checks are expired
			// and ignored (5 failed checks, poor — never 20 checks / neutral).
			p0Overall := byKey[fmt.Sprintf("%d:overall", proxies[0].ID)]
			p0Combined := decodeReputationSignals(p0Overall.Signals)["combined"].(map[string]any)
			if p0Combined["sample_checks"] != float64(5) || p0Combined["sample_successes"] != float64(0) || p0Overall.Label != "poor" {
				t.Fatalf("proxy 0 counted expired checks: score=%.2f label=%s combined=%+v", p0Overall.Score, p0Overall.Label, p0Combined)
			}

			// Proxy 1: ws1's latest still pins 1 old check + ws2 has 5 recent failures -> 6 checks, poor.
			p1Overall := byKey[fmt.Sprintf("%d:overall", proxies[1].ID)]
			p1Combined := decodeReputationSignals(p1Overall.Signals)["combined"].(map[string]any)
			if p1Combined["sample_checks"] != float64(6) || p1Combined["sample_successes"] != float64(1) || p1Overall.Label != "poor" {
				t.Fatalf("proxy 1 unexpected score after expiry: score=%.2f label=%s combined=%+v", p1Overall.Score, p1Overall.Label, p1Combined)
			}

			// Proxy 2: dormant HTTP keeps only the 1 latest check cleanup preserves + 5 recent HTTPS failures -> 6 checks, poor.
			p2Overall := byKey[fmt.Sprintf("%d:overall", proxies[2].ID)]
			p2Combined := decodeReputationSignals(p2Overall.Signals)["combined"].(map[string]any)
			if p2Combined["sample_checks"] != float64(6) || p2Combined["sample_successes"] != float64(1) || p2Overall.Label != "poor" {
				t.Fatalf("proxy 2 dormant protocol counted expired checks: score=%.2f label=%s combined=%+v", p2Overall.Score, p2Overall.Label, p2Combined)
			}
			p2HTTP := decodeReputationSignals(byKey[fmt.Sprintf("%d:http", proxies[2].ID)].Signals)
			if p2HTTP["sample_checks"] != float64(1) || p2HTTP["sample_successes"] != float64(1) {
				t.Fatalf("proxy 2 dormant HTTP should keep exactly 1 retained check: %+v", p2HTTP)
			}

			// Verify pruned rolling windows were persisted cleanly without regressing watermarks.
			var p2WinAfter domain.ProxyReputationWindow
			if err := db.First(&p2WinAfter, "proxy_id = ?", proxies[2].ID).Error; err != nil {
				t.Fatal(err)
			}
			p2DecodedAfter, ok := decodeReputationWindowSamples(p2WinAfter.Samples)
			if !ok || len(p2DecodedAfter) != 2 ||
				p2DecodedAfter[0].ProtocolID != 1 || len(p2DecodedAfter[0].Samples) != 1 || p2DecodedAfter[0].Samples[0].StatID != keptDormantHTTPStatID ||
				p2DecodedAfter[1].ProtocolID != 2 || len(p2DecodedAfter[1].Samples) != 5 {
				t.Fatalf("unexpected persisted pruned window for proxy 2: ok=%v win=%+v", ok, p2DecodedAfter)
			}

			// Proxy 3: obsolete protocol pruned completely; overall falls back to AbuseIPDB alone (score=80),
			// while proxy_reputation_windows keeps its watermark with an empty sample list.
			p3Overall := byKey[fmt.Sprintf("%d:overall", proxies[3].ID)]
			p3Combined := decodeReputationSignals(p3Overall.Signals)["combined"].(map[string]any)
			if p3Combined["sample_checks"] != float64(0) || p3Overall.Score != 80 {
				t.Fatalf("proxy 3 did not drop expired unreferenced protocol: score=%.2f combined=%+v", p3Overall.Score, p3Combined)
			}
			var p3WinAfter domain.ProxyReputationWindow
			if err := db.First(&p3WinAfter, "proxy_id = ?", proxies[3].ID).Error; err != nil {
				t.Fatal(err)
			}
			p3DecodedAfter, ok := decodeReputationWindowSamples(p3WinAfter.Samples)
			if !ok || len(p3DecodedAfter) != 0 || p3WinAfter.WatermarkStatID == 0 {
				t.Fatalf("expected empty samples with preserved watermark for proxy 3: ok=%v win=%+v watermark=%d", ok, p3DecodedAfter, p3WinAfter.WatermarkStatID)
			}

			// Subsequent cleanup sweeps proxy 0's now-unreferenced old #20 row; after that,
			// Postgres incremental windows match full proxy_statistics recomputation bit-for-bit
			// for all 4 proxies.
			deletedSecond, err := DeleteOldProxyStatistics(ctx, retentionCutoff, 1000)
			if err != nil {
				t.Fatalf("second DeleteOldProxyStatistics: %v", err)
			}
			if deletedSecond != 1 {
				t.Fatalf("second cleanup deleted = %d, want 1", deletedSecond)
			}
			assertPostgresGenericParity(t, db, dedupeAndSortProxyIDs(allIDs), nil, now.Add(time.Minute))

			// A repeat warm refresh with no new checks must NOT mark proxy 2's already-pruned
			// window dirty just because its single retained dormant check is >30 days old.
			repeatInputs, err := loadProxyReputationInputsPostgres(db, []uint64{proxies[2].ID}, nil, now.Add(2*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if len(repeatInputs) != 1 || repeatInputs[0].WindowDirty {
				t.Fatalf("expected unchanged pruned window to remain clean, got %+v", repeatInputs)
			}

			// Verify retained-latest lookup uses idx_proxy_latest_statistics_statistic_id when the table is populated.
			if err := db.Exec(`INSERT INTO proxies (id, host, ip_address, port, country, estimated_type, hash)
				SELECT 1000 + n, '198.51.101.' || (1 + (n % 250)), ('198.51.101.' || (1 + (n % 250)))::inet, 8080, 'US', 'datacenter', decode(md5((1000 + n)::text), 'hex')
				FROM generate_series(1, 500) n`).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec(`INSERT INTO proxy_latest_statistics (workspace_id, config_id, transport_protocol, proxy_id, protocol_id, alive, statistic_id, response_time, attempt, judge_id, checked_at)
				SELECT 0, 0, 'tcp', 1000 + n, 1, TRUE, 100000 + n, 100, 0, ?, ?
				FROM generate_series(1, 500) n`, judge.ID, now).Error; err != nil {
				t.Fatal(err)
			}
			if err := testdb.AnalyzeSchema(db); err != nil {
				t.Fatal(err)
			}
			var retainedPlan string
			if err := db.Raw(`EXPLAIN (ANALYZE, FORMAT JSON)
				SELECT DISTINCT statistic_id
				FROM proxy_latest_statistics
				WHERE statistic_id = ANY(CAST(? AS bigint[]))`, pg.UintArrayLiteral([]uint64{keptDormantHTTPStatID})).Scan(&retainedPlan).Error; err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(retainedPlan, "idx_proxy_latest_statistics_statistic_id") {
				t.Fatalf("expected retained latest check lookup to use idx_proxy_latest_statistics_statistic_id:\n%s", retainedPlan)
			}

			// Verify disabling retention (PROXY_STATISTICS_RETENTION_DAYS=0) keeps remembered >30d checks.
			t.Setenv("PROXY_STATISTICS_RETENTION_DAYS", "0")
			if err := db.Where("proxy_id = ?", proxies[2].ID).Delete(&domain.ProxyLatestStatistic{}).Error; err != nil {
				t.Fatal(err)
			}
			disabledInputs, err := loadProxyReputationInputsPostgres(db, []uint64{proxies[2].ID}, nil, now.Add(3*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if len(disabledInputs) != 1 || len(disabledInputs[0].WindowProtocols) != 2 || len(disabledInputs[0].WindowProtocols[0].Samples) != 1 || disabledInputs[0].WindowDirty {
				t.Fatalf("expected retention=0 to keep >30d window samples without pruning, got %+v", disabledInputs)
			}
		})
	}
}

func explainWarmReputationDeltaPlanPostgres(db *gorm.DB, reqs []warmReputationRequest, batchMinSinceAt time.Time) (string, error) {
	ids := make([]uint64, len(reqs))
	sinceAts := make([]time.Time, len(reqs))
	sinceIDs := make([]uint64, len(reqs))
	for i, req := range reqs {
		ids[i] = req.ProxyID
		sinceAts[i] = req.SinceAt
		sinceIDs[i] = req.SinceID
	}

	const query = `
EXPLAIN (ANALYZE, FORMAT JSON)
WITH req AS MATERIALIZED (
	SELECT proxy_id, since_at, since_id
	FROM unnest(
		CAST(? AS bigint[]),
		CAST(? AS timestamptz[]),
		CAST(? AS bigint[])
	) AS r(proxy_id, since_at, since_id)
)
SELECT
	req.proxy_id,
	s.id,
	s.protocol_id,
	s.alive,
	s.response_time,
	s.created_at,
	s.level_id
FROM req
CROSS JOIN LATERAL (
	SELECT
		ranked.id,
		ranked.protocol_id,
		ranked.alive,
		ranked.response_time,
		ranked.created_at,
		ranked.level_id
	FROM (
		SELECT
			ps.id,
			ps.protocol_id,
			ps.alive,
			ps.response_time,
			ps.created_at,
			ps.level_id,
			ROW_NUMBER() OVER (PARTITION BY ps.protocol_id ORDER BY ps.created_at DESC, ps.id DESC) AS rn
		FROM proxy_statistics ps
		WHERE ps.proxy_id = req.proxy_id
		  AND ps.created_at >= ?
		  AND ps.created_at >= req.since_at
		  AND (ps.created_at, ps.id) > (req.since_at, req.since_id)
	) ranked
	WHERE ranked.rn <= ?
) s`

	var raw string
	if err := db.Raw(
		query,
		pg.UintArrayLiteral(ids),
		postgresTimestamptzArrayLiteral(sinceAts),
		pg.UintArrayLiteral(sinceIDs),
		batchMinSinceAt.UTC(),
		reputationSampleLimit,
	).Scan(&raw).Error; err != nil {
		return "", err
	}
	return raw, nil
}

func planHasNonEmptySeqScanOnRelationPrefix(t *testing.T, planJSON, prefix string) bool {
	t.Helper()
	var parsed []map[string]any
	if err := json.Unmarshal([]byte(planJSON), &parsed); err != nil {
		t.Fatalf("parse EXPLAIN JSON: %v", err)
	}
	var walk func(node any) bool
	walk = func(node any) bool {
		switch v := node.(type) {
		case map[string]any:
			nodeType, _ := v["Node Type"].(string)
			rel, _ := v["Relation Name"].(string)
			actualRows, _ := v["Actual Rows"].(float64)
			removed, _ := v["Rows Removed by Filter"].(float64)
			if nodeType == "Seq Scan" && strings.HasPrefix(rel, prefix) && (actualRows > 0 || removed > 0) {
				return true
			}
			for _, child := range v {
				if walk(child) {
					return true
				}
			}
		case []any:
			for _, elem := range v {
				if walk(elem) {
					return true
				}
			}
		}
		return false
	}
	return walk(parsed)
}

func TestReputationRefreshPerfProfilePostgres(t *testing.T) {
	if os.Getenv("MAGLANE_TEST_REPUTATION_PERF") == "" {
		t.Skip("MAGLANE_TEST_REPUTATION_PERF is not set")
	}

	type scenario struct {
		name         string
		totalProxies int
		batchSize    int
		protocols    int
		historyDepth int
		partitioned  bool
	}

	scenarios := []scenario{
		{name: "part_1000of2000_p2_h20", totalProxies: 2000, batchSize: 1000, protocols: 2, historyDepth: 20, partitioned: true},
		{name: "part_1000of2000_p2_h100", totalProxies: 2000, batchSize: 1000, protocols: 2, historyDepth: 100, partitioned: true},
		{name: "part_1000of2000_p2_h250", totalProxies: 2000, batchSize: 1000, protocols: 2, historyDepth: 250, partitioned: true},
		{name: "part_1000of2000_p4_h250", totalProxies: 2000, batchSize: 1000, protocols: 4, historyDepth: 250, partitioned: true},
		{name: "part_1000of5000_p2_h100", totalProxies: 5000, batchSize: 1000, protocols: 2, historyDepth: 100, partitioned: true},
		{name: "unpart_1000of2000_p2_h250", totalProxies: 2000, batchSize: 1000, protocols: 2, historyDepth: 250, partitioned: false},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			if !sc.partitioned {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "false")
			} else {
				t.Setenv("PROXY_STATISTICS_AUTO_PARTITION_MIGRATION", "true")
			}
			db := setupProxyIngestionPostgresTest(t)
			if err := schema.SeedDefaults(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsurePostMigrateSchemas(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsureProxyListPerformanceSchema(db); err != nil {
				t.Fatal(err)
			}

			ws := domain.Workspace{Name: "Perf Workspace"}
			if err := db.Create(&ws).Error; err != nil {
				t.Fatal(err)
			}
			judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
			if err := db.Create(&judge).Error; err != nil {
				t.Fatal(err)
			}

			now := time.Now().UTC().Truncate(time.Microsecond)
			seedStmts := []struct {
				sql  string
				args []any
			}{
				{`INSERT INTO proxies (id, host, ip_address, port, country, estimated_type, hash)
SELECT n, '192.0.2.' || (1 + (n % 250)), ('192.0.2.' || (1 + (n % 250)))::inet, 8080, 'US',
       CASE (n % 4) WHEN 0 THEN 'residential' WHEN 1 THEN 'isp' WHEN 2 THEN 'mobile' ELSE 'datacenter' END,
       decode(md5(n::text), 'hex')
FROM generate_series(1, ?::bigint) n`, []any{sc.totalProxies}},
				{`INSERT INTO user_proxies (workspace_id, proxy_id, state, consecutive_failures)
SELECT ?, n, 'active', (n % 6)
FROM generate_series(1, ?::bigint) n`, []any{ws.ID, sc.totalProxies}},
				{`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
SELECT (c % 5 <> 0), 0, 50 + ((p + c) % 800), NULL::integer, 'tcp', 1000, 0,
       proto, CASE WHEN (c % 5 <> 0) THEN 1 + ((p + c) % 3) ELSE NULL END,
       p, ?, ?::timestamptz - ((c - 1) * interval '90 minutes')
FROM generate_series(1, ?::bigint) p
CROSS JOIN generate_series(1, ?::int) proto
CROSS JOIN generate_series(1, ?::int) c`, []any{judge.ID, now, sc.totalProxies, sc.protocols, sc.historyDepth}},
			}
			for _, st := range seedStmts {
				if err := db.Exec(st.sql, st.args...).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Exec("VACUUM ANALYZE").Error; err != nil {
				if err := testdb.AnalyzeSchema(db); err != nil {
					t.Fatal(err)
				}
			}

			batchIDs := make([]uint64, sc.batchSize)
			for i := range batchIDs {
				batchIDs[i] = uint64(i + 1)
			}

			ctx := context.Background()
			// Cold run (bootstraps proxy_reputations + proxy_reputation_windows once).
			coldStart := time.Now()
			if err := RecalculateProxyReputations(ctx, batchIDs); err != nil {
				t.Fatal(err)
			}
			coldElapsed := time.Since(coldStart)

			// Warm steady-state runs (each round inserts 1 fresh check per protocol per route,
			// simulating real checker cycles before recalculating).
			const rounds = 5
			totals := make([]time.Duration, 0, rounds)
			noNewTotals := make([]time.Duration, 0, rounds)

			for r := 0; r < rounds; r++ {
				freshAt := now.Add(time.Duration(r+1) * time.Minute)
				if err := db.Exec(`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
SELECT TRUE, 0, 120, NULL::integer, 'tcp', 1000, 0, proto, 1, p, ?, ?
FROM generate_series(1, ?::bigint) p
CROSS JOIN generate_series(1, ?::int) proto`, judge.ID, freshAt, sc.batchSize, sc.protocols).Error; err != nil {
					t.Fatal(err)
				}

				t0 := time.Now()
				if err := RecalculateProxyReputations(ctx, batchIDs); err != nil {
					t.Fatal(err)
				}
				totals = append(totals, time.Since(t0))

				tNoNew := time.Now()
				if err := RecalculateProxyReputations(ctx, batchIDs); err != nil {
					t.Fatal(err)
				}
				noNewTotals = append(noNewTotals, time.Since(tNoNew))
			}

			// End-to-end Claim + RecalculateForRefreshes + Complete with fresh checks each round.
			e2eTimes := make([]time.Duration, 0, 3)
			for r := 0; r < 3; r++ {
				freshAt := now.Add(time.Duration(rounds+r+1) * time.Minute)
				if err := db.Exec(`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
SELECT TRUE, 0, 120, NULL::integer, 'tcp', 1000, 0, proto, 1, p, ?, ?
FROM generate_series(1, ?::bigint) p
CROSS JOIN generate_series(1, ?::int) proto`, judge.ID, freshAt, sc.batchSize, sc.protocols).Error; err != nil {
					t.Fatal(err)
				}
				minByProxy := make(map[uint64]time.Time, len(batchIDs))
				for _, id := range batchIDs {
					minByProxy[id] = freshAt
				}
				if err := queueProxyReputationRefreshWithMinTimes(db, batchIDs, minByProxy); err != nil {
					t.Fatal(err)
				}
				t0 := time.Now()
				jobs, err := ClaimProxyReputationRefreshes(ctx, sc.batchSize, 2*time.Minute)
				if err != nil || len(jobs) != sc.batchSize {
					t.Fatalf("claim=%d err=%v", len(jobs), err)
				}
				if err := RecalculateProxyReputationsForRefreshes(ctx, jobs); err != nil {
					t.Fatal(err)
				}
				if err := CompleteProxyReputationRefreshes(ctx, jobs, true); err != nil {
					t.Fatal(err)
				}
				e2eTimes = append(e2eTimes, time.Since(t0))
			}

			var winSize string
			_ = db.Raw(`SELECT pg_size_pretty(pg_total_relation_size('proxy_reputation_windows'))`).Scan(&winSize)

			t.Logf("SCENARIO %s: cold=%s warm_with_new_med=%s warm_no_new_med=%s e2e_med=%s window_table=%s",
				sc.name,
				coldElapsed.Round(time.Millisecond),
				medianDur(totals).Round(time.Microsecond),
				medianDur(noNewTotals).Round(time.Microsecond),
				medianDur(e2eTimes).Round(time.Microsecond),
				winSize,
			)
		})
	}
}

func TestProxyStatisticsWriteImpactPostgres(t *testing.T) {
	if os.Getenv("MAGLANE_TEST_REPUTATION_PERF") == "" {
		t.Skip("MAGLANE_TEST_REPUTATION_PERF is not set")
	}

	db := setupProxyIngestionPostgresTest(t)
	if err := schema.SeedDefaults(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsurePostMigrateSchemas(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureProxyListPerformanceSchema(db); err != nil {
		t.Fatal(err)
	}

	judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
	if err := db.Create(&judge).Error; err != nil {
		t.Fatal(err)
	}

	const totalProxies = 3000
	const checksPerProxy = 250 // 750,000 rows matching real-database benchmark scale
	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := db.Exec(`INSERT INTO proxies (id, host, ip_address, port, country, estimated_type, hash)
SELECT n, '192.0.2.' || (1 + (n % 250)), ('192.0.2.' || (1 + (n % 250)))::inet, 8080, 'US', 'residential', decode(md5(n::text), 'hex')
FROM generate_series(1, ?::bigint) n`, totalProxies).Error; err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("body", 24)
	if err := db.Create(&domain.ProxyResponseBody{BodyHash: domain.HashResponseBody(body), Body: domain.EncodeResponseBody(body), LastSeenAt: now}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
SELECT (c % 5 <> 0), 0, 100 + (c % 500), (SELECT id FROM proxy_response_bodies LIMIT 1), 'tcp', 1000, 0,
       1 + (c % 2), 1, p, ?, ?::timestamptz - interval '8 days' - ((c - 1) * interval '10 minutes')
FROM generate_series(1, ?::bigint) p
CROSS JOIN generate_series(1, ?::int) c`, judge.ID, now, totalProxies, checksPerProxy).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("VACUUM ANALYZE").Error; err != nil {
		if err := testdb.AnalyzeSchema(db); err != nil {
			t.Fatal(err)
		}
	}

	measureWAL := func(fn func() error) (time.Duration, float64) {
		var beforeLSN string
		if err := db.Raw("SELECT pg_current_wal_insert_lsn()::text").Scan(&beforeLSN).Error; err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := fn(); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		var walBytes float64
		if err := db.Raw("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), ?::pg_lsn)", beforeLSN).Scan(&walBytes).Error; err != nil {
			t.Fatal(err)
		}
		return elapsed, walBytes
	}

	// 1. Insert 5,000 results (5 rounds median)
	insertDurs := make([]time.Duration, 0, 5)
	insertWALs := make([]float64, 0, 5)
	for r := 0; r < 5; r++ {
		ts := now.Add(time.Duration(r) * time.Minute)
		d, w := measureWAL(func() error {
			return db.Exec(`INSERT INTO proxy_statistics (alive, attempt, response_time, response_body_id, transport_protocol, check_timeout, check_retries, protocol_id, level_id, proxy_id, judge_id, created_at)
SELECT TRUE, 0, 120, (SELECT id FROM proxy_response_bodies LIMIT 1), 'tcp', 1000, 0, 1 + (n % 2), 1, 1 + (n % ?), ?, ?
FROM generate_series(1, 5000) n`, totalProxies, judge.ID, ts).Error
		})
		insertDurs = append(insertDurs, d)
		insertWALs = append(insertWALs, w)
	}

	// 2. Clear 50,000 old response bodies (3 rounds median)
	pruneDurs := make([]time.Duration, 0, 3)
	pruneWALs := make([]float64, 0, 3)
	for r := 0; r < 3; r++ {
		d, w := measureWAL(func() error {
			affected, err := PruneProxyStatisticResponseBodies(context.Background(), now.Add(-7*24*time.Hour), 50000)
			if err != nil {
				return err
			}
			if affected != 50000 {
				return fmt.Errorf("pruned %d rows, want 50000", affected)
			}
			return nil
		})
		pruneDurs = append(pruneDurs, d)
		pruneWALs = append(pruneWALs, w)
	}

	// 3. Delete 50,000 old rows (3 rounds median)
	deleteDurs := make([]time.Duration, 0, 3)
	deleteWALs := make([]float64, 0, 3)
	for r := 0; r < 3; r++ {
		d, w := measureWAL(func() error {
			affected, err := DeleteOldProxyStatistics(context.Background(), now.Add(-7*24*time.Hour), 50000)
			if err != nil {
				return err
			}
			if affected != 50000 {
				return fmt.Errorf("deleted %d rows, want 50000", affected)
			}
			return nil
		})
		deleteDurs = append(deleteDurs, d)
		deleteWALs = append(deleteWALs, w)
	}

	var idxNames []string
	if err := db.Raw(`SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace WHERE n.nspname = current_schema() AND t.relname = 'proxy_statistics' ORDER BY c.relname`).Scan(&idxNames).Error; err != nil {
		t.Fatal(err)
	}

	t.Logf("WRITES (750k rows, proxy_statistics indexes=%v): insert_5k=%s (%.2f MB WAL) prune_50k_bodies=%s (%.2f MB WAL) delete_50k_rows=%s (%.2f MB WAL)",
		idxNames,
		medianDur(insertDurs).Round(time.Microsecond), medianFloat(insertWALs)/(1024*1024),
		medianDur(pruneDurs).Round(time.Microsecond), medianFloat(pruneWALs)/(1024*1024),
		medianDur(deleteDurs).Round(time.Microsecond), medianFloat(deleteWALs)/(1024*1024),
	)
}

func medianDur(d []time.Duration) time.Duration {
	c := append([]time.Duration(nil), d...)
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	return c[len(c)/2]
}

func medianFloat(v []float64) float64 {
	c := append([]float64(nil), v...)
	sort.Float64s(c)
	return c[len(c)/2]
}

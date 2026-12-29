package database

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

func TestRecalculateProxyReputationsKeepsOriginalDatabase(t *testing.T) {
	db := setupRotatingProxyTestDB(t)
	if err := db.AutoMigrate(&domain.AbuseIPDBCheck{}); err != nil {
		t.Fatal(err)
	}
	_, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	stat := domain.ProxyStatistic{ProxyID: proxy.ID, JudgeID: judge.ID, ProtocolID: 1,
		Alive: true, ResponseTime: 100, CreatedAt: time.Now().UTC()}
	if err := db.Create(&stat).Error; err != nil {
		t.Fatal(err)
	}

	// Reproduce teardown replacing the global after the job's first query.
	// Every later read and the final upsert must still use the original DB.
	const callback = "test:replace_reputation_database"
	if err := db.Callback().Row().After("gorm:row").Register(callback, func(_ *gorm.DB) {
		pg.DB = nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Callback().Row().Remove(callback) })
	if err := RecalculateProxyReputations(context.Background(), []uint64{proxy.ID}); err != nil {
		t.Fatal(err)
	}
	if pg.DB != nil {
		t.Fatal("test did not replace the global database handle")
	}
	var rows []domain.ProxyReputation
	if err := db.Where("proxy_id = ?", proxy.ID).Order("kind").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Kind != "http" || rows[1].Kind != domain.ProxyReputationKindOverall {
		t.Fatalf("reputations were not written to the original database: %+v", rows)
	}
}

func TestDedupeProxyReputationsForUpsert_KeepsLastEntryPerProxyKind(t *testing.T) {
	in := []domain.ProxyReputation{
		{ProxyID: 1, Kind: "http", Score: 10},
		{ProxyID: 2, Kind: "overall", Score: 11},
		{ProxyID: 1, Kind: "HTTP", Score: 12},
		{ProxyID: 1, Kind: " https ", Score: 20},
		{ProxyID: 1, Kind: "https", Score: 21},
	}

	got := dedupeProxyReputationsForUpsert(in)
	if len(got) != 3 {
		t.Fatalf("dedupe length = %d, want 3", len(got))
	}

	if got[0].ProxyID != 1 || got[0].Kind != "HTTP" || got[0].Score != 12 {
		t.Fatalf("unexpected deduped http entry: %#v", got[0])
	}
	if got[1].ProxyID != 2 || got[1].Kind != "overall" || got[1].Score != 11 {
		t.Fatalf("unexpected deduped overall entry: %#v", got[1])
	}
	if got[2].ProxyID != 1 || got[2].Kind != "https" || got[2].Score != 21 {
		t.Fatalf("unexpected deduped https entry: %#v", got[2])
	}
}

func TestProxyReputationAdvisoryLockKey_DeterministicAndNormalized(t *testing.T) {
	a := proxyReputationAdvisoryLockKey(42, " HTTPS ")
	b := proxyReputationAdvisoryLockKey(42, "https")
	c := proxyReputationAdvisoryLockKey(43, "https")

	if a != b {
		t.Fatalf("expected normalized kinds to produce same lock key, got %d and %d", a, b)
	}
	if a == c {
		t.Fatalf("expected different proxy ids to produce different lock keys, got %d", a)
	}
}

func TestDedupeAndSortProxyIDs(t *testing.T) {
	got := dedupeAndSortProxyIDs([]uint64{0, 5, 2, 5, 1, 0, 2, 9})
	want := []uint64{1, 2, 5, 9}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("dedupeAndSortProxyIDs = %v, want %v", got, want)
	}

	already := dedupeAndSortProxyIDs([]uint64{1, 3, 7})
	if !reflect.DeepEqual(already, []uint64{1, 3, 7}) {
		t.Fatalf("dedupeAndSortProxyIDs(sorted) = %v, want [1 3 7]", already)
	}

	if empty := dedupeAndSortProxyIDs([]uint64{0, 0}); len(empty) != 0 {
		t.Fatalf("dedupeAndSortProxyIDs(zeros) = %v, want empty", empty)
	}
}

func TestEncodeDecodeReputationWindowSamples(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 12, 0, 0, 123456000, time.UTC)
	in := []protocolWindowSamples{
		{
			ProtocolID: 1,
			Samples: []reputationWindowSample{
				{CreatedAt: t0, StatID: 500, ResponseMS: 145, Alive: true, AnonymityRank: 3},
				{CreatedAt: t0.Add(-time.Minute), StatID: 499, ResponseMS: 0, Alive: false, AnonymityRank: 0},
			},
		},
		{
			ProtocolID: 4,
			Samples: []reputationWindowSample{
				{CreatedAt: t0.Add(-2 * time.Minute), StatID: 498, ResponseMS: 920, Alive: true, AnonymityRank: 1},
			},
		},
	}

	raw := encodeReputationWindowSamples(in)
	got, ok := decodeReputationWindowSamples(raw)
	if !ok {
		t.Fatalf("decodeReputationWindowSamples failed")
	}
	if !reflect.DeepEqual(got, in) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, in)
	}

	// Corrupted version or truncated bytes must fail cleanly so the caller re-bootstraps.
	badVersion := append([]byte(nil), raw...)
	badVersion[0] = 99
	if _, ok := decodeReputationWindowSamples(badVersion); ok {
		t.Fatal("expected unknown version to fail decoding")
	}
	if _, ok := decodeReputationWindowSamples(raw[:len(raw)-3]); ok {
		t.Fatal("expected truncated payload to fail decoding")
	}
}

func TestMergeWindowSamplesDeduplicatesSortsAndCapsAtLimit(t *testing.T) {
	base := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	existing := make([]reputationWindowSample, 0, 20)
	for i := 0; i < 20; i++ {
		existing = append(existing, reputationWindowSample{
			CreatedAt:  base.Add(-time.Duration(i) * time.Minute),
			StatID:     uint64(100 - i),
			ResponseMS: uint16(100 + i),
			Alive:      true,
		})
	}
	incoming := []reputationWindowSample{
		// Duplicate StatID (e.g., from a rewound delayed scan) with same timestamp
		{CreatedAt: base, StatID: 100, ResponseMS: 100, Alive: true},
		// Brand-new check newer than window
		{CreatedAt: base.Add(time.Minute), StatID: 101, ResponseMS: 75, Alive: true, AnonymityRank: 3},
		// Delayed check arriving between existing[0] and existing[1]
		{CreatedAt: base.Add(-30 * time.Second), StatID: 102, ResponseMS: 210, Alive: false, AnonymityRank: 1},
	}

	merged := mergeWindowSamples(existing, incoming, reputationSampleLimit)
	if len(merged) != reputationSampleLimit {
		t.Fatalf("merged len = %d, want %d", len(merged), reputationSampleLimit)
	}
	if merged[0].StatID != 101 || merged[1].StatID != 100 || merged[2].StatID != 102 || merged[3].StatID != 99 {
		t.Fatalf("unexpected top order: %+v", merged[:4])
	}
}

func TestPostgresTimestamptzArrayLiteral(t *testing.T) {
	t1 := time.Date(2026, 12, 26, 12, 0, 0, 123000000, time.UTC)
	t2 := time.Date(2026, 12, 26, 13, 0, 0, 0, time.UTC)
	got := postgresTimestamptzArrayLiteral([]time.Time{t1, t2})
	want := `{"2026-12-26T12:00:00.123Z","2026-12-26T13:00:00Z"}`
	if got != want {
		t.Fatalf("postgresTimestamptzArrayLiteral = %q, want %q", got, want)
	}
	if empty := postgresTimestamptzArrayLiteral(nil); empty != "{}" {
		t.Fatalf("postgresTimestamptzArrayLiteral(nil) = %q, want {}", empty)
	}
}

func TestEncodePostgresReputationUpsertPayload(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	signals, err := domain.EncodeReputationSignals(map[string]any{"uptime_score": 1, "isp": `Acme "Net" \ Inc`})
	if err != nil {
		t.Fatal(err)
	}
	reps := []domain.ProxyReputation{
		{
			ProxyID:      10,
			Kind:         "http",
			Score:        87.25,
			Label:        "good",
			Signals:      signals,
			CalculatedAt: now,
		},
		{
			ProxyID: 11,
			Kind:    "overall",
			Score:   float32(math.NaN()),
			Label:   `poor"quote`,
			Signals: nil,
		},
	}

	raw := encodePostgresReputationUpsertPayload(reps, now)
	var decoded []struct {
		ProxyID      uint64    `json:"proxy_id"`
		Kind         string    `json:"kind"`
		Score        float64   `json:"score"`
		Label        string    `json:"label"`
		SignalsHex   *string   `json:"signals_hex"`
		CalculatedAt time.Time `json:"calculated_at"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		t.Fatalf("unmarshal encoded payload: %v\npayload=%s", err, raw)
	}
	if len(decoded) != 2 {
		t.Fatalf("decoded len = %d, want 2", len(decoded))
	}
	if decoded[0].ProxyID != 10 || decoded[0].Score != 87.25 || decoded[0].SignalsHex == nil || *decoded[0].SignalsHex != hex.EncodeToString(signals) {
		t.Fatalf("unexpected first row: %+v", decoded[0])
	}
	if decoded[1].ProxyID != 11 || decoded[1].Score != 0 || decoded[1].Label != `poor"quote` || decoded[1].SignalsHex != nil || !decoded[1].CalculatedAt.Equal(now) {
		t.Fatalf("unexpected second row: %+v", decoded[1])
	}
}

func TestRecalculateProxyReputationsKeepsOnlyLatest20PerProtocolSQLite(t *testing.T) {
	db := setupRotatingProxyTestDB(t)
	if err := db.AutoMigrate(&domain.AbuseIPDBCheck{}); err != nil {
		t.Fatal(err)
	}
	_, _, proxy, judge := seedCheckerEvidenceTest(t, db)
	levels := []domain.AnonymityLevel{{ID: 1, Name: "elite"}, {ID: 2, Name: "transparent"}}
	if err := db.Create(&levels).Error; err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	eliteID, transparentID := 1, 2
	// Insert 30 checks: newest 20 are dead transparent slow checks, oldest 10 are alive elite fast checks.
	stats := make([]domain.ProxyStatistic, 0, 30)
	for i := 0; i < 30; i++ {
		alive := i >= 20
		resp := uint16(2500)
		levelID := &transparentID
		if alive {
			resp = 50
			levelID = &eliteID
		}
		stats = append(stats, domain.ProxyStatistic{
			ProxyID:      proxy.ID,
			JudgeID:      judge.ID,
			ProtocolID:   1,
			LevelID:      levelID,
			Alive:        alive,
			ResponseTime: resp,
			CreatedAt:    now.Add(-time.Duration(i) * time.Minute),
		})
	}
	if err := db.Create(&stats).Error; err != nil {
		t.Fatal(err)
	}

	// Pass duplicate and non-existent proxy IDs to verify deduplication and filtering.
	if err := RecalculateProxyReputations(context.Background(), []uint64{999999, proxy.ID, proxy.ID, 0}); err != nil {
		t.Fatal(err)
	}

	var rows []domain.ProxyReputation
	if err := db.Where("proxy_id = ?", proxy.ID).Order("kind").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Kind != "http" || rows[1].Kind != domain.ProxyReputationKindOverall {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	signals := decodeReputationSignals(rows[0].Signals)
	if signals["sample_checks"] != float64(20) || signals["sample_successes"] != float64(0) {
		t.Fatalf("older checks leaked into latest-20 window: %+v", signals)
	}
	if signals["anonymity"] != "transparent" {
		t.Fatalf("older elite anonymity leaked into latest-20 window: %+v", signals)
	}
	if _, hasRecency := signals["recency_minutes"]; hasRecency {
		t.Fatalf("expected recency_minutes to be omitted when all latest 20 checks failed: %+v", signals)
	}
}

func TestProxyStatisticsRetentionCutoff(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	t.Setenv(envProxyStatisticsRetentionDays, "")
	cutoff, enabled := proxyStatisticsRetentionCutoff(now)
	if !enabled || !cutoff.Equal(now.Add(-30*24*time.Hour)) {
		t.Fatalf("default cutoff = (%v, %v), want (%v, true)", cutoff, enabled, now.Add(-30*24*time.Hour))
	}

	t.Setenv(envProxyStatisticsRetentionDays, "14")
	cutoff, enabled = proxyStatisticsRetentionCutoff(now)
	if !enabled || !cutoff.Equal(now.Add(-14*24*time.Hour)) {
		t.Fatalf("14d cutoff = (%v, %v), want (%v, true)", cutoff, enabled, now.Add(-14*24*time.Hour))
	}

	for _, disabled := range []string{"0", "-5"} {
		t.Setenv(envProxyStatisticsRetentionDays, disabled)
		if _, enabled := proxyStatisticsRetentionCutoff(now); enabled {
			t.Fatalf("expected retention disabled for %q", disabled)
		}
	}
}

func TestPruneExpiredWindowProtocols(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	cutoff := now.Add(-30 * 24 * time.Hour)

	recent := reputationWindowSample{CreatedAt: now.Add(-time.Hour), StatID: 300, Alive: false}
	atBoundary := reputationWindowSample{CreatedAt: cutoff, StatID: 299, Alive: true}
	expiredKept := reputationWindowSample{CreatedAt: now.Add(-40 * 24 * time.Hour), StatID: 200, Alive: true}
	expiredDropA := reputationWindowSample{CreatedAt: now.Add(-41 * 24 * time.Hour), StatID: 199, Alive: true}
	expiredDropB := reputationWindowSample{CreatedAt: now.Add(-42 * 24 * time.Hour), StatID: 198, Alive: true}

	// Unchanged fast path when all samples are within retention or retained in latest.
	unchangedIn := []protocolWindowSamples{
		{ProtocolID: 1, Samples: []reputationWindowSample{recent, atBoundary}},
		{ProtocolID: 2, Samples: []reputationWindowSample{expiredKept}},
	}
	retained := map[uint64]struct{}{200: {}}
	got, changed := pruneExpiredWindowProtocols(unchangedIn, cutoff, retained)
	if changed || !reflect.DeepEqual(got, unchangedIn) {
		t.Fatalf("expected unchanged fast path, got changed=%v protocols=%+v", changed, got)
	}

	// Drops expired unreferenced samples, keeps retained latest and recent samples,
	// and drops a protocol entirely when none of its samples survive.
	mixedIn := []protocolWindowSamples{
		{ProtocolID: 1, Samples: []reputationWindowSample{recent, expiredDropA}},
		{ProtocolID: 2, Samples: []reputationWindowSample{expiredKept, expiredDropB}},
		{ProtocolID: 3, Samples: []reputationWindowSample{expiredDropB}},
	}
	pruned, changed := pruneExpiredWindowProtocols(mixedIn, cutoff, retained)
	if !changed {
		t.Fatal("expected changed=true when expired unreferenced samples are pruned")
	}
	want := []protocolWindowSamples{
		{ProtocolID: 1, Samples: []reputationWindowSample{recent}},
		{ProtocolID: 2, Samples: []reputationWindowSample{expiredKept}},
	}
	if !reflect.DeepEqual(pruned, want) {
		t.Fatalf("pruned mismatch:\ngot:  %+v\nwant: %+v", pruned, want)
	}
}

// Every read path must see the stored response time, and only successful checks
// may count: a failed check stores how long it took to fail.
func TestReputationScoresResponseTimesOfSuccessfulChecks(t *testing.T) {
	onSQLiteAndPostgres(t, func(t *testing.T, db *gorm.DB) {
		if err := db.Create(&domain.Protocol{ID: 1, Name: "http"}).Error; err != nil {
			t.Fatal(err)
		}
		judge := domain.Judge{FullString: "http://judge.example.test/response-time"}
		if err := db.Create(&judge).Error; err != nil {
			t.Fatal(err)
		}
		proxy := domain.Proxy{IP: "192.0.2.41", Port: 8080}
		if err := db.Create(&proxy).Error; err != nil {
			t.Fatal(err)
		}
		checkedAt := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		check := func(alive bool, responseTime uint16, at time.Time) {
			t.Helper()
			stat := domain.ProxyStatistic{ProxyID: proxy.ID, JudgeID: judge.ID, ProtocolID: 1, Alive: alive, ResponseTime: responseTime, CreatedAt: at}
			if err := db.Create(&stat).Error; err != nil {
				t.Fatal(err)
			}
		}
		assertResponseTimes := func(wantMedian float64, want ...uint16) {
			t.Helper()
			samples, err := loadReputationSamplesGeneric(db, []uint64{proxy.ID})
			if err != nil {
				t.Fatal(err)
			}
			got := make([]uint16, len(samples))
			for i, sample := range samples {
				got[i] = sample.ResponseMS
			}
			if !slices.Equal(got, want) {
				t.Fatalf("generic response times = %v, want %v", got, want)
			}
			if err := RecalculateProxyReputations(context.Background(), []uint64{proxy.ID}); err != nil {
				t.Fatal(err)
			}
			var row domain.ProxyReputation
			if err := db.First(&row, "proxy_id = ? AND kind = ?", proxy.ID, "http").Error; err != nil {
				t.Fatal(err)
			}
			if signals := decodeReputationSignals(row.Signals); signals["latency_median_ms"] != wantMedian {
				t.Fatalf("latency_median_ms = %v, want %v", signals["latency_median_ms"], wantMedian)
			}
			if !pg.IsPostgresDialect(db) {
				return
			}
			// PostgreSQL scores from the stored window instead.
			var window domain.ProxyReputationWindow
			if err := db.First(&window, "proxy_id = ?", proxy.ID).Error; err != nil {
				t.Fatal(err)
			}
			protocols, ok := decodeReputationWindowSamples(window.Samples)
			if !ok || len(protocols) != 1 {
				t.Fatalf("stored window holds %d protocols, decoded = %t", len(protocols), ok)
			}
			got = got[:0]
			for _, sample := range protocols[0].Samples {
				got = append(got, sample.ResponseMS)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("window response times = %v, want %v", got, want)
			}
		}

		check(true, 350, checkedAt)
		assertResponseTimes(350, 350)
		// The later refreshes read only the new check.
		check(true, 420, checkedAt.Add(time.Minute))
		assertResponseTimes(385, 420, 350)
		check(false, 2, checkedAt.Add(2*time.Minute))
		assertResponseTimes(385, 2, 420, 350)
	})
}

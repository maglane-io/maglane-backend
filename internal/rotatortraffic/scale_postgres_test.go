package rotatortraffic

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"maglane/internal/domain"
	testdb "maglane/internal/testkit/db"
)

// TestRotatorTrafficScalePostgres measures the table with 5,000 rotating
// proxies that all carry traffic all the time, 30% of them of both kinds. Set
// MAGLANE_TRAFFIC_SCALE=1 to run it; docs/performance has the results.
func TestRotatorTrafficScalePostgres(t *testing.T) {
	if os.Getenv("MAGLANE_TRAFFIC_SCALE") == "" {
		t.Skip("MAGLANE_TRAFFIC_SCALE is not set")
	}
	const rotators = 5000
	db := testdb.OpenPostgres(t)
	store := NewStore(db)
	now := time.Now().UTC()
	must(t, db.Exec(`INSERT INTO protocols (id, name) VALUES (1, 'http') ON CONFLICT DO NOTHING`).Error)
	must(t, db.Exec(`INSERT INTO workspaces (id, name) SELECT i, 'W' || i FROM generate_series(1, 500) i`).Error)
	// Ten per workspace.
	must(t, db.Exec(`INSERT INTO rotating_proxies (id, workspace_id, name, instance_id, protocol_id, listen_protocol_id, transport_protocol, listen_transport_protocol, listen_port, filters)
SELECT i, 1 + i % 500, 'R' || i, 'i' || i / 50000, 1, 1, 'tcp', 'tcp', i, '{}' FROM generate_series(1, ?) i`, rotators).Error)

	size := func(label string) {
		t.Helper()
		var got struct{ Rows, Heap, Indexes int64 }
		must(t, db.Raw(`SELECT (SELECT COUNT(*) FROM rotator_traffic) AS rows, pg_table_size('rotator_traffic') AS heap, pg_indexes_size('rotator_traffic') AS indexes`).Scan(&got).Error)
		t.Logf("%s: %d rows, table %.1f MB, indexes %.1f MB, %d bytes per row", label, got.Rows, float64(got.Heap)/1e6, float64(got.Indexes)/1e6, (got.Heap+got.Indexes)/max(got.Rows, 1))
	}
	fill := func(bucket time.Duration, from, to time.Time) {
		t.Helper()
		must(t, db.Exec(`INSERT INTO rotator_traffic (rotator_id, bucket_start, segment, workspace_id, version, `+strings.Join(countColumns(), ", ")+`, bucket_minutes, kind)
SELECT i, b, (random() * 9e18)::bigint, 1 + i % 500, 60, (random() * 1e9)::bigint`+strings.Repeat(", (random() * 1000)::int", len(countColumns())-1)+`, ?, k
FROM generate_series(?::timestamptz, ?::timestamptz, ?::interval) b, generate_series(1, ?) i, generate_series(0, 1) k
WHERE k = 0 OR i % 10 < 3`, minutes(bucket), from, to.Add(-time.Second), fmt.Sprintf("%d minutes", minutes(bucket)), rotators).Error)
	}

	// Without merging: 15-minute rows for one day.
	fill(fineBucket, now.Truncate(coarseBucket).Add(-24*time.Hour), now.Truncate(coarseBucket))
	size("one day of 15-minute rows")
	must(t, db.Exec("TRUNCATE rotator_traffic").Error)

	// The most rows the table holds, just before a merge.
	day := now.Truncate(24 * time.Hour)
	at := day.Add(12*time.Hour + 59*time.Minute)
	coarseEnd := at.Add(-hourlyFor).Truncate(coarseBucket)
	fineStart := at.Add(-mergeDelay).Truncate(hourBucket).Add(-hourBucket)
	fill(coarseBucket, at.Add(-retention).Truncate(coarseBucket), coarseEnd)
	fill(hourBucket, coarseEnd, fineStart)
	fill(fineBucket, fineStart, at)
	must(t, testdb.AnalyzeSchema(db))
	size("full table with merging")

	for _, hours := range []int{24, 168} {
		view, _ := ParseRange(hours)
		started := time.Now()
		for workspace := range uint(50) {
			_, err := store.Summary(t.Context(), workspace+1, view, at)
			must(t, err)
		}
		t.Logf("read %d h of a workspace with 10 rotating proxies: %s", hours, time.Since(started)/50)
	}
	started := time.Now()
	must(t, store.Maintain(t.Context(), at.Add(time.Minute)))
	t.Logf("hourly merge: %s", time.Since(started))
	size("after the merge")

	rows := make([]domain.RotatorTraffic, 0, rotators*13/10)
	for rotator := range uint64(rotators) {
		for kind := range int16(2) {
			if kind == 1 && rotator%10 >= 3 {
				continue
			}
			rows = append(rows, domain.RotatorTraffic{RotatorID: rotator + 1, WorkspaceID: uint(1 + (rotator+1)%500), Kind: kind,
				BucketStart: at.Truncate(fineBucket).Add(fineBucket), BucketMinutes: 15, Segment: rand.Int64() + 1})
		}
	}
	var spent time.Duration
	const flushes = 60 // One bucket's worth.
	for flush := range flushes {
		for i := range rows {
			rows[i].Version, rows[i].Succeeded = uint64(flush+1), int64(flush)
		}
		started := time.Now()
		for start := 0; start < len(rows); start += flushBatchSize {
			must(t, store.Write(t.Context(), rows[start:min(start+flushBatchSize, len(rows))]))
		}
		spent += time.Since(started)
	}
	t.Logf("writing %d changed rows: %s", len(rows), spent/flushes)
	size("after 60 writes of one bucket")
	for _, hours := range []string{"24 hours", "7 days"} {
		var plan []string
		must(t, db.Raw(`EXPLAIN (ANALYZE, BUFFERS) SELECT t.rotator_id, t.kind, SUM(t.succeeded) FROM rotator_traffic t JOIN rotating_proxies r ON r.id = t.rotator_id AND r.workspace_id = t.workspace_id
WHERE t.workspace_id = 7 AND t.bucket_start >= ?::timestamptz - ?::interval GROUP BY 1, 2`, at, hours).Scan(&plan).Error)
		t.Logf("%s\n%s", hours, strings.Join(plan, "\n"))
	}
}

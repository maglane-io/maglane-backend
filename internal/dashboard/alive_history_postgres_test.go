package dashboard

import (
	"context"
	"testing"
	"time"

	"maglane/internal/domain"
)

func TestAliveHistoryPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	workspaces := []domain.Workspace{{Name: "Recorded"}, {Name: "Other"}}
	if err := db.Create(&workspaces).Error; err != nil {
		t.Fatal(err)
	}
	// 100 days of readings, one every ten minutes. The count is the reading's
	// age in ten-minute steps, so a returned count names the row it came from.
	if err := db.Exec(`INSERT INTO proxy_snapshots (workspace_id, metric, count, created_at)
SELECT ?::bigint, 'alive', n, now() - n * interval '10 minutes' - interval '1 minute' FROM generate_series(0, 100 * 144) n
UNION ALL SELECT ?::bigint, 'scraped', 1000000, now() - interval '2 minutes'
UNION ALL SELECT ?::bigint, 'alive', 2000000, now() - interval '2 minutes'`,
		workspaces[0].ID, workspaces[0].ID, workspaces[1].ID).Error; err != nil {
		t.Fatal(err)
	}
	service := newTestService(db, Config{})
	defer service.Stop()

	for _, test := range []struct{ days, wantDays, least int }{
		// Short histories keep every reading, longer ones a reading per span.
		{days: 1, wantDays: 1, least: 144},
		{days: 2, wantDays: 2, least: 288},
		{days: 30, wantDays: 30, least: aliveHistorySpans},
		{days: 90, wantDays: 90, least: aliveHistorySpans},
		// Out of range values are clamped.
		{days: 0, wantDays: 1, least: 144},
		{days: 5000, wantDays: MaxAliveHistoryDays, least: aliveHistorySpans},
	} {
		entries, err := service.AliveHistory(context.Background(), workspaces[0].ID, test.days)
		if err != nil {
			t.Fatal(err)
		}
		// A window that is not aligned to the spans touches one more of them.
		if most := max(test.least, min(test.wantDays*144, aliveHistorySpans)) + 1; len(entries) < test.least || len(entries) > most {
			t.Fatalf("%d days: %d points, want %d to %d", test.days, len(entries), test.least, most)
		}
		span := time.Duration(test.wantDays) * 24 * time.Hour / aliveHistorySpans
		newest := entries[len(entries)-1]
		if newest.Count != 0 {
			t.Fatalf("%d days: the history ends with reading %d, want the newest", test.days, newest.Count)
		}
		if age := time.Since(entries[0].RecordedAt); age > time.Duration(test.wantDays)*24*time.Hour+time.Minute || age < time.Duration(test.wantDays)*24*time.Hour-span-11*time.Minute {
			t.Fatalf("%d days: the history starts %s ago", test.days, age)
		}
		for i, entry := range entries {
			// Every point is a recorded reading at its own time.
			if want := newest.RecordedAt.Add(-time.Duration(entry.Count) * 10 * time.Minute); !entry.RecordedAt.Equal(want) {
				t.Fatalf("%d days: reading %d is at %s, want %s", test.days, entry.Count, entry.RecordedAt, want)
			}
			if i > 0 {
				if gap := entry.RecordedAt.Sub(entries[i-1].RecordedAt); gap <= 0 || gap > span+10*time.Minute {
					t.Fatalf("%d days: %s between points %d and %d", test.days, gap, i-1, i)
				}
			}
		}
	}

	empty, err := service.AliveHistory(context.Background(), workspaces[1].ID+1, 30)
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("history of a workspace without readings: %v %v", empty, err)
	}
}

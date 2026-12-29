package database

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/schema"

	"gorm.io/gorm"
)

// partitionRetentionFixture migrates proxy_statistics to monthly partitions
// from July 2026 and returns the workspace, route and judge its rows use.
func partitionRetentionFixture(t *testing.T) (*gorm.DB, domain.Workspace, domain.Proxy, domain.Judge) {
	t.Helper()
	db := setupProxyIngestionPostgresTest(t)
	workspace, _, route, judge := seedCheckerEvidenceTest(t, db)
	if err := schema.EnsureProxyStatisticsPartitionSchema(db); err != nil {
		t.Fatal(err)
	}
	for month := time.July; month <= time.December; month++ {
		if err := schema.EnsureProxyStatisticsMonthlyPartition(db, time.Date(2026, month, 1, 0, 0, 0, 0, time.UTC)); err != nil {
			t.Fatal(err)
		}
	}
	return db, workspace, route, judge
}

// addPartitionStatistic stores one check result at a fixed time and, when it is
// latest evidence, the pointer that statistics ingestion writes for it.
func addPartitionStatistic(t *testing.T, db *gorm.DB, workspace domain.Workspace, route domain.Proxy, judge domain.Judge, at time.Time, protocolID int, latest bool) {
	t.Helper()
	stat := domain.ProxyStatistic{ProxyID: route.ID, ProtocolID: protocolID, JudgeID: judge.ID, Alive: true, Attempt: 1, TransportProtocol: "tcp", CreatedAt: at}
	if err := db.Omit("Protocol", "Proxy", "Judge", "Level").Create(&stat).Error; err != nil {
		t.Fatal(err)
	}
	if !latest {
		return
	}
	if err := db.Create(&domain.ProxyLatestStatistic{WorkspaceID: workspace.ID, ConfigID: 1, ProxyID: route.ID, ProtocolID: protocolID,
		Alive: true, StatisticID: stat.ID, JudgeID: judge.ID, CheckedAt: stat.CreatedAt}).Error; err != nil {
		t.Fatal(err)
	}
}

func statisticsPartitionNames(t *testing.T, db *gorm.DB) []string {
	t.Helper()
	var names []string
	if err := db.Raw(`SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'proxy_statistics'::regclass ORDER BY c.relname`).Scan(&names).Error; err != nil {
		t.Fatal(err)
	}
	return names
}

func TestPartitionRetentionDropsOnlyExpiredUnprotectedPartitionsPostgres(t *testing.T) {
	db, workspace, route, judge := partitionRetentionFixture(t)
	at := func(month time.Month, day int) time.Time {
		return time.Date(2026, month, day, 12, 0, 0, 123456000, time.UTC)
	}
	addPartitionStatistic(t, db, workspace, route, judge, at(time.July, 10), 1, false)
	// The route has not been checked since August, so its latest evidence is
	// older than the retention window and must survive with its partition.
	addPartitionStatistic(t, db, workspace, route, judge, at(time.August, 10), 1, true)
	addPartitionStatistic(t, db, workspace, route, judge, at(time.October, 1), 2, false)
	// A row outside every monthly range stays in the DEFAULT partition.
	addPartitionStatistic(t, db, workspace, route, judge, time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), 1, false)
	before := statisticsPartitionNames(t, db)

	// The cutoff is one second before October ends: October still holds rows
	// inside the retention window, September ended exactly 31 days earlier.
	cutoff := time.Date(2026, time.October, 31, 23, 59, 59, 0, time.UTC)
	dropped, err := DropProxyStatisticsPartitionsOlderThan(context.Background(), cutoff, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := slices.DeleteFunc(slices.Clone(before), func(name string) bool {
		return name == "proxy_statistics_2026_07" || name == "proxy_statistics_2026_09"
	})
	if after := statisticsPartitionNames(t, db); dropped != 2 || !slices.Equal(after, want) {
		t.Fatalf("dropped %d, partitions = %v, want %v", dropped, after, want)
	}
	var years []int
	if err := db.Raw("SELECT EXTRACT(YEAR FROM created_at)::int * 100 + EXTRACT(MONTH FROM created_at)::int FROM proxy_statistics ORDER BY created_at").Scan(&years).Error; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(years, []int{202001, 202608, 202610}) {
		t.Fatalf("remaining statistics months = %v", years)
	}

	// The partition is protected only while latest evidence refers to it.
	addPartitionStatistic(t, db, workspace, route, judge, at(time.November, 10), 3, false)
	if err := db.Exec("DELETE FROM proxy_latest_statistics").Error; err != nil {
		t.Fatal(err)
	}
	if dropped, err := DropProxyStatisticsPartitionsOlderThan(context.Background(), cutoff, 10); err != nil || dropped != 1 {
		t.Fatalf("released partition: dropped %d, %v", dropped, err)
	}
	// The month whose upper bound equals the cutoff is fully expired.
	if dropped, err := DropProxyStatisticsPartitionsOlderThan(context.Background(), cutoff.Add(time.Second), 10); err != nil || dropped != 1 {
		t.Fatalf("partition ending at the cutoff: dropped %d, %v", dropped, err)
	}
}

// PostgreSQL prints partition bounds in the session time zone, whose offset can
// have minutes.
func TestPartitionRetentionReadsBoundsInAnyTimeZonePostgres(t *testing.T) {
	db, _, _, _ := partitionRetentionFixture(t)
	for _, zone := range []string{"UTC", "Asia/Kolkata", "America/St_Johns", "Asia/Kathmandu"} {
		t.Run(zone, func(t *testing.T) {
			err := db.Connection(func(session *gorm.DB) error {
				if err := session.Exec(fmt.Sprintf("SET TIME ZONE '%s'", zone)).Error; err != nil {
					return err
				}
				defer session.Exec("RESET TIME ZONE")
				partitions, err := schema.ListProxyStatisticsPartitions(session)
				if err != nil {
					return err
				}
				bounds := map[string]time.Time{}
				for _, partition := range partitions {
					bounds[partition.Name] = partition.UpperBound
				}
				for month := time.July; month <= time.December; month++ {
					name := fmt.Sprintf("proxy_statistics_2026_%02d", month)
					want := time.Date(2026, month+1, 1, 0, 0, 0, 0, time.UTC)
					if got, ok := bounds[name]; !ok || !got.Equal(want) {
						t.Errorf("%s ends at %v, want %v", name, got, want)
					}
				}
				if _, ok := bounds["proxy_statistics_default"]; ok {
					t.Error("the DEFAULT partition was listed as a dated partition")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A long-running reader must not make retention queue behind it: every check
// result written meanwhile would wait too. The drop is retried on the next pass.
func TestPartitionRetentionSkipsABusyStatisticsTablePostgres(t *testing.T) {
	db, workspace, route, judge := partitionRetentionFixture(t)
	addPartitionStatistic(t, db, workspace, route, judge, time.Date(2026, time.July, 10, 0, 0, 0, 0, time.UTC), 1, false)
	reader := db.Begin()
	if reader.Error != nil {
		t.Fatal(reader.Error)
	}
	defer reader.Rollback()
	if err := reader.Exec("SELECT COUNT(*) FROM proxy_statistics").Error; err != nil {
		t.Fatal(err)
	}
	cutoff := time.Date(2026, time.August, 15, 0, 0, 0, 0, time.UTC)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if dropped, err := DropProxyStatisticsPartitionsOlderThan(ctx, cutoff, 10); err != nil || dropped != 0 {
		t.Fatalf("busy table: dropped %d, %v; want the partition left for the next pass", dropped, err)
	}
	if err := reader.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	if dropped, err := DropProxyStatisticsPartitionsOlderThan(ctx, cutoff, 10); err != nil || dropped == 0 {
		t.Fatalf("idle table: dropped %d, %v", dropped, err)
	}
	if slices.Contains(statisticsPartitionNames(t, db), "proxy_statistics_2026_07") {
		t.Fatal("the expired partition is still attached")
	}
}

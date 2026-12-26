package rotatortraffic

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"maglane/internal/domain"
	testdb "maglane/internal/testkit/db"
)

func onEachDatabase(t *testing.T, run func(*testing.T, *gorm.DB)) {
	t.Run("sqlite", func(t *testing.T) { run(t, testdb.OpenSQLite(t)) })
	t.Run("postgres", func(t *testing.T) { run(t, testdb.OpenPostgres(t)) })
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// clock is a settable time source.
type clock struct{ at time.Time }

func (c *clock) now() time.Time { return c.at }

func newTestRecorder(db *gorm.DB, at time.Time) (*Recorder, *clock) {
	c := &clock{at: at}
	recorder := NewRecorder(NewStore(db))
	recorder.now = c.now
	return recorder, c
}

func stored(t testing.TB, db *gorm.DB) []domain.RotatorTraffic {
	t.Helper()
	var rows []domain.RotatorTraffic
	must(t, db.Order("rotator_id, bucket_start, bucket_minutes, kind").Find(&rows).Error)
	return rows
}

func total(rows []domain.RotatorTraffic) (sum domain.RotatorTrafficCounts) {
	for _, row := range rows {
		sum.Add(row.RotatorTrafficCounts)
	}
	return sum
}

var noon = time.Date(2026, 12, 26, 12, 7, 0, 0, time.UTC)

func TestAddAndColumnsCoverEveryCounter(t *testing.T) {
	db := testdb.OpenSQLite(t)
	var one domain.RotatorTrafficCounts
	fields := reflect.ValueOf(&one).Elem()
	for i := range fields.NumField() {
		fields.Field(i).SetInt(int64(i + 1))
	}
	sum := one
	sum.Add(one)
	for i := range fields.NumField() {
		if got := reflect.ValueOf(sum).Field(i).Int(); got != int64(2*(i+1)) {
			t.Errorf("Add forgets %s", fields.Type().Field(i).Name)
		}
	}
	statement := &gorm.Statement{DB: db}
	must(t, statement.Parse(&domain.RotatorTraffic{}))
	var columns []string
	for i := range fields.NumField() {
		columns = append(columns, statement.Schema.LookUpField(fields.Type().Field(i).Name).DBName)
	}
	if !slices.Equal(columns, countColumns()) {
		t.Fatalf("columns = %v, model has %v", countColumns(), columns)
	}
}

func TestAttemptRecordsExactlyItsFirstOutcome(t *testing.T) {
	db := testdb.OpenSQLite(t)
	recorder, _ := newTestRecorder(db, noon)

	first := recorder.Begin(1, 10, HTTP)
	first.Finish(TimedOut)
	first.Answered(200)
	discarded := recorder.Begin(1, 10, HTTP)
	discarded.Discard()
	discarded.Finish(UpstreamFailed)
	recorder.Begin(1, 10, HTTP).Answered(204)
	recorder.Begin(1, 10, HTTP).Answered(407)
	recorder.Begin(1, 10, HTTP).Answered(503)
	for _, outcome := range []Outcome{Succeeded, NoProxy, UpstreamFailed, InternalFailed, Cancelled} {
		recorder.Begin(1, 10, Tunnel).Finish(outcome)
	}
	recorder.AddBytes(1, 10, Tunnel, 700)
	recorder.AddBytes(1, 10, Tunnel, 0)
	must(t, recorder.Flush(t.Context()))

	rows := stored(t, db)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want one per kind", len(rows))
	}
	if got, want := rows[0].RotatorTrafficCounts, (domain.RotatorTrafficCounts{Succeeded: 3, HTTP4xx: 1, HTTP5xx: 1, TimedOut: 1, Le100: 3}); got != want {
		t.Errorf("HTTP = %+v, want %+v", got, want)
	}
	if got, want := rows[1].RotatorTrafficCounts, (domain.RotatorTrafficCounts{Bytes: 700, Succeeded: 1, NoProxy: 1, UpstreamFailed: 1, InternalFailed: 1, Cancelled: 1, Le100: 1}); got != want {
		t.Errorf("tunnel = %+v, want %+v", got, want)
	}
	if rows[0].Failed() != 1 || rows[1].Failed() != 3 {
		t.Errorf("failed = %d and %d, want 1 and 3", rows[0].Failed(), rows[1].Failed())
	}

	// A listener without a recorder works as before.
	var none *Recorder
	none.Begin(1, 10, HTTP).Finish(Succeeded)
	none.AddBytes(1, 10, HTTP, 5)
}

func TestLatencyBands(t *testing.T) {
	for _, test := range []struct {
		elapsed time.Duration
		want    domain.RotatorTrafficCounts
	}{
		{100 * time.Millisecond, domain.RotatorTrafficCounts{Le100: 1}},
		{101 * time.Millisecond, domain.RotatorTrafficCounts{Le250: 1}},
		{500 * time.Millisecond, domain.RotatorTrafficCounts{Le500: 1}},
		{time.Second, domain.RotatorTrafficCounts{Le1000: 1}},
		{2 * time.Second, domain.RotatorTrafficCounts{Le2500: 1}},
		{5 * time.Second, domain.RotatorTrafficCounts{Le5000: 1}},
		{10 * time.Second, domain.RotatorTrafficCounts{Le10000: 1}},
		{time.Minute, domain.RotatorTrafficCounts{Gt10000: 1}},
	} {
		var got domain.RotatorTrafficCounts
		*latencyBand(&got, test.elapsed)++
		if got != test.want {
			t.Errorf("%s: %+v, want %+v", test.elapsed, got, test.want)
		}
	}
}

func TestFlushIsRepeatableAndIgnoresLateWrites(t *testing.T) {
	onEachDatabase(t, func(t *testing.T, db *gorm.DB) {
		recorder, _ := newTestRecorder(db, noon)
		recorder.Begin(1, 10, HTTP).Finish(Succeeded)
		must(t, recorder.Flush(t.Context()))
		old := stored(t, db)
		recorder.Begin(1, 10, HTTP).Finish(TimedOut)
		must(t, recorder.Flush(t.Context()))
		must(t, recorder.Flush(t.Context()))

		// The same row again, and an older state that arrives late.
		must(t, recorder.store.Write(t.Context(), stored(t, db)))
		must(t, recorder.store.Write(t.Context(), old))
		rows := stored(t, db)
		if len(rows) != 1 || rows[0].Succeeded != 1 || rows[0].TimedOut != 1 || rows[0].Version != 2 {
			t.Fatalf("rows = %+v", rows)
		}
	})
}

func TestFailedFlushKeepsTheCounts(t *testing.T) {
	db := testdb.OpenSQLite(t)
	recorder, _ := newTestRecorder(db, noon)
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := recorder.Flush(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("flush with a cancelled context: %v", err)
	}
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	must(t, recorder.Flush(t.Context()))
	if got := total(stored(t, db)).Succeeded; got != 2 {
		t.Fatalf("succeeded = %d, want 2", got)
	}
}

func TestCountersLeaveMemory(t *testing.T) {
	db := testdb.OpenSQLite(t)
	recorder, clock := newTestRecorder(db, noon)
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	must(t, recorder.Flush(t.Context()))
	clock.at = noon.Add(fineBucket)
	must(t, recorder.Flush(t.Context()))
	if len(recorder.counters) != 1 {
		t.Fatal("a counter left before its bucket had ended one bucket ago")
	}
	clock.at = noon.Add(2 * fineBucket)
	must(t, recorder.Flush(t.Context()))
	if len(recorder.counters) != 0 {
		t.Fatal("a stored counter of a finished bucket stayed in memory")
	}

	// The clock is set back: the bucket gets a second row, not a new state
	// of the first one.
	clock.at = noon
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	must(t, recorder.Flush(t.Context()))
	if rows := stored(t, db); len(rows) != 2 || total(rows).Succeeded != 2 {
		t.Fatalf("rows = %+v", rows)
	}

	// Counts that could not be written before their bucket may be merged
	// are given up, because writing them later could count them twice.
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	clock.at = noon.Add(writeWindow + 2*fineBucket)
	must(t, recorder.Flush(t.Context()))
	if got := total(stored(t, db)).Succeeded; got != 2 || len(recorder.counters) != 0 || recorder.lost.Load() != 1 {
		t.Fatalf("succeeded = %d, counters = %d, lost = %d", got, len(recorder.counters), recorder.lost.Load())
	}
}

func TestExpiredCountersCannotMeetAMerge(t *testing.T) {
	// The latest write of a bucket's counter must come before the earliest
	// merge of its hour, with room for clock differences.
	if margin := mergeDelay - writeWindow; margin < fineBucket {
		t.Fatalf("only %s between the last write and the first merge", margin)
	}
}

func TestCounterLimitRefusesNewCounters(t *testing.T) {
	db := testdb.OpenSQLite(t)
	recorder, _ := newTestRecorder(db, noon)
	recorder.limit = 1
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	recorder.Begin(1, 11, HTTP).Finish(Succeeded)
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	must(t, recorder.Flush(t.Context()))
	if got := total(stored(t, db)).Succeeded; got != 2 || recorder.refused.Load() != 1 {
		t.Fatalf("succeeded = %d, refused = %d", got, recorder.refused.Load())
	}
}

func TestConcurrentRequestsAndFlushesLoseNothing(t *testing.T) {
	onEachDatabase(t, func(t *testing.T, db *gorm.DB) {
		recorder, clock := newTestRecorder(db, noon)
		var requests, flushes sync.WaitGroup
		stop := make(chan struct{})
		flushes.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					if err := recorder.Flush(t.Context()); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
		for worker := range 8 {
			requests.Go(func() {
				for i := range 500 {
					recorder.Begin(1, uint64(10+(worker+i)%3), Kind(i%2)).Finish(Succeeded)
					recorder.AddBytes(1, uint64(10+(worker+i)%3), Kind(i%2), 3)
				}
			})
		}
		requests.Wait()
		close(stop)
		flushes.Wait()
		clock.at = noon.Add(time.Minute)
		must(t, recorder.Flush(t.Context()))
		if got := total(stored(t, db)); got.Succeeded != 4000 || got.Bytes != 12000 || got.Le100 != 4000 {
			t.Fatalf("total = %+v", got)
		}
	})
}

// createRotators gives workspaces 1 and 2 a rotating proxy each, 10 and 20.
func createRotators(t *testing.T, db *gorm.DB) {
	t.Helper()
	must(t, db.FirstOrCreate(&domain.Protocol{ID: 1, Name: "http"}).Error)
	for index, id := range []uint64{10, 20} {
		workspace := domain.Workspace{ID: uint(index + 1), Name: "W"}
		must(t, db.Create(&workspace).Error)
		must(t, db.Omit("Protocol", "ListenProtocol").Create(&domain.RotatingProxy{ID: id, WorkspaceID: workspace.ID, Name: "R", InstanceID: "i",
			ProtocolID: 1, ListenProtocolID: 1, ListenPort: uint16(20000 + id)}).Error)
	}
}

func row(rotator uint64, workspace uint, start time.Time, counts domain.RotatorTrafficCounts) domain.RotatorTraffic {
	return domain.RotatorTraffic{RotatorID: rotator, WorkspaceID: workspace, BucketStart: start, Segment: 5, Version: 1,
		BucketMinutes: 15, RotatorTrafficCounts: counts}
}

func TestMaintainMergesWithoutChangingWhatIsRead(t *testing.T) {
	onEachDatabase(t, func(t *testing.T, db *gorm.DB) {
		createRotators(t, db)
		store := NewStore(db)
		now := time.Date(2026, 12, 26, 13, 20, 0, 0, time.UTC)
		var rows []domain.RotatorTraffic
		for start := now.Truncate(fineBucket); start.After(now.Add(-9 * 24 * time.Hour)); start = start.Add(-fineBucket) {
			for _, kind := range []int16{0, 1} {
				r := row(10, 1, start, domain.RotatorTrafficCounts{Succeeded: 3, TimedOut: 1, Bytes: 5_000_000_000, Le250: 3})
				r.Kind = kind
				rows = append(rows, r)
			}
			other := row(20, 2, start, domain.RotatorTrafficCounts{NoProxy: 1})
			rows = append(rows, other)
		}
		must(t, db.CreateInBatches(&rows, 500).Error)

		read := func(hours int) Summary {
			view, _ := ParseRange(hours)
			summary, err := store.Summary(t.Context(), 1, view, now)
			must(t, err)
			return summary
		}
		day, week := read(24), read(168)
		if len(day.Series) != 24 || len(week.Series) != 28 {
			t.Fatalf("steps = %d and %d, want 24 and 28", len(day.Series), len(week.Series))
		}

		for range 2 { // The second run finds nothing to do.
			must(t, store.Maintain(t.Context(), now))
			if got := read(24); !reflect.DeepEqual(got, day) {
				t.Fatalf("24 h changed:\n%+v\n%+v", got, day)
			}
			if got := read(168); !reflect.DeepEqual(got, week) {
				t.Fatalf("7 d changed:\n%+v\n%+v", got, week)
			}
		}

		perLength := map[int16]int{}
		for _, r := range stored(t, db) {
			if r.RotatorID == 10 && r.Kind == 0 {
				perLength[r.BucketMinutes]++
			}
			if r.BucketStart.Before(now.Add(-retention)) {
				t.Fatalf("expired row %+v", r)
			}
		}
		// At 13:20 the quarters from 12:00 on stay, the hours from 25 December
		// 12:00 on, and the six-hour rows from 18 December 18:00 on.
		if want := (map[int16]int{15: 6, 60: 24, 360: 27}); !reflect.DeepEqual(perLength, want) {
			t.Fatalf("rows per bucket length = %v, want %v", perLength, want)
		}
	})
}

func TestMergeAddsToAnExistingRowAndSurvivesTwoLeaders(t *testing.T) {
	onEachDatabase(t, func(t *testing.T, db *gorm.DB) {
		store := NewStore(db)
		hour := time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)
		now := hour.Add(5 * time.Hour)
		for round := range 3 {
			var rows []domain.RotatorTraffic
			for rotator := range uint64(40) {
				for quarter := range 4 {
					rows = append(rows, row(rotator+1, 1, hour.Add(time.Duration(quarter)*fineBucket), domain.RotatorTrafficCounts{Succeeded: 1}))
				}
			}
			must(t, store.Write(t.Context(), rows))
			leaders := 1
			if db.Name() == "postgres" {
				leaders = 3
			}
			var running sync.WaitGroup
			for range leaders {
				running.Go(func() {
					if err := store.Maintain(t.Context(), now); err != nil {
						t.Error(err)
					}
				})
			}
			running.Wait()
			got := stored(t, db)
			if len(got) != 40 || total(got).Succeeded != int64(160*(round+1)) {
				t.Fatalf("round %d: %d rows, %d requests", round, len(got), total(got).Succeeded)
			}
		}
	})
}

func TestSummaryShowsOnlyCurrentRotatorsOfTheWorkspace(t *testing.T) {
	onEachDatabase(t, func(t *testing.T, db *gorm.DB) {
		createRotators(t, db)
		store := NewStore(db)
		now := noon
		recent := now.Truncate(fineBucket)
		from := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
		tunnel := row(10, 1, recent, domain.RotatorTrafficCounts{Succeeded: 2, Bytes: 9})
		tunnel.Kind = domain.RotatorTrafficTunnel
		must(t, store.Write(t.Context(), []domain.RotatorTraffic{
			tunnel,
			row(10, 1, recent.Add(-fineBucket), domain.RotatorTrafficCounts{Succeeded: 5, UpstreamFailed: 2, NoProxy: 1, InternalFailed: 1, TimedOut: 1}),
			row(10, 1, recent.Add(-2*fineBucket), domain.RotatorTrafficCounts{Succeeded: 7}),
			row(10, 1, from, domain.RotatorTrafficCounts{Cancelled: 4}),
			row(10, 1, from.Add(-fineBucket), domain.RotatorTrafficCounts{Succeeded: 1000}),
			row(20, 2, recent, domain.RotatorTrafficCounts{Succeeded: 1000}),
			row(99, 1, recent, domain.RotatorTrafficCounts{Succeeded: 1000}), // Deleted.
		}))
		must(t, db.Create(&[]domain.WorkspaceUsagePeriod{
			{WorkspaceID: 1, PeriodStart: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), PeriodEnd: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), ManagedBytes: 1234},
			{WorkspaceID: 1, PeriodStart: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), PeriodEnd: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), ManagedBytes: 9999},
		}).Error)

		view, _ := ParseRange(24)
		got, err := store.Summary(t.Context(), 1, view, now)
		must(t, err)
		if !got.From.Equal(from) || !got.RecentFrom.Equal(recent.Add(-fineBucket)) || got.StepSeconds != 3600 || got.MonthBytes != 1234 {
			t.Fatalf("summary = %+v", got)
		}
		wantSeries := []Step{
			{Start: time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC), Succeeded: 12, Failed: 5},
			{Start: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC), Succeeded: 2},
		}
		if !reflect.DeepEqual(got.Series, wantSeries) {
			t.Fatalf("series = %+v, want %+v", got.Series, wantSeries)
		}
		if len(got.Rotators) != 1 || got.Rotators[0].ID != 10 {
			t.Fatalf("rotators = %+v", got.Rotators)
		}
		rotator := got.Rotators[0]
		if rotator.Range.HTTP.Succeeded != 12 || rotator.Range.HTTP.Cancelled != 4 || rotator.Range.HTTP.Failed() != 5 || rotator.Range.Tunnel.Bytes != 9 {
			t.Fatalf("range = %+v %+v", rotator.Range.HTTP, rotator.Range.Tunnel)
		}
		if rotator.Recent.HTTP.Succeeded != 5 || rotator.Recent.HTTP.Failed() != 5 || rotator.Recent.Tunnel.Succeeded != 2 {
			t.Fatalf("recent = %+v %+v", rotator.Recent.HTTP, rotator.Recent.Tunnel)
		}

		empty, err := store.Summary(t.Context(), 3, view, now)
		must(t, err)
		if empty.Series == nil || empty.Rotators == nil || len(empty.Series)+len(empty.Rotators) != 0 {
			t.Fatalf("empty workspace = %+v", empty)
		}
	})
}

func TestRunWritesTheLastCountsOnShutdown(t *testing.T) {
	db := testdb.OpenSQLite(t)
	recorder, _ := newTestRecorder(db, noon)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); recorder.Run(ctx) }()
	recorder.Begin(1, 10, HTTP).Finish(Succeeded)
	cancel()
	<-done
	if got := total(stored(t, db)).Succeeded; got != 1 {
		t.Fatalf("succeeded = %d, want 1", got)
	}
}

// One request through a listener records one outcome and its bytes.
func BenchmarkRecordRequest(b *testing.B) {
	recorder := NewRecorder(nil)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			recorder.Begin(1, 10, HTTP).Answered(200)
			recorder.AddBytes(1, 10, HTTP, 512)
		}
	})
}

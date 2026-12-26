package rotatortraffic

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
)

// The bucket lengths. Each is a multiple of the one before, and hourly and
// six-hour buckets are the steps of the 24-hour and seven-day views.
const (
	fineBucket   = 15 * time.Minute
	hourBucket   = time.Hour
	coarseBucket = 6 * time.Hour

	// mergeDelay is how long after an hour ended its 15-minute rows are
	// merged. It leaves room for late writes and for clock differences
	// between instances.
	mergeDelay = time.Hour
	// hourlyFor is how long after a six-hour bucket ended its hourly rows
	// stay. The 24-hour view reads hours up to 24 hours back.
	hourlyFor = 25 * time.Hour
	retention = 8 * 24 * time.Hour

	readTimeout = 2 * time.Second
)

func minutes(bucket time.Duration) int16 { return int16(bucket / time.Minute) }

// Store owns the rotator_traffic SQL. It holds the pool handle and opens its
// own transactions.
type Store struct {
	db *gorm.DB
}

// NewStore returns a Store on the pool handle db.
func NewStore(db *gorm.DB) *Store { return &Store{db: db} }

func keyColumns() []clause.Column {
	return []clause.Column{{Name: "rotator_id"}, {Name: "bucket_start"}, {Name: "segment"}, {Name: "bucket_minutes"}, {Name: "kind"}}
}

func countColumns() []string {
	return []string{
		"bytes", "succeeded", "http_4xx", "http_5xx", "no_proxy", "upstream_failed", "timed_out", "internal_failed", "cancelled",
		"le_100", "le_250", "le_500", "le_1000", "le_2500", "le_5000", "le_10000", "gt_10000",
	}
}

// Write stores rows with absolute counts. A row replaces an earlier version of
// itself and never a later one, so repeated and late writes are harmless.
func (s *Store) Write(ctx context.Context, rows []domain.RotatorTraffic) error {
	if len(rows) == 0 {
		return nil
	}
	return s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   keyColumns(),
		DoUpdates: clause.AssignmentColumns(append(countColumns(), "version")),
		Where:     clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: "excluded.version > rotator_traffic.version"}}},
	}).Create(&rows).Error
}

// Maintain merges finished buckets into longer ones and deletes expired ones.
func (s *Store) Maintain(ctx context.Context, now time.Time) error {
	for _, step := range []struct {
		from, to time.Duration
		delay    time.Duration
	}{{fineBucket, hourBucket, mergeDelay}, {hourBucket, coarseBucket, hourlyFor}} {
		for {
			merged, err := s.mergeOldest(ctx, step.from, step.to, now.Add(-step.delay))
			if err != nil {
				return fmt.Errorf("merge rotator traffic into %s buckets: %w", step.to, err)
			}
			if !merged {
				break
			}
		}
	}
	lengths := []int16{minutes(fineBucket), minutes(hourBucket), minutes(coarseBucket)}
	if err := s.db.WithContext(ctx).Where("bucket_minutes IN ? AND bucket_start < ?", lengths, now.UTC().Add(-retention)).
		Delete(&domain.RotatorTraffic{}).Error; err != nil {
		return fmt.Errorf("delete expired rotator traffic: %w", err)
	}
	return nil
}

type mergeKey struct {
	rotatorID   uint64
	workspaceID uint
	kind        int16
}

// mergeOldest replaces the rows of the oldest finished target bucket by one
// row per rotating proxy and kind. The rows it deletes are the ones it adds
// up, so two instances that merge the same bucket cannot count a row twice.
func (s *Store) mergeOldest(ctx context.Context, from, to time.Duration, endedBefore time.Time) (bool, error) {
	merged := false
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var oldest []domain.RotatorTraffic
		if err := tx.Select("bucket_start").Where("bucket_minutes = ? AND bucket_start < ?", minutes(from), endedBefore.UTC().Truncate(to)).
			Order("bucket_start").Limit(1).Find(&oldest).Error; err != nil || len(oldest) == 0 {
			return err
		}
		start := oldest[0].BucketStart.UTC().Truncate(to)

		var rows []domain.RotatorTraffic
		if err := tx.Clauses(clause.Returning{}).Where("bucket_minutes = ? AND bucket_start >= ? AND bucket_start < ?", minutes(from), start, start.Add(to)).
			Delete(&rows).Error; err != nil {
			return err
		}
		sums := make(map[mergeKey]int)
		targets := make([]domain.RotatorTraffic, 0)
		for _, row := range rows {
			key := mergeKey{row.RotatorID, row.WorkspaceID, row.Kind}
			index, found := sums[key]
			if !found {
				index = len(targets)
				sums[key] = index
				targets = append(targets, domain.RotatorTraffic{RotatorID: row.RotatorID, BucketStart: start,
					WorkspaceID: row.WorkspaceID, BucketMinutes: minutes(to), Kind: row.Kind})
			}
			targets[index].Add(row.RotatorTrafficCounts)
		}
		merged = true
		if len(targets) == 0 {
			return nil
		}
		// A merged row exists already when an instance wrote this bucket
		// after its first merge, for example after its clock was set back.
		add := make(map[string]any, len(countColumns()))
		for _, column := range countColumns() {
			add[column] = gorm.Expr("rotator_traffic." + column + " + excluded." + column)
		}
		return tx.Clauses(clause.OnConflict{Columns: keyColumns(), DoUpdates: clause.Assignments(add)}).
			CreateInBatches(&targets, flushBatchSize).Error
	})
	return merged && err == nil, err
}

// Step is one bar of the traffic chart.
type Step struct {
	Start     time.Time `json:"start"`
	Succeeded int64     `json:"succeeded"`
	Failed    int64     `json:"failed"`
}

// ByKind splits counts by how clients used the rotating proxy. A kind that
// was not used is nil.
type ByKind struct {
	HTTP   *domain.RotatorTrafficCounts `json:"http"`
	Tunnel *domain.RotatorTrafficCounts `json:"tunnel"`
}

func (b *ByKind) add(kind int16, counts domain.RotatorTrafficCounts) {
	target := &b.HTTP
	if kind == domain.RotatorTrafficTunnel {
		target = &b.Tunnel
	}
	if *target == nil {
		*target = &domain.RotatorTrafficCounts{}
	}
	(*target).Add(counts)
}

// Rotator is the traffic of one rotating proxy: over the whole range, and
// since the start of the previous 15-minute bucket.
type Rotator struct {
	ID     uint64 `json:"id"`
	Range  ByKind `json:"range"`
	Recent ByKind `json:"recent"`
}

// Summary is a workspace's recorded traffic. Series and Rotators cover the
// workspace's current rotating proxies and leave out steps and rotating
// proxies without traffic. MonthBytes also includes deleted ones.
type Summary struct {
	From        time.Time `json:"from"`
	To          time.Time `json:"to"`
	StepSeconds int64     `json:"stepSeconds"`
	RecentFrom  time.Time `json:"recentFrom"`
	MonthBytes  uint64    `json:"monthBytes"`
	Series      []Step    `json:"series"`
	Rotators    []Rotator `json:"rotators"`
}

// Range is a time range the API offers.
type Range struct {
	step  time.Duration
	steps int
}

// ParseRange returns the range for a number of hours, 24 or 168.
func ParseRange(hours int) (Range, bool) {
	switch hours {
	case 24:
		return Range{step: hourBucket, steps: 24}, true
	case 168:
		return Range{step: coarseBucket, steps: 28}, true
	}
	return Range{}, false
}

// Summary reads a workspace's traffic from one snapshot of the database.
func (s *Store) Summary(ctx context.Context, workspaceID uint, view Range, now time.Time) (Summary, error) {
	now = now.UTC()
	summary := Summary{
		From:        now.Truncate(view.step).Add(-time.Duration(view.steps-1) * view.step),
		To:          now,
		StepSeconds: int64(view.step / time.Second),
		RecentFrom:  now.Truncate(fineBucket).Add(-fineBucket),
		Series:      []Step{},
		Rotators:    []Rotator{},
	}
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if pg.IsPostgresDialect(tx) {
			if err := tx.Exec("SELECT set_config('statement_timeout', ?, true)", fmt.Sprint(readTimeout.Milliseconds())).Error; err != nil {
				return err
			}
		}
		current := func() *gorm.DB {
			return tx.Table("rotator_traffic AS t").
				Joins("JOIN rotating_proxies r ON r.id = t.rotator_id AND r.workspace_id = t.workspace_id").
				Where("t.workspace_id = ? AND t.bucket_start >= ?", workspaceID, summary.From)
		}

		var buckets []struct {
			BucketStart time.Time
			Succeeded   int64
			Failed      int64
		}
		if err := current().Select("t.bucket_start, SUM(t.succeeded) AS succeeded, SUM(t.no_proxy + t.upstream_failed + t.timed_out + t.internal_failed) AS failed").
			Group("t.bucket_start").Order("t.bucket_start").Scan(&buckets).Error; err != nil {
			return err
		}
		for _, bucket := range buckets {
			if bucket.Succeeded == 0 && bucket.Failed == 0 {
				continue
			}
			start := bucket.BucketStart.UTC().Truncate(view.step)
			if last := len(summary.Series) - 1; last < 0 || !summary.Series[last].Start.Equal(start) {
				summary.Series = append(summary.Series, Step{Start: start})
			}
			step := &summary.Series[len(summary.Series)-1]
			step.Succeeded += bucket.Succeeded
			step.Failed += bucket.Failed
		}

		selection := "t.rotator_id, t.kind, CASE WHEN t.bucket_start >= ? THEN 1 ELSE 0 END AS recent"
		for _, column := range countColumns() {
			selection += ", CAST(SUM(t." + column + ") AS BIGINT) AS " + column
		}
		var totals []struct {
			RotatorID uint64
			Kind      int16
			Recent    int
			domain.RotatorTrafficCounts
		}
		if err := current().Select(selection, summary.RecentFrom).Group("1, 2, 3").Order("1").Scan(&totals).Error; err != nil {
			return err
		}
		for _, row := range totals {
			if last := len(summary.Rotators) - 1; last < 0 || summary.Rotators[last].ID != row.RotatorID {
				summary.Rotators = append(summary.Rotators, Rotator{ID: row.RotatorID})
			}
			rotator := &summary.Rotators[len(summary.Rotators)-1]
			rotator.Range.add(row.Kind, row.RotatorTrafficCounts)
			if row.Recent == 1 {
				rotator.Recent.add(row.Kind, row.RotatorTrafficCounts)
			}
		}

		month := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		return tx.Model(&domain.WorkspaceUsagePeriod{}).Where("workspace_id = ? AND period_start = ?", workspaceID, month).
			Select("COALESCE(MAX(managed_bytes), 0)").Scan(&summary.MonthBytes).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Summary{}, fmt.Errorf("read rotator traffic: %w", err)
	}
	return summary, nil
}

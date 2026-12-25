package dashboard

import (
	"context"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"

	"gorm.io/gorm"
)

const (
	// MaxAliveHistoryDays bounds the rows one history read scans: about 144
	// readings a day.
	MaxAliveHistoryDays = 90
	// aliveHistorySpans is how many equal spans a history is thinned to. The
	// span of one or two days is shorter than the ten minutes between
	// readings, so short histories keep every regular reading.
	aliveHistorySpans = 360
)

// AliveHistory returns the workspace's recorded alive counts of the last days
// (1 to MaxAliveHistoryDays), oldest first. A longer history keeps the last
// reading of each span, so every point is a count that was recorded at that
// time, never an average. The spans are aligned to the epoch: a point stays
// where it is as the window moves.
func (s *Service) AliveHistory(ctx context.Context, workspaceID uint, days int) ([]dto.ProxySnapshotEntry, error) {
	return s.store.aliveHistory(ctx, workspaceID, min(max(days, 1), MaxAliveHistoryDays))
}

func (st *Store) aliveHistory(ctx context.Context, workspaceID uint, days int) ([]dto.ProxySnapshotEntry, error) {
	span := float64(days) * (24 * time.Hour).Seconds() / aliveHistorySpans
	entries := make([]dto.ProxySnapshotEntry, 0, aliveHistorySpans+2)
	err := st.readOnly(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT DISTINCT ON (span) count, created_at AS recorded_at
FROM (SELECT id, count, created_at, floor(EXTRACT(EPOCH FROM created_at)::float8 / ?::float8) AS span
	FROM proxy_snapshots
	WHERE workspace_id = ? AND metric = ? AND created_at >= now() - make_interval(days => ?)) readings
ORDER BY span ASC, created_at DESC, id DESC`,
			span, workspaceID, domain.ProxySnapshotMetricAlive, days).Scan(&entries).Error
	})
	return entries, err
}

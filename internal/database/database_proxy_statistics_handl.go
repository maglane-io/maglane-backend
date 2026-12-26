package database

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maglane/internal/domain"
	"maglane/internal/evidence"
	"maglane/internal/platform/pg"
	"maglane/internal/readmodel"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var proxyStatisticsCache = struct {
	fieldCount atomic.Int32
	mu         sync.RWMutex
	byDB       map[*sql.DB]map[evidence.CheckerConfigKey]int32
}{}

func CalculateProxyStatisticBatchSize(statCount int) int {
	if statCount <= 0 {
		return 0
	}

	numFields := proxyStatisticColumnCount()
	if numFields <= 0 {
		return minBatchSize
	}

	maxPossibleBatchSize := MaxParamsPerBatch / numFields
	if maxPossibleBatchSize < 1 {
		maxPossibleBatchSize = 1
	}

	batchSize := maxPossibleBatchSize
	if batchSize < minBatchSize {
		batchSize = minBatchSize
	}
	if batchSize > statCount {
		batchSize = statCount
	}

	return batchSize
}

func proxyStatisticColumnCount() int {
	if count := proxyStatisticsCache.fieldCount.Load(); count > 0 {
		return int(count)
	}

	if pg.DB == nil {
		log.Error("Failed to determine proxy statistics batch size: database not initialised")
		return 0
	}

	numFields, err := getNumDatabaseFields(domain.ProxyStatistic{}, pg.DB)
	if err != nil || numFields == 0 {
		log.Error("Failed to determine proxy statistics batch size", "error", err)
		return 0
	}

	proxyStatisticsCache.fieldCount.Store(int32(numFields))
	return numFields
}

// InsertProxyStatistics commits accepted history, replay identities, latest
// evidence, reputation-refresh requests and workspace usage in one transaction.
// Stream replays are filtered before any of those side effects. Nil means the
// transaction succeeded or there was nothing new to write. Filter/source read
// models are notified after commit and may still lag when this call returns.
func InsertProxyStatistics(ctx context.Context, statistics []domain.ProxyStatistic, batchSize int) error {
	if len(statistics) == 0 {
		return nil
	}

	if pg.DB == nil {
		return fmt.Errorf("proxy statistics: database connection was not initialised")
	}

	db := pg.DB
	if ctx != nil {
		db = db.WithContext(ctx)
	}

	var proxyIDs []uint64
	var committedConfigs map[evidence.CheckerConfigKey]int32
	sqlDB, _ := db.DB()
	if err := db.Transaction(func(tx *gorm.DB) error {
		accepted, err := acceptProxyStatisticEvents(tx, statistics)
		if err != nil || len(accepted) == 0 {
			return err
		}
		presetConfigs := lookupCachedCheckerConfigIDs(sqlDB, accepted)
		configIDs, err := evidence.PrepareProxyStatisticsForInsert(tx, accepted, presetConfigs)
		if err != nil {
			return err
		}
		committedConfigs = configIDs
		if batchSize <= 0 {
			batchSize = CalculateProxyStatisticBatchSize(len(accepted))
		}
		if err := tx.CreateInBatches(&accepted, batchSize).Error; err != nil {
			return err
		}
		latestEntries, legacyProxyIDs := latestProxyStatusEntries(accepted, configIDs)
		if err := upsertProxyLatestStatistics(tx, latestEntries); err != nil {
			return err
		}
		var minCreatedByProxy map[uint64]time.Time
		proxyIDs, minCreatedByProxy = collectProxyReputationRefreshTargets(accepted)
		if err := queueProxyReputationRefreshWithMinTimes(tx, proxyIDs, minCreatedByProxy); err != nil {
			return err
		}
		// Usage rows are shared by every route in a workspace and by imports.
		// Acquire them after the larger writes. Keep the legacy aggregate after
		// this barrier: its next statement must see a prior writer's newly
		// committed protocol results, including when no refresh table exists.
		if err := recordWorkspaceCheckUsage(tx, accepted); err != nil {
			return err
		}
		return upsertProxyOverallStatuses(tx, legacyProxyIDs)
	}); err != nil {
		return err
	}

	storeCachedCheckerConfigIDs(sqlDB, committedConfigs)
	readmodel.QueueReadModelRefreshForProxyIDs(proxyIDs)
	return nil
}

// acceptProxyStatisticEvents returns only newly accepted stream events and
// identity-free memory results. The caller must use the same transaction for
// acceptance and every result side effect; otherwise a failed write could make
// a replay look committed. Stream floors also reject old events after individual
// ledger rows have been retired, so pruning cannot re-enable historical replay.
func acceptProxyStatisticEvents(tx *gorm.DB, statistics []domain.ProxyStatistic) ([]domain.ProxyStatistic, error) {
	type eventKey struct{ stream, id string }
	events := make([]domain.ProxyStatisticEvent, 0, len(statistics))
	seen := make(map[eventKey]struct{}, len(statistics))
	for _, stat := range statistics {
		if stat.EventID == "" {
			continue // The in-memory fallback has no replayable stream identity.
		}
		key := eventKey{stat.EventStream, stat.EventID}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		events = append(events, domain.ProxyStatisticEvent{Stream: key.stream, EventID: key.id, SortID: ProxyStatisticEventSortID(key.id)})
	}
	if len(events) == 0 {
		return statistics, nil
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].Stream != events[j].Stream {
			return events[i].Stream < events[j].Stream
		}
		return events[i].EventID < events[j].EventID
	})
	streams := make([]domain.ProxyStatisticStream, 0)
	streamIDs := make([]string, 0)
	for _, event := range events {
		if len(streamIDs) == 0 || streamIDs[len(streamIDs)-1] != event.Stream {
			streams = append(streams, domain.ProxyStatisticStream{Stream: event.Stream})
			streamIDs = append(streamIDs, event.Stream)
		}
	}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&streams).Error; err != nil {
		return nil, err
	}

	acceptedKeys := make(map[eventKey]struct{}, len(events))
	for start := 0; start < len(events); start += 1000 {
		chunk := events[start:min(start+1000, len(events))]
		values := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*4+1)
		for i, event := range chunk {
			values[i] = "(?, ?, ?, ?)"
			if pg.IsPostgresDialector(tx) {
				values[i] = "(?, ?, ?, ?::timestamptz)"
			}
			args = append(args, event.Stream, event.EventID, event.SortID, time.Now().UTC())
		}
		var inserted []domain.ProxyStatisticEvent
		lock := ""
		if pg.IsPostgresDialector(tx) {
			lock = " FOR SHARE"
		}
		// Lock floors inside the existing ledger insert. Retirement cannot
		// delete an identity while an ingestion transaction accepts its replay.
		query := "WITH incoming(stream, event_id, sort_id, created_at) AS (VALUES " + strings.Join(values, ",") +
			"), floors AS (SELECT stream, replay_before FROM proxy_statistic_streams WHERE stream IN ? ORDER BY stream" + lock + ") " +
			"INSERT INTO proxy_statistic_events (stream, event_id, sort_id, created_at) SELECT i.stream, i.event_id, i.sort_id, i.created_at " +
			"FROM incoming i JOIN floors f ON f.stream = i.stream WHERE i.sort_id = '' OR i.sort_id >= f.replay_before " +
			"ON CONFLICT (stream, event_id) DO NOTHING RETURNING stream, event_id, created_at"
		args = append(args, streamIDs)
		if err := tx.Raw(query, args...).Scan(&inserted).Error; err != nil {
			return nil, err
		}
		for _, event := range inserted {
			acceptedKeys[eventKey{event.Stream, event.EventID}] = struct{}{}
		}
	}
	accepted := make([]domain.ProxyStatistic, 0, len(statistics))
	for _, stat := range statistics {
		key := eventKey{stat.EventStream, stat.EventID}
		if stat.EventID != "" {
			if _, exists := acceptedKeys[key]; !exists {
				continue
			}
			delete(acceptedKeys, key)
		}
		accepted = append(accepted, stat)
	}
	return accepted, nil
}

func lookupCachedCheckerConfigIDs(sqlDB *sql.DB, statistics []domain.ProxyStatistic) map[evidence.CheckerConfigKey]int32 {
	if sqlDB == nil {
		return nil
	}
	proxyStatisticsCache.mu.RLock()
	entries := proxyStatisticsCache.byDB[sqlDB]
	if len(entries) == 0 {
		proxyStatisticsCache.mu.RUnlock()
		return nil
	}
	var preset map[evidence.CheckerConfigKey]int32
	for i := range statistics {
		for _, ev := range statistics[i].CheckEvidence {
			if ev.WorkspaceID == 0 {
				continue
			}
			key := evidence.CheckerConfigKey{WorkspaceID: ev.WorkspaceID, ConfigKey: ev.ConfigKey}
			if preset != nil {
				if _, ok := preset[key]; ok {
					continue
				}
			}
			if id := entries[key]; id > 0 {
				if preset == nil {
					preset = make(map[evidence.CheckerConfigKey]int32)
				}
				preset[key] = id
			}
		}
	}
	proxyStatisticsCache.mu.RUnlock()
	return preset
}

func storeCachedCheckerConfigIDs(sqlDB *sql.DB, resolved map[evidence.CheckerConfigKey]int32) {
	if sqlDB == nil || len(resolved) == 0 {
		return
	}
	proxyStatisticsCache.mu.Lock()
	defer proxyStatisticsCache.mu.Unlock()
	if proxyStatisticsCache.byDB == nil || len(proxyStatisticsCache.byDB) > 16 {
		proxyStatisticsCache.byDB = make(map[*sql.DB]map[evidence.CheckerConfigKey]int32, 4)
	}
	entries := proxyStatisticsCache.byDB[sqlDB]
	if entries == nil || len(entries)+len(resolved) > 65536 {
		entries = make(map[evidence.CheckerConfigKey]int32, len(resolved))
		proxyStatisticsCache.byDB[sqlDB] = entries
	}
	for k, id := range resolved {
		if k.WorkspaceID > 0 && id > 0 {
			entries[k] = id
		}
	}
}

func collectProxyReputationRefreshTargets(statistics []domain.ProxyStatistic) ([]uint64, map[uint64]time.Time) {
	if len(statistics) == 0 {
		return nil, nil
	}

	minCreatedByProxy := make(map[uint64]time.Time, len(statistics))
	proxyIDs := make([]uint64, 0, len(statistics))
	for _, stat := range statistics {
		if stat.ProxyID == 0 {
			continue
		}
		ts := stat.CreatedAt.UTC().Truncate(time.Microsecond)
		existing, seen := minCreatedByProxy[stat.ProxyID]
		if !seen {
			proxyIDs = append(proxyIDs, stat.ProxyID)
			minCreatedByProxy[stat.ProxyID] = ts
			continue
		}
		if !ts.IsZero() && (existing.IsZero() || ts.Before(existing)) {
			minCreatedByProxy[stat.ProxyID] = ts
		}
	}
	return proxyIDs, minCreatedByProxy
}

func collectProxyIDsFromStatistics(statistics []domain.ProxyStatistic) []uint64 {
	if len(statistics) == 0 {
		return nil
	}

	seen := make(map[uint64]struct{}, len(statistics))
	proxyIDs := make([]uint64, 0, len(statistics))
	for _, stat := range statistics {
		if stat.ProxyID == 0 {
			continue
		}
		if _, exists := seen[stat.ProxyID]; exists {
			continue
		}
		seen[stat.ProxyID] = struct{}{}
		proxyIDs = append(proxyIDs, stat.ProxyID)
	}
	return proxyIDs
}

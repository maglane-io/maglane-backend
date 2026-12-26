package database

import (
	"fmt"
	"sort"
	"time"

	"maglane/internal/domain"
	"maglane/internal/evidence"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type proxyProtocolKey struct {
	WorkspaceID uint
	ConfigID    int32
	ProxyID     uint64
	ProtocolID  int
}

func updateProxyStatusCaches(tx *gorm.DB, stats []domain.ProxyStatistic) error {
	if tx == nil {
		return fmt.Errorf("proxy status: database connection was not initialised")
	}

	configIDs, err := resolveStatEvidenceConfigIDs(tx, stats)
	if err != nil {
		return err
	}
	latestEntries, proxyIDs := latestProxyStatusEntries(stats, configIDs)
	if len(latestEntries) == 0 {
		return nil
	}

	if err := upsertProxyLatestStatistics(tx, latestEntries); err != nil {
		return err
	}

	if len(proxyIDs) == 0 {
		return nil
	}

	return upsertProxyOverallStatuses(tx, proxyIDs)
}

func resolveStatEvidenceConfigIDs(tx *gorm.DB, stats []domain.ProxyStatistic) (map[evidence.CheckerConfigKey]int32, error) {
	var keys []evidence.CheckerConfigKey
	for i := range stats {
		for _, ev := range stats[i].CheckEvidence {
			if ev.WorkspaceID != 0 && ev.ConfigKey != "" {
				keys = append(keys, evidence.CheckerConfigKey{WorkspaceID: ev.WorkspaceID, ConfigKey: ev.ConfigKey})
			}
		}
	}
	return evidence.EnsureCheckerConfigIDs(tx, keys)
}

func latestProxyStatusEntries(stats []domain.ProxyStatistic, configIDs map[evidence.CheckerConfigKey]int32) ([]domain.ProxyLatestStatistic, []uint64) {
	if len(stats) == 0 {
		return nil, nil
	}

	now := time.Now().UTC()
	latest := make(map[proxyProtocolKey]domain.ProxyLatestStatistic, len(stats))
	proxyIDSet := make(map[uint64]struct{}, len(stats))

	for _, stat := range stats {
		if stat.ProxyID == 0 || stat.ProtocolID == 0 {
			continue
		}

		checkedAt := stat.CreatedAt
		if checkedAt.IsZero() {
			checkedAt = now
		}

		key := proxyProtocolKey{
			ProxyID:    stat.ProxyID,
			ProtocolID: stat.ProtocolID,
		}
		entry := domain.ProxyLatestStatistic{
			TransportProtocol: stat.TransportProtocol,
			ProxyID:           stat.ProxyID,
			ProtocolID:        stat.ProtocolID,
			Alive:             stat.Alive,
			StatisticID:       stat.ID,
			ResponseTime:      stat.ResponseTime,
			Attempt:           stat.Attempt,
			LevelID:           stat.LevelID,
			JudgeID:           stat.JudgeID,
			CheckedAt:         checkedAt,
		}

		if len(stat.CheckEvidence) == 0 {
			if existing, ok := latest[key]; !ok || isNewerLatestStat(entry, existing) {
				latest[key] = entry
			}
			proxyIDSet[stat.ProxyID] = struct{}{}
		}
		for _, ev := range stat.CheckEvidence {
			if ev.WorkspaceID == 0 || ev.ConfigKey == "" {
				continue
			}
			cfgID := configIDs[evidence.CheckerConfigKey{WorkspaceID: ev.WorkspaceID, ConfigKey: ev.ConfigKey}]
			if cfgID <= 0 {
				continue
			}
			scopedKey := proxyProtocolKey{ProxyID: stat.ProxyID, ProtocolID: stat.ProtocolID, WorkspaceID: ev.WorkspaceID, ConfigID: cfgID}
			scoped := entry
			scoped.WorkspaceID, scoped.ConfigID, scoped.ConfigKey, scoped.Alive = ev.WorkspaceID, cfgID, ev.ConfigKey, ev.Alive
			if existing, ok := latest[scopedKey]; !ok || isNewerLatestStat(scoped, existing) {
				latest[scopedKey] = scoped
			}
		}
	}

	if len(latest) == 0 {
		return nil, nil
	}

	entries := make([]domain.ProxyLatestStatistic, 0, len(latest))
	for _, entry := range latest {
		entries = append(entries, entry)
	}
	// Concurrent batches may overlap after stream reclaim. Use the conflict-key
	// order rather than map iteration order when acquiring latest-row locks.
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.WorkspaceID != b.WorkspaceID {
			return a.WorkspaceID < b.WorkspaceID
		}
		if a.ConfigID != b.ConfigID {
			return a.ConfigID < b.ConfigID
		}
		if a.ProxyID != b.ProxyID {
			return a.ProxyID < b.ProxyID
		}
		return a.ProtocolID < b.ProtocolID
	})

	proxyIDs := make([]uint64, 0, len(proxyIDSet))
	for id := range proxyIDSet {
		proxyIDs = append(proxyIDs, id)
	}
	sort.Slice(proxyIDs, func(i, j int) bool { return proxyIDs[i] < proxyIDs[j] })

	return entries, proxyIDs
}

func isNewerLatestStat(candidate domain.ProxyLatestStatistic, existing domain.ProxyLatestStatistic) bool {
	if candidate.CheckedAt.After(existing.CheckedAt) {
		return true
	}
	if candidate.CheckedAt.Before(existing.CheckedAt) {
		return false
	}
	return candidate.StatisticID > existing.StatisticID
}

func upsertProxyLatestStatistics(tx *gorm.DB, entries []domain.ProxyLatestStatistic) error {
	if len(entries) == 0 {
		return nil
	}

	if len(entries) >= 32 && pg.IsPostgresDialect(tx) {
		n := len(entries)
		workspaceIDs := make([]uint64, n)
		configIDs := make([]int32, n)
		judgeIDs := make([]int32, n)
		proxyIDs := make([]uint64, n)
		statisticIDs := make([]uint64, n)
		checkedAt := make([]time.Time, n)
		responseTimes := make([]int32, n)
		protocolIDs := make([]int16, n)
		levelIDs := make([]*int16, n)
		attempts := make([]int16, n)
		alives := make([]bool, n)
		transports := make([]string, n)

		for i := range entries {
			e := &entries[i]
			workspaceIDs[i] = uint64(e.WorkspaceID)
			configIDs[i] = e.ConfigID
			judgeIDs[i] = int32(e.JudgeID)
			proxyIDs[i] = e.ProxyID
			statisticIDs[i] = e.StatisticID
			checkedAt[i] = e.CheckedAt
			responseTimes[i] = int32(e.ResponseTime)
			protocolIDs[i] = int16(e.ProtocolID)
			if e.LevelID != nil {
				v := int16(*e.LevelID)
				levelIDs[i] = &v
			}
			attempts[i] = int16(e.Attempt)
			alives[i] = e.Alive
			transports[i] = e.TransportProtocol
		}

		return tx.Exec(`
			INSERT INTO proxy_latest_statistics (
				workspace_id, config_id, judge_id, proxy_id, statistic_id,
				checked_at, response_time, protocol_id, level_id, attempt,
				alive, transport_protocol
			)
			SELECT
				v.workspace_id, v.config_id, v.judge_id, v.proxy_id, v.statistic_id,
				v.checked_at, v.response_time, v.protocol_id, v.level_id, v.attempt,
				v.alive, v.transport_protocol
			FROM unnest(
				?::bigint[], ?::integer[], ?::integer[], ?::bigint[], ?::bigint[],
				?::timestamptz[], ?::integer[], ?::smallint[], ?::smallint[], ?::smallint[],
				?::boolean[], ?::varchar[]
			) AS v(
				workspace_id, config_id, judge_id, proxy_id, statistic_id,
				checked_at, response_time, protocol_id, level_id, attempt,
				alive, transport_protocol
			)
			ON CONFLICT (workspace_id, config_id, proxy_id, protocol_id) DO UPDATE SET
				transport_protocol = excluded.transport_protocol,
				alive = excluded.alive,
				statistic_id = excluded.statistic_id,
				response_time = excluded.response_time,
				attempt = excluded.attempt,
				level_id = excluded.level_id,
				judge_id = excluded.judge_id,
				checked_at = excluded.checked_at
			WHERE excluded.checked_at > proxy_latest_statistics.checked_at
			   OR (excluded.checked_at = proxy_latest_statistics.checked_at
			       AND excluded.statistic_id > proxy_latest_statistics.statistic_id)
		`,
			pg.Uint64Array(workspaceIDs),
			pg.Int32Array(configIDs),
			pg.Int32Array(judgeIDs),
			pg.Uint64Array(proxyIDs),
			pg.Uint64Array(statisticIDs),
			pg.TimestamptzArray(checkedAt),
			pg.Int32Array(responseTimes),
			pg.Int16Array(protocolIDs),
			pg.NullableInt16Array(levelIDs),
			pg.Int16Array(attempts),
			pg.BoolArray(alives),
			pg.TextArray(transports),
		).Error
	}

	return tx.Clauses(clause.OnConflict{
		Columns: []clause.Column{
			{Name: "workspace_id"},
			{Name: "config_id"},
			{Name: "proxy_id"},
			{Name: "protocol_id"},
		},
		DoUpdates: clause.Assignments(map[string]interface{}{
			"transport_protocol": gorm.Expr("excluded.transport_protocol"),
			"alive":              gorm.Expr("excluded.alive"),
			"statistic_id":       gorm.Expr("excluded.statistic_id"),
			"response_time":      gorm.Expr("excluded.response_time"),
			"attempt":            gorm.Expr("excluded.attempt"),
			"level_id":           gorm.Expr("excluded.level_id"),
			"judge_id":           gorm.Expr("excluded.judge_id"),
			"checked_at":         gorm.Expr("excluded.checked_at"),
		}),
		Where: clause.Where{Exprs: []clause.Expression{
			clause.Expr{
				SQL: "excluded.checked_at > proxy_latest_statistics.checked_at OR " +
					"(excluded.checked_at = proxy_latest_statistics.checked_at AND " +
					"excluded.statistic_id > proxy_latest_statistics.statistic_id)",
			},
		}},
	}).CreateInBatches(entries, 3000).Error
}

func upsertProxyOverallStatuses(tx *gorm.DB, proxyIDs []uint64) error {
	if len(proxyIDs) == 0 {
		return nil
	}

	query := `
INSERT INTO proxy_overall_statuses (proxy_id, overall_alive, last_checked_at, created_at, updated_at)
SELECT
	pls.proxy_id,
	CASE WHEN MAX(CASE WHEN pls.alive THEN 1 ELSE 0 END) > 0 THEN TRUE ELSE FALSE END AS overall_alive,
	MAX(pls.checked_at) AS last_checked_at,
	CURRENT_TIMESTAMP,
	CURRENT_TIMESTAMP
FROM proxy_latest_statistics pls
WHERE pls.proxy_id IN ? AND pls.workspace_id = 0
GROUP BY pls.proxy_id
ORDER BY pls.proxy_id
ON CONFLICT (proxy_id) DO UPDATE
SET overall_alive = excluded.overall_alive,
	last_checked_at = excluded.last_checked_at,
	updated_at = CURRENT_TIMESTAMP;
`

	return tx.Exec(query, proxyIDs).Error
}

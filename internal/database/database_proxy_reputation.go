package database

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
	"maglane/internal/support"
	"maglane/internal/support/reputation"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	reputationSampleLimit     = 20
	reputationDefaultProtocol = "unknown"
	// PostgreSQL allows at most 65535 bind parameters per query, so keep slices below that.
	reputationBatchSize = 60000
	// Each upsert touches roughly 7 columns plus conflict updates, so keep batches small.
	reputationUpsertBatchSize = 4000
	// Compact binary window encoding header + per-sample byte size.
	reputationWindowFormatVersion = byte(1)
	reputationWindowSampleBytes   = 19 // 8B unix_micro + 8B stat_id + 2B response_ms + 1B flags
	// Matches proxy_statistics retention settings in internal/jobs/runtime.
	envProxyStatisticsRetentionDays     = "PROXY_STATISTICS_RETENTION_DAYS"
	defaultProxyStatisticsRetentionDays = 30
)

type reputationWindowSample struct {
	CreatedAt     time.Time
	StatID        uint64
	ResponseMS    uint16
	Alive         bool
	AnonymityRank int16
}

type protocolWindowSamples struct {
	ProtocolID int
	Samples    []reputationWindowSample
}

type protocolSampleSummary struct {
	Protocol      string
	TotalChecks   int
	SuccessChecks int
	LatestCheck   time.Time
	EarliestCheck time.Time
	LatestSuccess *time.Time
	BestAnonymity string
	ResponseTimes []uint16
}

type proxyReputationInput struct {
	ProxyID            uint64
	EstimatedType      string
	FailureStreak      uint16
	Protocols          []protocolSampleSummary
	AbuseIPDB          *domain.AbuseIPDBCheck
	HasWindow          bool
	WindowDirty        bool
	WatermarkCreatedAt time.Time
	WatermarkStatID    uint64
	WindowProtocols    []protocolWindowSamples
}

type reputationSample struct {
	ProxyID    uint64
	Protocol   string
	Alive      bool
	ResponseMS uint16
	CreatedAt  time.Time
	Level      string
}

type proxyReputationSummary struct {
	Protocol   string
	Reputation domain.ProxyReputation
	Score      float64
	Label      string
	Metrics    reputation.Metrics
}

type overallComponentSignal struct {
	Score   float64 `json:"score"`
	Label   string  `json:"label"`
	Checks  int     `json:"checks"`
	Success int     `json:"success"`
}

type overallAbuseSignal struct {
	AbuseConfidenceScore int        `json:"abuse_confidence_score"`
	ReputationScore      float64    `json:"reputation_score"`
	CheckedAt            time.Time  `json:"checked_at"`
	TotalReports         int        `json:"total_reports"`
	NumDistinctUsers     int        `json:"num_distinct_users"`
	UsageType            string     `json:"usage_type"`
	ISP                  string     `json:"isp"`
	Domain               string     `json:"domain"`
	CountryCode          string     `json:"country_code"`
	IsWhitelisted        *bool      `json:"is_whitelisted"`
	IsTor                bool       `json:"is_tor"`
	Weight               float64    `json:"weight"`
	LastReportedAt       *time.Time `json:"last_reported_at,omitempty"`
}

type overallSignalPayload struct {
	Components map[string]overallComponentSignal `json:"components"`
	Combined   reputation.SignalValues           `json:"combined"`
	AbuseIPDB  *overallAbuseSignal               `json:"abuseipdb,omitempty"`
}

// RecalculateProxyReputations recomputes per-proxy, per-protocol reputation scores for the given proxy IDs.
func RecalculateProxyReputations(ctx context.Context, proxyIDs []uint64) error {
	return recalculateProxyReputations(pg.DB, ctx, proxyIDs)
}

// RecalculateProxyReputationsForRefreshes recomputes reputation scores for
// claimed refresh jobs, honoring each job's MinCreatedAt so delayed
// out-of-order statistics rewind incremental window reads when necessary.
func RecalculateProxyReputationsForRefreshes(ctx context.Context, jobs []domain.ProxyReputationRefresh) error {
	if len(jobs) == 0 {
		return nil
	}
	proxyIDs := make([]uint64, 0, len(jobs))
	var minCreatedByProxy map[uint64]time.Time
	for _, job := range jobs {
		if job.ProxyID == 0 {
			continue
		}
		proxyIDs = append(proxyIDs, job.ProxyID)
		if job.MinCreatedAt != nil && !job.MinCreatedAt.IsZero() {
			if minCreatedByProxy == nil {
				minCreatedByProxy = make(map[uint64]time.Time, len(jobs))
			}
			ts := job.MinCreatedAt.UTC().Truncate(time.Microsecond)
			if existing, ok := minCreatedByProxy[job.ProxyID]; !ok || ts.Before(existing) {
				minCreatedByProxy[job.ProxyID] = ts
			}
		}
	}
	return recalculateProxyReputationsWithMinTimes(pg.DB, ctx, proxyIDs, minCreatedByProxy)
}

// Keep one database handle throughout a job, including jobs that outlive their
// caller. A later database replacement must not redirect part of a backfill.
func recalculateProxyReputations(db *gorm.DB, ctx context.Context, proxyIDs []uint64) error {
	return recalculateProxyReputationsWithMinTimes(db, ctx, proxyIDs, nil)
}

func recalculateProxyReputationsWithMinTimes(db *gorm.DB, ctx context.Context, proxyIDs []uint64, minCreatedByProxy map[uint64]time.Time) error {
	if len(proxyIDs) == 0 {
		return nil
	}
	if db == nil {
		return fmt.Errorf("database not initialised")
	}
	db = db.WithContext(ctx)
	ids := dedupeAndSortProxyIDs(proxyIDs)
	if len(ids) == 0 {
		return nil
	}

	for start := 0; start < len(ids); start += reputationBatchSize {
		end := min(start+reputationBatchSize, len(ids))
		if err := recalculateProxyReputationsBatch(db, ids[start:end], minCreatedByProxy); err != nil {
			return err
		}
	}

	return nil
}

func dedupeAndSortProxyIDs(proxyIDs []uint64) []uint64 {
	ids := make([]uint64, 0, len(proxyIDs))
	sorted := true
	for _, id := range proxyIDs {
		if id == 0 {
			continue
		}
		if len(ids) > 0 && id <= ids[len(ids)-1] {
			sorted = false
		}
		ids = append(ids, id)
	}
	if len(ids) <= 1 || sorted {
		return ids
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := ids[:1]
	for _, id := range ids[1:] {
		if id != out[len(out)-1] {
			out = append(out, id)
		}
	}
	return out
}

func recalculateProxyReputationsBatch(db *gorm.DB, proxyIDs []uint64, minCreatedByProxy map[uint64]time.Time) error {
	if len(proxyIDs) == 0 {
		return nil
	}
	now := time.Now().UTC()
	inputs, err := loadProxyReputationInputs(db, proxyIDs, minCreatedByProxy, now)
	if err != nil {
		return err
	}

	reputations := buildReputationsFromInputs(inputs, now)
	if len(reputations) > 0 {
		if err := upsertProxyReputations(db, reputations); err != nil {
			return err
		}
	}

	// Persist rolling windows after proxy_reputations commits so a failed
	// reputation upsert never advances a route's watermark ahead of stored scores.
	if pg.IsPostgresDialect(db) {
		if err := upsertDirtyReputationWindowsPostgres(db, inputs, now); err != nil {
			return err
		}
	}
	return nil
}

func buildReputationsFromInputs(inputs []*proxyReputationInput, now time.Time) []domain.ProxyReputation {
	reputations := make([]domain.ProxyReputation, 0, len(inputs)*3)
	for _, input := range inputs {
		if len(input.Protocols) == 0 && input.AbuseIPDB == nil {
			continue
		}

		perProtocolResults := make([]proxyReputationSummary, 0, len(input.Protocols))
		for _, protoSummary := range input.Protocols {
			metrics := buildMetricsFromSummary(protoSummary, input)
			result := reputation.ScoreCompact(metrics, now, nil)

			signals, err := json.Marshal(result.Signals)
			if err != nil {
				log.Error("reputation: marshal signals", "proxy_id", input.ProxyID, "protocol", protoSummary.Protocol, "error", err)
				continue
			}

			perProtocolResults = append(perProtocolResults, proxyReputationSummary{
				Protocol: protoSummary.Protocol,
				Reputation: domain.ProxyReputation{
					ProxyID:      input.ProxyID,
					Kind:         protoSummary.Protocol,
					Score:        float32(result.Score),
					Label:        result.Label,
					Signals:      signals,
					CalculatedAt: now,
				},
				Score:   result.Score,
				Label:   result.Label,
				Metrics: metrics,
			})
		}

		if len(perProtocolResults) == 0 && input.AbuseIPDB == nil {
			continue
		}

		overallReputation, err := buildOverallReputation(input, perProtocolResults, now)
		if err != nil {
			log.Error("reputation: overall score", "proxy_id", input.ProxyID, "error", err)
			for _, summary := range perProtocolResults {
				reputations = append(reputations, summary.Reputation)
			}
			continue
		}

		// Emit per-proxy kinds in ascending order so batch upserts acquire
		// unique-index locks deterministically and sequentially.
		overallInserted := false
		for _, summary := range perProtocolResults {
			if overallReputation != nil && !overallInserted && domain.ProxyReputationKindOverall < summary.Protocol {
				reputations = append(reputations, *overallReputation)
				overallInserted = true
			}
			reputations = append(reputations, summary.Reputation)
		}
		if overallReputation != nil && !overallInserted {
			reputations = append(reputations, *overallReputation)
		}
	}
	return reputations
}

func loadProxyReputationInputs(db *gorm.DB, proxyIDs []uint64, minCreatedByProxy map[uint64]time.Time, now time.Time) ([]*proxyReputationInput, error) {
	if pg.IsPostgresDialect(db) {
		return loadProxyReputationInputsPostgres(db, proxyIDs, minCreatedByProxy, now)
	}
	return loadProxyReputationInputsGeneric(db, proxyIDs)
}

type warmReputationRequest struct {
	ProxyID uint64
	SinceAt time.Time
	SinceID uint64
}

func loadProxyReputationInputsPostgres(db *gorm.DB, proxyIDs []uint64, minCreatedByProxy map[uint64]time.Time, now time.Time) ([]*proxyReputationInput, error) {
	inputs, byID, existingIDs, err := loadProxyReputationMetadataPostgres(db, proxyIDs)
	if err != nil || len(existingIDs) == 0 {
		return inputs, err
	}

	protocolNames, levelRanks, err := loadReputationLookupsPostgres(db)
	if err != nil {
		return nil, err
	}
	if len(protocolNames) == 0 {
		return inputs, nil
	}

	warmReqs := make([]warmReputationRequest, 0, len(existingIDs))
	coldIDs := make([]uint64, 0)
	var batchMinSinceAt time.Time

	for _, id := range existingIDs {
		input := byID[id]
		if !input.HasWindow {
			coldIDs = append(coldIDs, id)
			continue
		}
		sinceAt := input.WatermarkCreatedAt
		sinceID := input.WatermarkStatID
		if minCreatedByProxy != nil {
			if minAt, ok := minCreatedByProxy[id]; ok && !minAt.IsZero() && minAt.Before(sinceAt) {
				sinceAt = minAt.UTC().Truncate(time.Microsecond)
				sinceID = 0
			}
		}
		if batchMinSinceAt.IsZero() || sinceAt.Before(batchMinSinceAt) {
			batchMinSinceAt = sinceAt
		}
		warmReqs = append(warmReqs, warmReputationRequest{
			ProxyID: id,
			SinceAt: sinceAt,
			SinceID: sinceID,
		})
	}

	if len(warmReqs) > 0 {
		if err := loadWarmReputationDeltaPostgres(db, warmReqs, batchMinSinceAt, byID, levelRanks); err != nil {
			return nil, err
		}
	}
	if len(coldIDs) > 0 {
		if err := loadColdReputationBootstrapPostgres(db, coldIDs, byID, levelRanks); err != nil {
			return nil, err
		}
	}

	if err := pruneExpiredWindowSamplesPostgres(db, inputs, now); err != nil {
		return nil, err
	}

	for _, input := range inputs {
		if len(input.WindowProtocols) == 0 {
			continue
		}
		input.Protocols = summarizeWindowProtocols(input.WindowProtocols, protocolNames)
	}
	return inputs, nil
}

func proxyStatisticsRetentionCutoff(now time.Time) (time.Time, bool) {
	days := support.GetEnvInt(envProxyStatisticsRetentionDays, defaultProxyStatisticsRetentionDays)
	if days <= 0 {
		return time.Time{}, false
	}
	return now.UTC().Add(-time.Duration(days) * 24 * time.Hour), true
}

// pruneExpiredWindowSamplesPostgres drops remembered checks older than the
// proxy_statistics retention period unless proxy_latest_statistics still
// references them (the same rows DeleteOldProxyStatistics preserves). Routes
// whose window samples are all within retention take zero extra queries.
func pruneExpiredWindowSamplesPostgres(db *gorm.DB, inputs []*proxyReputationInput, now time.Time) error {
	cutoff, enabled := proxyStatisticsRetentionCutoff(now)
	if !enabled || len(inputs) == 0 {
		return nil
	}

	var expiredInputs []*proxyReputationInput
	var expiredStatIDs []uint64
	for _, input := range inputs {
		if len(input.WindowProtocols) == 0 {
			continue
		}
		hasExpired := false
		for _, wp := range input.WindowProtocols {
			for _, s := range wp.Samples {
				if s.CreatedAt.Before(cutoff) {
					hasExpired = true
					if s.StatID > 0 {
						expiredStatIDs = append(expiredStatIDs, s.StatID)
					}
				}
			}
		}
		if hasExpired {
			expiredInputs = append(expiredInputs, input)
		}
	}
	if len(expiredInputs) == 0 {
		return nil
	}

	retainedStatIDs, err := loadRetainedLatestStatisticIDsPostgres(db, expiredStatIDs)
	if err != nil {
		return err
	}

	for _, input := range expiredInputs {
		pruned, changed := pruneExpiredWindowProtocols(input.WindowProtocols, cutoff, retainedStatIDs)
		if changed {
			input.WindowProtocols = pruned
			input.WindowDirty = true
		}
	}
	return nil
}

func loadRetainedLatestStatisticIDsPostgres(db *gorm.DB, statIDs []uint64) (map[uint64]struct{}, error) {
	ids := dedupeAndSortProxyIDs(statIDs)
	if len(ids) == 0 {
		return nil, nil
	}

	const query = `
SELECT DISTINCT statistic_id
FROM proxy_latest_statistics
WHERE statistic_id = ANY(CAST(? AS bigint[]))`

	var retained map[uint64]struct{}
	for start := 0; start < len(ids); start += reputationBatchSize {
		end := min(start+reputationBatchSize, len(ids))
		rows, err := db.Raw(query, pg.Uint64ArrayLiteral(ids[start:end])).Rows()
		if err != nil {
			return nil, fmt.Errorf("load retained latest statistics for reputation: %w", err)
		}
		for rows.Next() {
			var statID uint64
			if err := rows.Scan(&statID); err != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("scan retained latest statistic for reputation: %w", err)
			}
			if statID == 0 {
				continue
			}
			if retained == nil {
				retained = make(map[uint64]struct{})
			}
			retained[statID] = struct{}{}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("iterate retained latest statistics for reputation: %w", err)
		}
		if err := rows.Close(); err != nil {
			return nil, fmt.Errorf("close retained latest statistics for reputation: %w", err)
		}
	}
	return retained, nil
}

func pruneExpiredWindowProtocols(
	protocols []protocolWindowSamples,
	cutoff time.Time,
	retainedStatIDs map[uint64]struct{},
) ([]protocolWindowSamples, bool) {
	changed := false
	var out []protocolWindowSamples
	for i, wp := range protocols {
		protoChanged := false
		for _, s := range wp.Samples {
			if !sampleRetainedAtCutoff(s, cutoff, retainedStatIDs) {
				protoChanged = true
				break
			}
		}
		if !protoChanged {
			if changed {
				out = append(out, wp)
			}
			continue
		}
		if !changed {
			changed = true
			out = make([]protocolWindowSamples, 0, len(protocols))
			out = append(out, protocols[:i]...)
		}
		kept := make([]reputationWindowSample, 0, len(wp.Samples))
		for _, s := range wp.Samples {
			if sampleRetainedAtCutoff(s, cutoff, retainedStatIDs) {
				kept = append(kept, s)
			}
		}
		if len(kept) > 0 {
			out = append(out, protocolWindowSamples{
				ProtocolID: wp.ProtocolID,
				Samples:    kept,
			})
		}
	}
	if !changed {
		return protocols, false
	}
	return out, true
}

func sampleRetainedAtCutoff(sample reputationWindowSample, cutoff time.Time, retainedStatIDs map[uint64]struct{}) bool {
	if !sample.CreatedAt.Before(cutoff) {
		return true
	}
	if sample.StatID == 0 || len(retainedStatIDs) == 0 {
		return false
	}
	_, retained := retainedStatIDs[sample.StatID]
	return retained
}

func loadProxyReputationMetadataPostgres(db *gorm.DB, proxyIDs []uint64) ([]*proxyReputationInput, map[uint64]*proxyReputationInput, []uint64, error) {
	const query = `
SELECT
	p.id,
	COALESCE(p.estimated_type, ''),
	COALESCE(up.max_failures, 0),
	(ac.proxy_id IS NOT NULL),
	COALESCE(ac.abuse_confidence_score, 0),
	COALESCE(ac.total_reports, 0),
	COALESCE(ac.num_distinct_users, 0),
	COALESCE(ac.usage_type, ''),
	COALESCE(ac.isp, ''),
	COALESCE(ac.domain, ''),
	COALESCE(ac.country_code, ''),
	ac.is_whitelisted,
	COALESCE(ac.is_tor, FALSE),
	ac.last_reported_at,
	ac.checked_at,
	(w.proxy_id IS NOT NULL),
	w.watermark_created_at,
	COALESCE(w.watermark_stat_id, 0),
	w.samples
FROM unnest(CAST(? AS bigint[])) AS pid(proxy_id)
JOIN proxies p ON p.id = pid.proxy_id
LEFT JOIN LATERAL (
	SELECT MAX(consecutive_failures) AS max_failures
	FROM user_proxies
	WHERE proxy_id = p.id
) up ON TRUE
LEFT JOIN abuseipdb_checks ac ON ac.proxy_id = p.id
LEFT JOIN proxy_reputation_windows w ON w.proxy_id = p.id
ORDER BY p.id`

	rows, err := db.Raw(query, pg.Uint64ArrayLiteral(proxyIDs)).Rows()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load proxies for reputation: %w", err)
	}
	defer rows.Close()

	inputs := make([]*proxyReputationInput, 0, len(proxyIDs))
	byID := make(map[uint64]*proxyReputationInput, len(proxyIDs))
	existingIDs := make([]uint64, 0, len(proxyIDs))

	for rows.Next() {
		var (
			proxyID          uint64
			estimatedType    string
			maxFailures      int64
			hasAbuse         bool
			abuseScore       int
			totalReports     int
			numDistinctUsers int
			usageType        string
			isp              string
			abuseDomain      string
			countryCode      string
			isWhitelisted    sql.NullBool
			isTor            bool
			lastReportedAt   sql.NullTime
			checkedAt        sql.NullTime
			hasWindow        bool
			watermarkAt      sql.NullTime
			watermarkStatID  uint64
			windowSamplesRaw []byte
		)
		if err := rows.Scan(
			&proxyID,
			&estimatedType,
			&maxFailures,
			&hasAbuse,
			&abuseScore,
			&totalReports,
			&numDistinctUsers,
			&usageType,
			&isp,
			&abuseDomain,
			&countryCode,
			&isWhitelisted,
			&isTor,
			&lastReportedAt,
			&checkedAt,
			&hasWindow,
			&watermarkAt,
			&watermarkStatID,
			&windowSamplesRaw,
		); err != nil {
			return nil, nil, nil, fmt.Errorf("scan proxy reputation metadata: %w", err)
		}

		if maxFailures < 0 {
			maxFailures = 0
		} else if maxFailures > math.MaxUint16 {
			maxFailures = math.MaxUint16
		}

		input := &proxyReputationInput{
			ProxyID:       proxyID,
			EstimatedType: estimatedType,
			FailureStreak: uint16(maxFailures),
		}
		if hasAbuse {
			check := &domain.AbuseIPDBCheck{
				ProxyID:              proxyID,
				AbuseConfidenceScore: abuseScore,
				TotalReports:         totalReports,
				NumDistinctUsers:     numDistinctUsers,
				UsageType:            usageType,
				ISP:                  isp,
				Domain:               abuseDomain,
				CountryCode:          countryCode,
				IsTor:                isTor,
				CheckedAt:            checkedAt.Time,
			}
			if isWhitelisted.Valid {
				val := isWhitelisted.Bool
				check.IsWhitelisted = &val
			}
			if lastReportedAt.Valid {
				ts := lastReportedAt.Time
				check.LastReportedAt = &ts
			}
			input.AbuseIPDB = check
		}
		if hasWindow && watermarkAt.Valid && watermarkStatID > 0 {
			if decoded, ok := decodeReputationWindowSamples(windowSamplesRaw); ok {
				input.HasWindow = true
				input.WatermarkCreatedAt = watermarkAt.Time.UTC().Truncate(time.Microsecond)
				input.WatermarkStatID = watermarkStatID
				input.WindowProtocols = decoded
			}
		}

		inputs = append(inputs, input)
		byID[proxyID] = input
		existingIDs = append(existingIDs, proxyID)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, fmt.Errorf("iterate proxy reputation metadata: %w", err)
	}

	return inputs, byID, existingIDs, nil
}

func loadReputationLookupsPostgres(db *gorm.DB) (map[int]string, map[int]int16, error) {
	const query = `
SELECT 'p' AS kind, id, LOWER(name) AS name FROM protocols
UNION ALL
SELECT 'l' AS kind, id, LOWER(name) AS name FROM anonymity_levels`

	rows, err := db.Raw(query).Rows()
	if err != nil {
		return nil, nil, fmt.Errorf("load reputation lookups: %w", err)
	}
	defer rows.Close()

	protocolNames := make(map[int]string, 4)
	levelRanks := make(map[int]int16, 4)
	for rows.Next() {
		var (
			kind string
			id   int
			name string
		)
		if err := rows.Scan(&kind, &id, &name); err != nil {
			return nil, nil, fmt.Errorf("scan reputation lookup: %w", err)
		}
		if kind == "p" {
			protocolNames[id] = name
		} else if rank := anonymityRank(name); rank > 0 {
			levelRanks[id] = rank
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate reputation lookups: %w", err)
	}
	return protocolNames, levelRanks, nil
}

func loadWarmReputationDeltaPostgres(
	db *gorm.DB,
	reqs []warmReputationRequest,
	batchMinSinceAt time.Time,
	byID map[uint64]*proxyReputationInput,
	levelRanks map[int]int16,
) error {
	if len(reqs) == 0 {
		return nil
	}

	ids := make([]uint64, len(reqs))
	sinceAts := make([]time.Time, len(reqs))
	sinceIDs := make([]uint64, len(reqs))
	for i, req := range reqs {
		ids[i] = req.ProxyID
		sinceAts[i] = req.SinceAt
		sinceIDs[i] = req.SinceID
	}

	// Uses proxy_statistics' existing idx_proxy_statistics_proxy_created_id
	// (proxy_id, created_at DESC, id DESC) with plan-time partition pruning
	// via ps.created_at >= batchMinSinceAt and row-value index stop.
	const query = `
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

	rows, err := db.Raw(
		query,
		pg.Uint64ArrayLiteral(ids),
		postgresTimestamptzArrayLiteral(sinceAts),
		pg.Uint64ArrayLiteral(sinceIDs),
		batchMinSinceAt.UTC(),
		reputationSampleLimit,
	).Rows()
	if err != nil {
		return fmt.Errorf("load incremental proxy statistics for reputation: %w", err)
	}
	defer rows.Close()

	return scanAndFoldWindowSamples(rows, byID, levelRanks)
}

func loadColdReputationBootstrapPostgres(
	db *gorm.DB,
	coldIDs []uint64,
	byID map[uint64]*proxyReputationInput,
	levelRanks map[int]int16,
) error {
	if len(coldIDs) == 0 {
		return nil
	}

	const query = `
WITH ranked AS (
	SELECT
		ps.proxy_id,
		ps.id,
		ps.protocol_id,
		ps.alive,
		ps.response_time,
		ps.created_at,
		ps.level_id,
		ROW_NUMBER() OVER (PARTITION BY ps.proxy_id, ps.protocol_id ORDER BY ps.created_at DESC, ps.id DESC) AS rn
	FROM proxy_statistics ps
	WHERE ps.proxy_id = ANY(CAST(? AS bigint[]))
)
SELECT
	proxy_id,
	id,
	protocol_id,
	alive,
	response_time,
	created_at,
	level_id
FROM ranked
WHERE rn <= ?`

	rows, err := db.Raw(query, pg.Uint64ArrayLiteral(coldIDs), reputationSampleLimit).Rows()
	if err != nil {
		return fmt.Errorf("bootstrap proxy statistics for reputation: %w", err)
	}
	defer rows.Close()

	return scanAndFoldWindowSamples(rows, byID, levelRanks)
}

func scanAndFoldWindowSamples(rows *sql.Rows, byID map[uint64]*proxyReputationInput, levelRanks map[int]int16) error {
	type incomingProtoKey struct {
		proxyID    uint64
		protocolID int
	}
	incomingByKey := make(map[incomingProtoKey][]reputationWindowSample)
	touchedProxies := make(map[uint64][]int)

	for rows.Next() {
		var (
			proxyID      uint64
			statID       uint64
			protocolID   int
			alive        bool
			responseTime int64
			createdAt    time.Time
			levelID      sql.NullInt64
		)
		if err := rows.Scan(
			&proxyID,
			&statID,
			&protocolID,
			&alive,
			&responseTime,
			&createdAt,
			&levelID,
		); err != nil {
			return fmt.Errorf("scan proxy statistics for reputation: %w", err)
		}

		input, ok := byID[proxyID]
		if !ok {
			continue
		}
		ts := createdAt.UTC().Truncate(time.Microsecond)
		if responseTime < 0 {
			responseTime = 0
		} else if responseTime > math.MaxUint16 {
			responseTime = math.MaxUint16
		}
		var rank int16
		if levelID.Valid {
			rank = levelRanks[int(levelID.Int64)]
		}

		if ts.After(input.WatermarkCreatedAt) || (ts.Equal(input.WatermarkCreatedAt) && statID > input.WatermarkStatID) {
			input.WatermarkCreatedAt = ts
			input.WatermarkStatID = statID
		}

		key := incomingProtoKey{proxyID: proxyID, protocolID: protocolID}
		if _, exists := incomingByKey[key]; !exists {
			touchedProxies[proxyID] = append(touchedProxies[proxyID], protocolID)
		}
		incomingByKey[key] = append(incomingByKey[key], reputationWindowSample{
			CreatedAt:     ts,
			StatID:        statID,
			ResponseMS:    uint16(responseTime),
			Alive:         alive,
			AnonymityRank: rank,
		})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate proxy statistics for reputation: %w", err)
	}

	for proxyID, protoIDs := range touchedProxies {
		input := byID[proxyID]
		for _, protocolID := range protoIDs {
			incoming := incomingByKey[incomingProtoKey{proxyID: proxyID, protocolID: protocolID}]
			idx := -1
			for i := range input.WindowProtocols {
				if input.WindowProtocols[i].ProtocolID == protocolID {
					idx = i
					break
				}
			}
			if idx >= 0 {
				input.WindowProtocols[idx].Samples = mergeWindowSamples(input.WindowProtocols[idx].Samples, incoming, reputationSampleLimit)
			} else {
				input.WindowProtocols = append(input.WindowProtocols, protocolWindowSamples{
					ProtocolID: protocolID,
					Samples:    mergeWindowSamples(nil, incoming, reputationSampleLimit),
				})
			}
		}
		if len(input.WindowProtocols) > 1 {
			sort.Slice(input.WindowProtocols, func(i, j int) bool {
				return input.WindowProtocols[i].ProtocolID < input.WindowProtocols[j].ProtocolID
			})
		}
		input.HasWindow = true
		input.WindowDirty = true
	}
	return nil
}

func mergeWindowSamples(existing []reputationWindowSample, incoming []reputationWindowSample, limit int) []reputationWindowSample {
	if len(incoming) == 0 {
		return existing
	}
	combined := make([]reputationWindowSample, 0, len(existing)+len(incoming))
	if len(existing) > 0 {
		seenIDs := make(map[uint64]struct{}, len(incoming))
		for _, s := range incoming {
			if s.StatID > 0 {
				seenIDs[s.StatID] = struct{}{}
			}
		}
		for _, s := range existing {
			if s.StatID > 0 {
				if _, dup := seenIDs[s.StatID]; dup {
					continue
				}
			}
			combined = append(combined, s)
		}
	}
	combined = append(combined, incoming...)
	sort.Slice(combined, func(i, j int) bool {
		if !combined[i].CreatedAt.Equal(combined[j].CreatedAt) {
			return combined[i].CreatedAt.After(combined[j].CreatedAt)
		}
		return combined[i].StatID > combined[j].StatID
	})
	if len(combined) > limit {
		combined = combined[:limit]
	}
	return combined
}

func summarizeWindowProtocols(windowProtocols []protocolWindowSamples, protocolNames map[int]string) []protocolSampleSummary {
	summaries := make([]protocolSampleSummary, 0, len(windowProtocols))
	for _, wp := range windowProtocols {
		if len(wp.Samples) == 0 {
			continue
		}
		proto, ok := protocolNames[wp.ProtocolID]
		if !ok {
			continue
		}
		if proto == "" {
			proto = reputationDefaultProtocol
		}
		summary := summarizeWindowSamples(proto, wp.Samples)
		summaries = appendOrMergeProtocolSummarySlice(summaries, summary)
	}
	if len(summaries) > 1 {
		sort.Slice(summaries, func(i, j int) bool {
			return summaries[i].Protocol < summaries[j].Protocol
		})
	}
	return summaries
}

func summarizeWindowSamples(protocol string, samples []reputationWindowSample) protocolSampleSummary {
	// ResponseMS is captured and persisted in proxy_reputation_windows, but kept
	// excluded from scoring here to preserve existing production scores and
	// labels until latency scoring is enabled intentionally in a separate change.
	summary := protocolSampleSummary{
		Protocol:    protocol,
		TotalChecks: len(samples),
	}
	var bestRank int16
	for _, sample := range samples {
		if summary.LatestCheck.IsZero() || sample.CreatedAt.After(summary.LatestCheck) {
			summary.LatestCheck = sample.CreatedAt
		}
		if summary.EarliestCheck.IsZero() || sample.CreatedAt.Before(summary.EarliestCheck) {
			summary.EarliestCheck = sample.CreatedAt
		}
		if sample.Alive {
			summary.SuccessChecks++
			if summary.LatestSuccess == nil || sample.CreatedAt.After(*summary.LatestSuccess) {
				ts := sample.CreatedAt
				summary.LatestSuccess = &ts
			}
		}
		if sample.AnonymityRank > bestRank {
			bestRank = sample.AnonymityRank
		}
	}
	summary.BestAnonymity = anonymityNameFromRank(bestRank)
	return summary
}

func appendOrMergeProtocolSummarySlice(summaries []protocolSampleSummary, incoming protocolSampleSummary) []protocolSampleSummary {
	for i := range summaries {
		if summaries[i].Protocol != incoming.Protocol {
			continue
		}
		dst := &summaries[i]
		dst.TotalChecks += incoming.TotalChecks
		dst.SuccessChecks += incoming.SuccessChecks
		if incoming.LatestCheck.After(dst.LatestCheck) {
			dst.LatestCheck = incoming.LatestCheck
		}
		if dst.EarliestCheck.IsZero() || (!incoming.EarliestCheck.IsZero() && incoming.EarliestCheck.Before(dst.EarliestCheck)) {
			dst.EarliestCheck = incoming.EarliestCheck
		}
		if incoming.LatestSuccess != nil && (dst.LatestSuccess == nil || incoming.LatestSuccess.After(*dst.LatestSuccess)) {
			ts := *incoming.LatestSuccess
			dst.LatestSuccess = &ts
		}
		dst.BestAnonymity = pickBetterAnonymity(dst.BestAnonymity, incoming.BestAnonymity)
		dst.ResponseTimes = append(dst.ResponseTimes, incoming.ResponseTimes...)
		return summaries
	}
	return append(summaries, incoming)
}

func encodeReputationWindowSamples(protocols []protocolWindowSamples) []byte {
	nonEmpty := 0
	totalBytes := 2
	for _, wp := range protocols {
		if len(wp.Samples) == 0 {
			continue
		}
		count := min(len(wp.Samples), reputationSampleLimit)
		nonEmpty++
		totalBytes += 5 + count*reputationWindowSampleBytes
	}
	if nonEmpty > math.MaxUint8 {
		nonEmpty = math.MaxUint8
	}

	buf := make([]byte, 0, totalBytes)
	buf = append(buf, reputationWindowFormatVersion, byte(nonEmpty))
	written := 0
	for _, wp := range protocols {
		if len(wp.Samples) == 0 {
			continue
		}
		if written >= nonEmpty {
			break
		}
		written++
		count := min(len(wp.Samples), reputationSampleLimit)
		buf = binary.BigEndian.AppendUint32(buf, uint32(int32(wp.ProtocolID)))
		buf = append(buf, byte(count))
		for i := 0; i < count; i++ {
			s := wp.Samples[i]
			buf = binary.BigEndian.AppendUint64(buf, uint64(s.CreatedAt.UTC().UnixMicro()))
			buf = binary.BigEndian.AppendUint64(buf, s.StatID)
			buf = binary.BigEndian.AppendUint16(buf, s.ResponseMS)
			var flags byte
			if s.Alive {
				flags |= 1
			}
			if s.AnonymityRank > 0 && s.AnonymityRank <= 3 {
				flags |= byte(s.AnonymityRank) << 1
			}
			buf = append(buf, flags)
		}
	}
	return buf
}

func decodeReputationWindowSamples(raw []byte) ([]protocolWindowSamples, bool) {
	if len(raw) < 2 || raw[0] != reputationWindowFormatVersion {
		return nil, false
	}
	protoCount := int(raw[1])
	offset := 2
	out := make([]protocolWindowSamples, 0, protoCount)
	for i := 0; i < protoCount; i++ {
		if offset+5 > len(raw) {
			return nil, false
		}
		protocolID := int(int32(binary.BigEndian.Uint32(raw[offset : offset+4])))
		sampleCount := int(raw[offset+4])
		offset += 5
		if sampleCount > reputationSampleLimit || offset+sampleCount*reputationWindowSampleBytes > len(raw) {
			return nil, false
		}
		samples := make([]reputationWindowSample, sampleCount)
		for j := 0; j < sampleCount; j++ {
			rec := raw[offset : offset+reputationWindowSampleBytes]
			offset += reputationWindowSampleBytes
			unixMicro := int64(binary.BigEndian.Uint64(rec[0:8]))
			statID := binary.BigEndian.Uint64(rec[8:16])
			respMS := binary.BigEndian.Uint16(rec[16:18])
			flags := rec[18]
			samples[j] = reputationWindowSample{
				CreatedAt:     time.UnixMicro(unixMicro).UTC(),
				StatID:        statID,
				ResponseMS:    respMS,
				Alive:         flags&1 != 0,
				AnonymityRank: int16((flags >> 1) & 0x03),
			}
		}
		out = append(out, protocolWindowSamples{
			ProtocolID: protocolID,
			Samples:    samples,
		})
	}
	if offset != len(raw) {
		return nil, false
	}
	return out, true
}

func postgresTimestamptzArrayLiteral(times []time.Time) string {
	if len(times) == 0 {
		return "{}"
	}
	buf := make([]byte, 0, len(times)*32+2)
	buf = append(buf, '{')
	for i, ts := range times {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '"')
		buf = ts.UTC().AppendFormat(buf, time.RFC3339Nano)
		buf = append(buf, '"')
	}
	buf = append(buf, '}')
	return string(buf)
}

func upsertDirtyReputationWindowsPostgres(db *gorm.DB, inputs []*proxyReputationInput, now time.Time) error {
	dirty := make([]*proxyReputationInput, 0, len(inputs))
	for _, input := range inputs {
		if input.WindowDirty && input.WatermarkStatID > 0 {
			dirty = append(dirty, input)
		}
	}
	if len(dirty) == 0 {
		return nil
	}

	for start := 0; start < len(dirty); start += reputationUpsertBatchSize {
		end := min(start+reputationUpsertBatchSize, len(dirty))
		if err := upsertReputationWindowsChunkPostgres(db, dirty[start:end], now); err != nil {
			return err
		}
	}
	return nil
}

func upsertReputationWindowsChunkPostgres(db *gorm.DB, inputs []*proxyReputationInput, now time.Time) error {
	payload := encodePostgresReputationWindowPayload(inputs)
	const query = `
WITH input AS MATERIALIZED (
	SELECT
		r.proxy_id,
		r.watermark_created_at,
		r.watermark_stat_id,
		decode(r.samples_hex, 'hex') AS samples
	FROM jsonb_to_recordset(CAST(? AS jsonb)) AS r(
		proxy_id bigint,
		watermark_created_at timestamptz,
		watermark_stat_id bigint,
		samples_hex text
	)
),
updated AS (
	UPDATE proxy_reputation_windows w
	SET watermark_created_at = i.watermark_created_at,
		watermark_stat_id = i.watermark_stat_id,
		samples = i.samples,
		updated_at = ?
	FROM input i
	WHERE w.proxy_id = i.proxy_id
	  AND (
		i.watermark_created_at > w.watermark_created_at
		OR (i.watermark_created_at = w.watermark_created_at AND i.watermark_stat_id >= w.watermark_stat_id)
	  )
	RETURNING w.proxy_id
)
INSERT INTO proxy_reputation_windows (proxy_id, watermark_created_at, watermark_stat_id, samples, updated_at)
SELECT
	i.proxy_id,
	i.watermark_created_at,
	i.watermark_stat_id,
	i.samples,
	?
FROM input i
WHERE NOT EXISTS (
	SELECT 1 FROM updated u WHERE u.proxy_id = i.proxy_id
)
ON CONFLICT (proxy_id) DO UPDATE
SET watermark_created_at = EXCLUDED.watermark_created_at,
	watermark_stat_id = EXCLUDED.watermark_stat_id,
	samples = EXCLUDED.samples,
	updated_at = EXCLUDED.updated_at
WHERE EXCLUDED.watermark_created_at > proxy_reputation_windows.watermark_created_at
   OR (EXCLUDED.watermark_created_at = proxy_reputation_windows.watermark_created_at
       AND EXCLUDED.watermark_stat_id >= proxy_reputation_windows.watermark_stat_id)`

	return db.Exec(query, payload, now, now).Error
}

func encodePostgresReputationWindowPayload(inputs []*proxyReputationInput) string {
	buf := make([]byte, 0, len(inputs)*512+2)
	buf = append(buf, '[')
	for i, input := range inputs {
		if i > 0 {
			buf = append(buf, ',')
		}
		encoded := encodeReputationWindowSamples(input.WindowProtocols)
		buf = append(buf, `{"proxy_id":`...)
		buf = strconv.AppendUint(buf, input.ProxyID, 10)
		buf = append(buf, `,"watermark_created_at":"`...)
		buf = input.WatermarkCreatedAt.UTC().AppendFormat(buf, time.RFC3339Nano)
		buf = append(buf, `","watermark_stat_id":`...)
		buf = strconv.AppendUint(buf, input.WatermarkStatID, 10)
		buf = append(buf, `,"samples_hex":"`...)
		hexStart := len(buf)
		buf = append(buf, make([]byte, hex.EncodedLen(len(encoded)))...)
		hex.Encode(buf[hexStart:], encoded)
		buf = append(buf, `"}`...)
	}
	buf = append(buf, ']')
	return string(buf)
}

func loadProxyReputationInputsGeneric(db *gorm.DB, proxyIDs []uint64) ([]*proxyReputationInput, error) {
	var proxyRows []struct {
		ID            uint64
		EstimatedType string
	}

	if err := db.
		Model(&domain.Proxy{}).
		Select("id", "estimated_type").
		Where("id IN ?", proxyIDs).
		Order("id ASC").
		Scan(&proxyRows).Error; err != nil {
		return nil, fmt.Errorf("load proxies for reputation: %w", err)
	}

	inputs := make([]*proxyReputationInput, 0, len(proxyRows))
	byID := make(map[uint64]*proxyReputationInput, len(proxyRows))
	for _, row := range proxyRows {
		input := &proxyReputationInput{
			ProxyID:       row.ID,
			EstimatedType: row.EstimatedType,
		}
		inputs = append(inputs, input)
		byID[row.ID] = input
	}

	if len(inputs) == 0 {
		return inputs, nil
	}

	var failureRows []struct {
		ProxyID     uint64
		MaxFailures uint16
	}

	if err := db.
		Table("user_proxies").
		Select("proxy_id", "MAX(consecutive_failures) AS max_failures").
		Where("proxy_id IN ?", proxyIDs).
		Group("proxy_id").
		Scan(&failureRows).Error; err != nil {
		return nil, fmt.Errorf("load proxy failure streaks: %w", err)
	}

	for _, row := range failureRows {
		if input, ok := byID[row.ProxyID]; ok {
			input.FailureStreak = row.MaxFailures
		}
	}

	statRows, err := loadReputationSamplesGeneric(db, proxyIDs)
	if err != nil {
		return nil, err
	}

	samplesByProxy := make(map[uint64]map[string][]reputationSample, len(inputs))
	for _, sample := range statRows {
		if _, ok := byID[sample.ProxyID]; !ok {
			continue
		}
		proto := sample.Protocol
		if proto == "" {
			proto = reputationDefaultProtocol
		}
		byProto := samplesByProxy[sample.ProxyID]
		if byProto == nil {
			byProto = make(map[string][]reputationSample, 4)
			samplesByProxy[sample.ProxyID] = byProto
		}
		byProto[proto] = append(byProto[proto], sample)
	}
	for _, input := range inputs {
		byProto := samplesByProxy[input.ProxyID]
		if len(byProto) == 0 {
			continue
		}
		protos := make([]string, 0, len(byProto))
		for proto := range byProto {
			protos = append(protos, proto)
		}
		sort.Strings(protos)
		input.Protocols = make([]protocolSampleSummary, 0, len(protos))
		for _, proto := range protos {
			input.Protocols = append(input.Protocols, summarizeSamples(proto, byProto[proto]))
		}
	}

	var abuseRows []domain.AbuseIPDBCheck
	if err := db.
		Where("proxy_id IN ?", proxyIDs).
		Find(&abuseRows).Error; err != nil {
		return nil, fmt.Errorf("load abuseipdb checks for reputation: %w", err)
	}
	for i := range abuseRows {
		row := abuseRows[i]
		if input, ok := byID[row.ProxyID]; ok {
			input.AbuseIPDB = &row
		}
	}

	return inputs, nil
}

func loadReputationSamplesGeneric(db *gorm.DB, proxyIDs []uint64) ([]reputationSample, error) {
	if len(proxyIDs) == 0 {
		return nil, nil
	}

	const query = `
WITH ranked AS (
	SELECT
		ps.proxy_id,
		LOWER(protocols.name) AS protocol,
		ps.alive,
		ps.response_time,
		ps.created_at,
		COALESCE(LOWER(al.name), '') AS level,
		ROW_NUMBER() OVER (PARTITION BY ps.proxy_id, ps.protocol_id ORDER BY ps.created_at DESC, ps.id DESC) AS rn
	FROM proxy_statistics ps
	JOIN protocols ON protocols.id = ps.protocol_id
	LEFT JOIN anonymity_levels al ON al.id = ps.level_id
	WHERE ps.proxy_id IN ?
)
SELECT
	proxy_id,
	protocol,
	alive,
	response_time,
	created_at,
	level
FROM ranked
WHERE rn <= ?
ORDER BY proxy_id, protocol, rn;
`

	var rows []reputationSample

	if err := db.
		Raw(query, proxyIDs, reputationSampleLimit).
		Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("load proxy statistics for reputation: %w", err)
	}

	return rows, nil
}

func summarizeSamples(protocol string, samples []reputationSample) protocolSampleSummary {
	summary := protocolSampleSummary{
		Protocol:    protocol,
		TotalChecks: len(samples),
	}
	for _, sample := range samples {
		if summary.LatestCheck.IsZero() || sample.CreatedAt.After(summary.LatestCheck) {
			summary.LatestCheck = sample.CreatedAt
		}
		if summary.EarliestCheck.IsZero() || sample.CreatedAt.Before(summary.EarliestCheck) {
			summary.EarliestCheck = sample.CreatedAt
		}
		if sample.Alive {
			summary.SuccessChecks++
			if summary.LatestSuccess == nil || sample.CreatedAt.After(*summary.LatestSuccess) {
				ts := sample.CreatedAt
				summary.LatestSuccess = &ts
			}
		}
		summary.BestAnonymity = pickBetterAnonymity(summary.BestAnonymity, sample.Level)
	}
	return summary
}

func buildMetricsFromSummary(summary protocolSampleSummary, input *proxyReputationInput) reputation.Metrics {
	var latestCheck *time.Time
	windowHours := 0.0
	if summary.TotalChecks > 0 {
		ts := summary.LatestCheck
		latestCheck = &ts
		if !summary.EarliestCheck.IsZero() {
			windowHours = summary.LatestCheck.Sub(summary.EarliestCheck).Hours()
			if windowHours < 0 {
				windowHours = 0
			}
		}
	}

	return reputation.Metrics{
		TotalChecks:       summary.TotalChecks,
		SuccessfulChecks:  summary.SuccessChecks,
		ResponseTimesMS:   summary.ResponseTimes,
		LatestCheck:       latestCheck,
		LatestSuccess:     summary.LatestSuccess,
		BestAnonymity:     summary.BestAnonymity,
		EstimatedType:     input.EstimatedType,
		FailureStreak:     input.FailureStreak,
		SampleWindowHours: windowHours,
	}
}

func combineProtocolSummaries(protocols []protocolSampleSummary, input *proxyReputationInput) reputation.Metrics {
	if len(protocols) == 0 {
		return reputation.Metrics{
			EstimatedType: input.EstimatedType,
			FailureStreak: input.FailureStreak,
		}
	}
	if len(protocols) == 1 {
		return buildMetricsFromSummary(protocols[0], input)
	}

	totalChecks := 0
	successChecks := 0
	totalResp := 0
	for _, p := range protocols {
		totalChecks += p.TotalChecks
		successChecks += p.SuccessChecks
		totalResp += len(p.ResponseTimes)
	}

	var responseTimes []uint16
	if totalResp > 0 {
		responseTimes = make([]uint16, 0, totalResp)
	}
	var latestCheck time.Time
	var earliestCheck time.Time
	var latestSuccess *time.Time
	bestAnonymity := ""

	for _, p := range protocols {
		if p.TotalChecks == 0 {
			continue
		}
		if latestCheck.IsZero() || p.LatestCheck.After(latestCheck) {
			latestCheck = p.LatestCheck
		}
		if earliestCheck.IsZero() || (!p.EarliestCheck.IsZero() && p.EarliestCheck.Before(earliestCheck)) {
			earliestCheck = p.EarliestCheck
		}
		if p.LatestSuccess != nil && (latestSuccess == nil || p.LatestSuccess.After(*latestSuccess)) {
			ts := *p.LatestSuccess
			latestSuccess = &ts
		}
		bestAnonymity = pickBetterAnonymity(bestAnonymity, p.BestAnonymity)
		if len(p.ResponseTimes) > 0 {
			responseTimes = append(responseTimes, p.ResponseTimes...)
		}
	}

	var latestPtr *time.Time
	windowHours := 0.0
	if totalChecks > 0 {
		ts := latestCheck
		latestPtr = &ts
		if !earliestCheck.IsZero() {
			windowHours = latestCheck.Sub(earliestCheck).Hours()
			if windowHours < 0 {
				windowHours = 0
			}
		}
	}

	return reputation.Metrics{
		TotalChecks:       totalChecks,
		SuccessfulChecks:  successChecks,
		ResponseTimesMS:   responseTimes,
		LatestCheck:       latestPtr,
		LatestSuccess:     latestSuccess,
		BestAnonymity:     bestAnonymity,
		EstimatedType:     input.EstimatedType,
		FailureStreak:     input.FailureStreak,
		SampleWindowHours: windowHours,
	}
}

func anonymityRank(value string) int16 {
	switch strings.ToLower(value) {
	case "elite":
		return 3
	case "anonymous":
		return 2
	case "transparent":
		return 1
	default:
		return 0
	}
}

func anonymityNameFromRank(rank int16) string {
	switch rank {
	case 3:
		return "elite"
	case 2:
		return "anonymous"
	case 1:
		return "transparent"
	default:
		return ""
	}
}

func pickBetterAnonymity(current, candidate string) string {
	if anonymityRank(candidate) > anonymityRank(current) {
		return candidate
	}
	return current
}

func buildOverallReputation(input *proxyReputationInput, summaries []proxyReputationSummary, now time.Time) (*domain.ProxyReputation, error) {
	if len(input.Protocols) == 0 && input.AbuseIPDB == nil {
		return nil, nil
	}

	metrics := combineProtocolSummaries(input.Protocols, input)
	result := reputation.ScoreCompact(metrics, now, nil)
	finalScore := result.Score
	var abuseSignals *overallAbuseSignal
	if input.AbuseIPDB != nil {
		abuseScore := clampReputationScore(100 - float64(input.AbuseIPDB.AbuseConfidenceScore))
		if metrics.TotalChecks == 0 {
			finalScore = abuseScore
		} else {
			finalScore = clampReputationScore(result.Score*0.2 + abuseScore*0.8)
		}
		abuseSignals = &overallAbuseSignal{
			AbuseConfidenceScore: input.AbuseIPDB.AbuseConfidenceScore,
			ReputationScore:      abuseScore,
			CheckedAt:            input.AbuseIPDB.CheckedAt,
			TotalReports:         input.AbuseIPDB.TotalReports,
			NumDistinctUsers:     input.AbuseIPDB.NumDistinctUsers,
			UsageType:            input.AbuseIPDB.UsageType,
			ISP:                  input.AbuseIPDB.ISP,
			Domain:               input.AbuseIPDB.Domain,
			CountryCode:          input.AbuseIPDB.CountryCode,
			IsWhitelisted:        input.AbuseIPDB.IsWhitelisted,
			IsTor:                input.AbuseIPDB.IsTor,
			Weight:               0.8,
		}
		if input.AbuseIPDB.LastReportedAt != nil {
			ts := *input.AbuseIPDB.LastReportedAt
			abuseSignals.LastReportedAt = &ts
		}
	}

	components := make(map[string]overallComponentSignal, len(summaries))
	for _, summary := range summaries {
		components[summary.Protocol] = overallComponentSignal{
			Score:   summary.Score,
			Label:   summary.Label,
			Checks:  summary.Metrics.TotalChecks,
			Success: summary.Metrics.SuccessfulChecks,
		}
	}

	payload, err := json.Marshal(overallSignalPayload{
		Components: components,
		Combined:   result.Signals,
		AbuseIPDB:  abuseSignals,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal overall signals: %w", err)
	}

	return &domain.ProxyReputation{
		ProxyID:      input.ProxyID,
		Kind:         domain.ProxyReputationKindOverall,
		Score:        float32(finalScore),
		Label:        reputationLabelFromScore(finalScore),
		Signals:      payload,
		CalculatedAt: now,
	}, nil
}

func clampReputationScore(score float64) float64 {
	if score < 0 {
		return 0
	}
	if score > 100 {
		return 100
	}
	return score
}

func reputationLabelFromScore(score float64) string {
	switch {
	case score >= 80:
		return "good"
	case score >= 40:
		return "neutral"
	default:
		return "poor"
	}
}

func upsertProxyReputations(db *gorm.DB, reputations []domain.ProxyReputation) error {
	if len(reputations) == 0 {
		return nil
	}

	useConstraintlessFallback := false

	for start := 0; start < len(reputations); start += reputationUpsertBatchSize {
		end := min(start+reputationUpsertBatchSize, len(reputations))
		chunk := reputations[start:end]

		if useConstraintlessFallback {
			if err := upsertProxyReputationsChunkWithoutConstraint(db, chunk); err != nil {
				return err
			}
			continue
		}

		if err := upsertProxyReputationsChunk(db, chunk); err != nil {
			if isMissingUniqueConstraintError(err) {
				// Avoid full-table dedupe in the hot path. Try creating the index without cleanup.
				if ensureErr := schema.EnsureProxyReputationIndex(db); ensureErr != nil {
					log.Warn("reputation: ensure unique index failed; falling back to constraintless upsert", "error", ensureErr)
				} else if retryErr := upsertProxyReputationsChunk(db, chunk); retryErr == nil {
					continue
				} else if !isMissingUniqueConstraintError(retryErr) {
					return retryErr
				}

				useConstraintlessFallback = true
				log.Warn("reputation: missing unique constraint; using fallback upsert strategy")
				if fallbackErr := upsertProxyReputationsChunkWithoutConstraint(db, chunk); fallbackErr != nil {
					return fallbackErr
				}
				continue
			}
			return err
		}
	}

	proxyIDs := make([]uint64, 0, len(reputations))
	seen := make(map[uint64]struct{}, len(reputations))
	for _, rep := range reputations {
		if rep.ProxyID == 0 {
			continue
		}
		if _, exists := seen[rep.ProxyID]; exists {
			continue
		}
		seen[rep.ProxyID] = struct{}{}
		proxyIDs = append(proxyIDs, rep.ProxyID)
	}
	readmodel.QueueReadModelRefreshForProxyIDs(proxyIDs)
	return nil
}

func upsertProxyReputationsChunk(db *gorm.DB, reps []domain.ProxyReputation) error {
	if len(reps) == 0 {
		return nil
	}
	if pg.IsPostgresDialect(db) {
		return upsertProxyReputationsChunkPostgres(db, reps)
	}

	return db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "proxy_id"}, {Name: "kind"}},
		DoUpdates: clause.AssignmentColumns([]string{"score", "label", "signals", "calculated_at", "updated_at"}),
	}).Create(&reps).Error
}

func upsertProxyReputationsChunkPostgres(db *gorm.DB, reps []domain.ProxyReputation) error {
	deduped := dedupeProxyReputationsForUpsert(reps)
	now := time.Now().UTC()
	payload := encodePostgresReputationUpsertPayload(deduped, now)

	const query = `
WITH input AS MATERIALIZED (
	SELECT
		r.proxy_id,
		r.kind,
		r.score,
		r.label,
		r.signals,
		r.calculated_at
	FROM jsonb_to_recordset(CAST(? AS jsonb)) AS r(
		proxy_id bigint,
		kind varchar(16),
		score numeric(5,2),
		label varchar(16),
		signals jsonb,
		calculated_at timestamptz
	)
),
updated AS (
	UPDATE proxy_reputations pr
	SET score = i.score,
		label = i.label,
		signals = i.signals,
		calculated_at = i.calculated_at,
		updated_at = ?
	FROM input i
	WHERE pr.proxy_id = i.proxy_id
	  AND pr.kind = i.kind
	RETURNING pr.proxy_id, pr.kind
)
INSERT INTO proxy_reputations (proxy_id, kind, score, label, signals, calculated_at, updated_at)
SELECT
	i.proxy_id,
	i.kind,
	i.score,
	i.label,
	i.signals,
	i.calculated_at,
	?
FROM input i
WHERE NOT EXISTS (
	SELECT 1 FROM updated u WHERE u.proxy_id = i.proxy_id AND u.kind = i.kind
)
ON CONFLICT (proxy_id, kind) DO UPDATE
SET score = EXCLUDED.score,
	label = EXCLUDED.label,
	signals = EXCLUDED.signals,
	calculated_at = EXCLUDED.calculated_at,
	updated_at = EXCLUDED.updated_at`

	return db.Exec(query, payload, now, now).Error
}

func encodePostgresReputationUpsertPayload(reps []domain.ProxyReputation, now time.Time) string {
	est := 2
	for _, rep := range reps {
		est += 128 + len(rep.Signals)
	}
	buf := make([]byte, 0, est)
	buf = append(buf, '[')
	for i, rep := range reps {
		if i > 0 {
			buf = append(buf, ',')
		}
		score := float64(rep.Score)
		if math.IsNaN(score) || math.IsInf(score, 0) {
			score = 0
		}
		score = clampReputationScore(score)
		calcAt := rep.CalculatedAt
		if calcAt.IsZero() {
			calcAt = now
		}

		buf = append(buf, `{"proxy_id":`...)
		buf = strconv.AppendUint(buf, rep.ProxyID, 10)
		buf = append(buf, `,"kind":`...)
		buf = appendJSONString(buf, rep.Kind)
		buf = append(buf, `,"score":`...)
		buf = strconv.AppendFloat(buf, score, 'f', 2, 64)
		buf = append(buf, `,"label":`...)
		buf = appendJSONString(buf, rep.Label)
		buf = append(buf, `,"signals":`...)
		if len(rep.Signals) > 0 {
			buf = append(buf, rep.Signals...)
		} else {
			buf = append(buf, "null"...)
		}
		buf = append(buf, `,"calculated_at":"`...)
		buf = calcAt.UTC().AppendFormat(buf, time.RFC3339Nano)
		buf = append(buf, `"}`...)
	}
	buf = append(buf, ']')
	return string(buf)
}

func appendJSONString(buf []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == '"' || c == '\\' || c >= 0x80 {
			encoded, _ := json.Marshal(s)
			return append(buf, encoded...)
		}
	}
	buf = append(buf, '"')
	buf = append(buf, s...)
	buf = append(buf, '"')
	return buf
}

func upsertProxyReputationsChunkWithoutConstraint(db *gorm.DB, reps []domain.ProxyReputation) error {
	if len(reps) == 0 {
		return nil
	}
	if db == nil {
		return fmt.Errorf("database not initialised")
	}

	deduped := dedupeProxyReputationsForUpsert(reps)
	now := time.Now().UTC()

	return db.Transaction(func(tx *gorm.DB) error {
		for _, rep := range deduped {
			lockKey := proxyReputationAdvisoryLockKey(rep.ProxyID, rep.Kind)
			if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", lockKey).Error; err != nil {
				return err
			}

			result := tx.Model(&domain.ProxyReputation{}).
				Where("proxy_id = ? AND kind = ?", rep.ProxyID, rep.Kind).
				Updates(map[string]any{
					"score":         rep.Score,
					"label":         rep.Label,
					"signals":       rep.Signals,
					"calculated_at": rep.CalculatedAt,
					"updated_at":    now,
				})
			if result.Error != nil {
				return result.Error
			}

			if result.RowsAffected > 0 {
				continue
			}

			if err := tx.Create(&rep).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func proxyReputationAdvisoryLockKey(proxyID uint64, kind string) int64 {
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(fmt.Sprintf("%d:%s", proxyID, strings.ToLower(strings.TrimSpace(kind)))))
	return int64(hasher.Sum64())
}

func dedupeProxyReputationsForUpsert(reps []domain.ProxyReputation) []domain.ProxyReputation {
	if len(reps) <= 1 {
		return reps
	}

	type key struct {
		proxyID uint64
		kind    string
	}

	out := make([]domain.ProxyReputation, 0, len(reps))
	indexByKey := make(map[key]int, len(reps))

	for _, rep := range reps {
		k := key{
			proxyID: rep.ProxyID,
			kind:    strings.ToLower(strings.TrimSpace(rep.Kind)),
		}

		if idx, exists := indexByKey[k]; exists {
			out[idx] = rep
			continue
		}

		indexByKey[k] = len(out)
		out = append(out, rep)
	}

	return out
}

func isMissingUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "42P10")
}

func GetProxyReputations(ctx context.Context, proxyIDs []uint64) (map[uint64][]domain.ProxyReputation, error) {
	result := make(map[uint64][]domain.ProxyReputation, len(proxyIDs))
	if len(proxyIDs) == 0 {
		return result, nil
	}
	if pg.DB == nil {
		return nil, fmt.Errorf("database not initialised")
	}

	db := pg.DB.WithContext(ctx)

	var rows []domain.ProxyReputation
	if err := db.
		Where("proxy_id IN ?", proxyIDs).
		Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("load proxy reputations: %w", err)
	}

	for _, row := range rows {
		result[row.ProxyID] = append(result[row.ProxyID], row)
	}

	return result, nil
}

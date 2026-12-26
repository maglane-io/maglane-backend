package evidence

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// CheckerConfigKey uniquely identifies one workspace checker configuration key.
type CheckerConfigKey struct {
	WorkspaceID uint
	ConfigKey   string
}

// EnsureCheckerConfigIDs resolves each non-empty (workspace_id, config_key)
// pair to its persistent checker_configs.id, inserting any missing rows safely
// under concurrency. Known pairs are resolved with a single read-only SELECT.
func EnsureCheckerConfigIDs(tx *gorm.DB, keys []CheckerConfigKey) (map[CheckerConfigKey]int32, error) {
	result := make(map[CheckerConfigKey]int32, len(keys))
	if tx == nil || len(keys) == 0 {
		return result, nil
	}

	unique := make([]CheckerConfigKey, 0, len(keys))
	seen := make(map[CheckerConfigKey]struct{}, len(keys))
	for _, key := range keys {
		if key.WorkspaceID == 0 {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, key)
	}
	if len(unique) == 0 {
		return result, nil
	}
	sort.Slice(unique, func(i, j int) bool {
		if unique[i].WorkspaceID != unique[j].WorkspaceID {
			return unique[i].WorkspaceID < unique[j].WorkspaceID
		}
		return unique[i].ConfigKey < unique[j].ConfigKey
	})

	if err := selectCheckerConfigIDs(tx, unique, result); err != nil {
		return nil, err
	}

	missing := make([]domain.CheckerConfig, 0)
	missingKeys := make([]CheckerConfigKey, 0)
	for _, key := range unique {
		if result[key] > 0 {
			continue
		}
		missing = append(missing, domain.CheckerConfig{WorkspaceID: key.WorkspaceID, ConfigKey: key.ConfigKey})
		missingKeys = append(missingKeys, key)
	}
	if len(missing) == 0 {
		return result, nil
	}

	if err := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "workspace_id"}, {Name: "config_key"}},
		DoNothing: true,
	}).CreateInBatches(&missing, 1000).Error; err != nil {
		return nil, fmt.Errorf("insert checker configs: %w", err)
	}

	if err := selectCheckerConfigIDs(tx, missingKeys, result); err != nil {
		return nil, err
	}
	return result, nil
}

func selectCheckerConfigIDs(tx *gorm.DB, keys []CheckerConfigKey, out map[CheckerConfigKey]int32) error {
	const chunkSize = 500
	for start := 0; start < len(keys); start += chunkSize {
		chunk := keys[start:min(start+chunkSize, len(keys))]
		var rows []domain.CheckerConfig
		if pg.IsPostgresDialect(tx) {
			values := make([]string, len(chunk))
			args := make([]any, 0, len(chunk)*2)
			for i, key := range chunk {
				values[i] = "(?::bigint, ?::varchar)"
				args = append(args, key.WorkspaceID, key.ConfigKey)
			}
			query := `SELECT cc.id, cc.workspace_id, cc.config_key
				FROM checker_configs cc
				JOIN (VALUES ` + strings.Join(values, ",") + `) AS v(workspace_id, config_key)
				  ON cc.workspace_id = v.workspace_id AND cc.config_key = v.config_key`
			if err := tx.Raw(query, args...).Scan(&rows).Error; err != nil {
				return fmt.Errorf("select checker configs: %w", err)
			}
		} else {
			clauses := make([]string, len(chunk))
			args := make([]any, 0, len(chunk)*2)
			for i, key := range chunk {
				clauses[i] = "(workspace_id = ? AND config_key = ?)"
				args = append(args, key.WorkspaceID, key.ConfigKey)
			}
			if err := tx.Table("checker_configs").
				Select("id, workspace_id, config_key").
				Where(strings.Join(clauses, " OR "), args...).
				Scan(&rows).Error; err != nil {
				return fmt.Errorf("select checker configs: %w", err)
			}
		}
		for _, row := range rows {
			out[CheckerConfigKey{WorkspaceID: row.WorkspaceID, ConfigKey: row.ConfigKey}] = row.ID
		}
	}
	return nil
}

// LoadCheckerConfigMapByIDs fetches checker_configs rows by their positive IDs.
func LoadCheckerConfigMapByIDs(db *gorm.DB, ids []int32) (map[int32]domain.CheckerConfig, error) {
	result := make(map[int32]domain.CheckerConfig, len(ids))
	if db == nil || len(ids) == 0 {
		return result, nil
	}
	unique := make([]int32, 0, len(ids))
	seen := make(map[int32]struct{}, len(ids))
	for _, id := range ids {
		if id < 0 {
			id = -id
		}
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return result, nil
	}
	var rows []domain.CheckerConfig
	if err := db.Table("checker_configs").Select("id, workspace_id, config_key").Where("id IN ?", unique).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("load checker configs: %w", err)
	}
	for _, row := range rows {
		result[row.ID] = row
	}
	return result, nil
}

// EnsureResponseBodyIDs deduplicates and compresses non-empty response bodies
// into proxy_response_bodies, returning each body's persistent ID. Existing
// bodies have last_seen_at bumped only when older than 12 hours to avoid write
// amplification on repeated checks.
func EnsureResponseBodyIDs(tx *gorm.DB, bodies map[string]time.Time) (map[string]int32, error) {
	result := make(map[string]int32, len(bodies))
	if tx == nil || len(bodies) == 0 {
		return result, nil
	}

	type bodyEntry struct {
		raw    string
		hash   []byte
		seenAt time.Time
	}
	entries := make([]bodyEntry, 0, len(bodies))
	byHash := make(map[string]bodyEntry, len(bodies))
	for body, seenAt := range bodies {
		if body == "" {
			continue
		}
		if seenAt.IsZero() {
			seenAt = time.Now().UTC()
		}
		hash := domain.HashResponseBody(body)
		entry := bodyEntry{raw: body, hash: hash, seenAt: seenAt.UTC()}
		entries = append(entries, entry)
		byHash[string(hash)] = entry
	}
	if len(entries) == 0 {
		return result, nil
	}

	// Sort deterministically by body_hash so concurrent writers acquire unique
	// index locks on proxy_response_bodies(body_hash) in the same global order.
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].hash, entries[j].hash) < 0
	})
	hashes := make([][]byte, len(entries))
	for i, entry := range entries {
		hashes[i] = entry.hash
	}

	existing := make(map[string]struct {
		id         int32
		lastSeenAt time.Time
	}, len(entries))
	isPostgres := pg.IsPostgresDialect(tx)
	const sqliteChunkSize = 500
	if isPostgres {
		rows, err := tx.Raw(
			`SELECT id, body_hash, last_seen_at FROM proxy_response_bodies WHERE body_hash = ANY(?::bytea[])`,
			pg.ByteaArray(hashes),
		).Rows()
		if err != nil {
			return nil, fmt.Errorf("select response bodies: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var id int32
			var bodyHash []byte
			var lastSeenAt time.Time
			if err := rows.Scan(&id, &bodyHash, &lastSeenAt); err != nil {
				return nil, fmt.Errorf("scan response bodies: %w", err)
			}
			existing[string(bodyHash)] = struct {
				id         int32
				lastSeenAt time.Time
			}{id: id, lastSeenAt: lastSeenAt}
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate response bodies: %w", err)
		}
	} else {
		for start := 0; start < len(hashes); start += sqliteChunkSize {
			var rows []struct {
				ID         int32
				BodyHash   []byte
				LastSeenAt time.Time
			}
			if err := tx.Table("proxy_response_bodies").
				Select("id, body_hash, last_seen_at").
				Where("body_hash IN ?", hashes[start:min(start+sqliteChunkSize, len(hashes))]).
				Scan(&rows).Error; err != nil {
				return nil, fmt.Errorf("select response bodies: %w", err)
			}
			for _, row := range rows {
				existing[string(row.BodyHash)] = struct {
					id         int32
					lastSeenAt time.Time
				}{id: row.ID, lastSeenAt: row.LastSeenAt}
			}
		}
	}

	missingEntries := make([]bodyEntry, 0)
	missingHashes := make([][]byte, 0)
	staleIDs := make([]int32, 0)
	var latestSeen time.Time
	for _, entry := range entries {
		key := string(entry.hash)
		if ex, ok := existing[key]; ok {
			result[entry.raw] = ex.id
			if entry.seenAt.Sub(ex.lastSeenAt) > 12*time.Hour {
				staleIDs = append(staleIDs, ex.id)
				if entry.seenAt.After(latestSeen) {
					latestSeen = entry.seenAt
				}
			}
			continue
		}
		missingEntries = append(missingEntries, entry)
		missingHashes = append(missingHashes, entry.hash)
	}

	if len(staleIDs) > 0 {
		sort.Slice(staleIDs, func(i, j int) bool { return staleIDs[i] < staleIDs[j] })
		if isPostgres {
			if err := tx.Exec(`
				UPDATE proxy_response_bodies prb
				SET last_seen_at = ?
				FROM (
					SELECT id FROM proxy_response_bodies
					WHERE id = ANY(?::integer[]) AND last_seen_at < ?
					ORDER BY id ASC
					FOR UPDATE
				) locked
				WHERE prb.id = locked.id
			`, latestSeen, pg.Int32Array(staleIDs), latestSeen).Error; err != nil {
				return nil, fmt.Errorf("touch response bodies: %w", err)
			}
		} else {
			if err := tx.Table("proxy_response_bodies").
				Where("id IN ? AND last_seen_at < ?", staleIDs, latestSeen).
				Update("last_seen_at", latestSeen).Error; err != nil {
				return nil, fmt.Errorf("touch response bodies: %w", err)
			}
		}
	}

	if len(missingEntries) > 0 {
		encodedBodies := make([][]byte, len(missingEntries))
		workers := 1
		if len(missingEntries) >= 128 {
			workers = min(runtime.GOMAXPROCS(0), len(missingEntries)/64)
			if workers > 8 {
				workers = 8
			}
		}
		if workers <= 1 {
			var encoder domain.ResponseBodyEncoder
			for i, entry := range missingEntries {
				encodedBodies[i] = encoder.Encode(entry.raw)
			}
		} else {
			var wg sync.WaitGroup
			chunk := (len(missingEntries) + workers - 1) / workers
			for w := 0; w < workers; w++ {
				start := w * chunk
				if start >= len(missingEntries) {
					break
				}
				end := min(start+chunk, len(missingEntries))
				wg.Add(1)
				go func(start, end int) {
					defer wg.Done()
					var encoder domain.ResponseBodyEncoder
					for i := start; i < end; i++ {
						encodedBodies[i] = encoder.Encode(missingEntries[i].raw)
					}
				}(start, end)
			}
			wg.Wait()
		}

		unresolvedHashes := missingHashes
		if isPostgres {
			hashBlob := make([]byte, 0, len(missingEntries)*32)
			totalBodyBytes := 0
			minSeen := missingEntries[0].seenAt
			maxSeen := missingEntries[0].seenAt
			for i, entry := range missingEntries {
				totalBodyBytes += len(encodedBodies[i])
				if entry.seenAt.Before(minSeen) {
					minSeen = entry.seenAt
				}
				if entry.seenAt.After(maxSeen) {
					maxSeen = entry.seenAt
				}
			}
			bodyBlob := make([]byte, 0, totalBodyBytes)
			bodyOffs := make([]int32, len(missingEntries))
			bodyLens := make([]int32, len(missingEntries))
			for i, entry := range missingEntries {
				hashBlob = append(hashBlob, entry.hash...)
				bodyOffs[i] = int32(len(bodyBlob) + 1)
				bodyLens[i] = int32(len(encodedBodies[i]))
				bodyBlob = append(bodyBlob, encodedBodies[i]...)
			}
			var packed []byte
			if maxSeen.Sub(minSeen) <= time.Minute {
				if err := tx.Raw(`
					WITH ins AS (
						INSERT INTO proxy_response_bodies (last_seen_at, body_hash, body)
						SELECT ?, substr(?::bytea, (v.ord::int * 32 - 31), 32), substr(?::bytea, v.off, v.len)
						FROM unnest(?::integer[], ?::integer[]) WITH ORDINALITY AS v(off, len, ord)
						ON CONFLICT (body_hash) DO NOTHING
						RETURNING id, body_hash
					)
					SELECT COALESCE(string_agg(int4send(id) || body_hash, ''::bytea), ''::bytea) FROM ins
				`, maxSeen, pg.RawBytes(hashBlob), pg.RawBytes(bodyBlob), pg.Int32Array(bodyOffs), pg.Int32Array(bodyLens)).Row().Scan(&packed); err != nil {
					return nil, fmt.Errorf("insert response bodies: %w", err)
				}
			} else {
				seenAtTimes := make([]time.Time, len(missingEntries))
				for i, entry := range missingEntries {
					seenAtTimes[i] = entry.seenAt
				}
				if err := tx.Raw(`
					WITH ins AS (
						INSERT INTO proxy_response_bodies (last_seen_at, body_hash, body)
						SELECT v.last_seen_at, substr(?::bytea, (v.ord::int * 32 - 31), 32), substr(?::bytea, v.off, v.len)
						FROM unnest(?::timestamptz[], ?::integer[], ?::integer[]) WITH ORDINALITY AS v(last_seen_at, off, len, ord)
						ON CONFLICT (body_hash) DO NOTHING
						RETURNING id, body_hash
					)
					SELECT COALESCE(string_agg(int4send(id) || body_hash, ''::bytea), ''::bytea) FROM ins
				`, pg.RawBytes(hashBlob), pg.RawBytes(bodyBlob), pg.TimestamptzArray(seenAtTimes), pg.Int32Array(bodyOffs), pg.Int32Array(bodyLens)).Row().Scan(&packed); err != nil {
					return nil, fmt.Errorf("insert response bodies: %w", err)
				}
			}
			for pos := 0; pos+36 <= len(packed); pos += 36 {
				id := int32(binary.BigEndian.Uint32(packed[pos : pos+4]))
				key := string(packed[pos+4 : pos+36])
				if entry, ok := byHash[key]; ok {
					result[entry.raw] = id
				}
			}
			unresolvedHashes = make([][]byte, 0)
			for _, hash := range missingHashes {
				if entry, ok := byHash[string(hash)]; ok && result[entry.raw] == 0 {
					unresolvedHashes = append(unresolvedHashes, hash)
				}
			}
			if len(unresolvedHashes) > 0 {
				var resolvedPacked []byte
				if err := tx.Raw(
					`SELECT COALESCE(string_agg(int4send(id) || body_hash, ''::bytea), ''::bytea) FROM proxy_response_bodies WHERE body_hash = ANY(?::bytea[])`,
					pg.ByteaArray(unresolvedHashes),
				).Row().Scan(&resolvedPacked); err != nil {
					return nil, fmt.Errorf("resolve response bodies: %w", err)
				}
				for pos := 0; pos+36 <= len(resolvedPacked); pos += 36 {
					id := int32(binary.BigEndian.Uint32(resolvedPacked[pos : pos+4]))
					key := string(resolvedPacked[pos+4 : pos+36])
					if entry, ok := byHash[key]; ok {
						result[entry.raw] = id
					}
				}
			}
		} else {
			missingRows := make([]domain.ProxyResponseBody, len(missingEntries))
			for i, entry := range missingEntries {
				missingRows[i] = domain.ProxyResponseBody{
					BodyHash:   entry.hash,
					Body:       encodedBodies[i],
					LastSeenAt: entry.seenAt,
				}
			}
			if err := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "body_hash"}},
				DoNothing: true,
			}).CreateInBatches(&missingRows, 500).Error; err != nil {
				return nil, fmt.Errorf("insert response bodies: %w", err)
			}
			for start := 0; start < len(unresolvedHashes); start += sqliteChunkSize {
				var rows []struct {
					ID       int32
					BodyHash []byte
				}
				if err := tx.Table("proxy_response_bodies").
					Select("id, body_hash").
					Where("body_hash IN ?", unresolvedHashes[start:min(start+sqliteChunkSize, len(unresolvedHashes))]).
					Scan(&rows).Error; err != nil {
					return nil, fmt.Errorf("resolve response bodies: %w", err)
				}
				for _, row := range rows {
					if entry, ok := byHash[string(row.BodyHash)]; ok {
						result[entry.raw] = row.ID
					}
				}
			}
		}
	}

	return result, nil
}

// LoadResponseBodiesByIDs fetches and decodes response bodies by their IDs.
func LoadResponseBodiesByIDs(db *gorm.DB, ids []int32) (map[int32]string, error) {
	result := make(map[int32]string, len(ids))
	if db == nil || len(ids) == 0 {
		return result, nil
	}
	unique := make([]int32, 0, len(ids))
	seen := make(map[int32]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return result, nil
	}
	var rows []struct {
		ID   int32
		Body []byte
	}
	if err := db.Table("proxy_response_bodies").Select("id, body").Where("id IN ?", unique).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("load response bodies: %w", err)
	}
	for _, row := range rows {
		result[row.ID] = domain.DecodeResponseBody(row.Body)
	}
	return result, nil
}

// PrepareProxyStatisticsForInsert resolves evidence config IDs (reusing any
// pre-resolved IDs in presetConfigs) and deduplicated response body IDs,
// populating EvidenceID, EvidenceIDs, and ResponseBodyID on each statistic.
func PrepareProxyStatisticsForInsert(tx *gorm.DB, stats []domain.ProxyStatistic, presetConfigs map[CheckerConfigKey]int32) (map[CheckerConfigKey]int32, error) {
	configIDs := make(map[CheckerConfigKey]int32, len(presetConfigs))
	for k, v := range presetConfigs {
		if v > 0 {
			configIDs[k] = v
		}
	}

	var unresolvedKeys []CheckerConfigKey
	var bodies map[string]time.Time
	now := time.Now().UTC()

	for i := range stats {
		for _, ev := range stats[i].CheckEvidence {
			if ev.WorkspaceID == 0 {
				continue
			}
			key := CheckerConfigKey{WorkspaceID: ev.WorkspaceID, ConfigKey: ev.ConfigKey}
			if configIDs[key] == 0 {
				unresolvedKeys = append(unresolvedKeys, key)
			}
		}
		if stats[i].ResponseBody != "" && stats[i].ResponseBodyID == nil {
			if bodies == nil {
				bodies = make(map[string]time.Time)
			}
			seenAt := stats[i].CreatedAt
			if seenAt.IsZero() {
				seenAt = now
			}
			if prev, ok := bodies[stats[i].ResponseBody]; !ok || seenAt.After(prev) {
				bodies[stats[i].ResponseBody] = seenAt
			}
		}
	}

	if len(unresolvedKeys) > 0 {
		resolved, err := EnsureCheckerConfigIDs(tx, unresolvedKeys)
		if err != nil {
			return nil, err
		}
		for k, v := range resolved {
			configIDs[k] = v
		}
	}

	var bodyIDs map[string]int32
	if len(bodies) > 0 {
		var err error
		bodyIDs, err = EnsureResponseBodyIDs(tx, bodies)
		if err != nil {
			return nil, err
		}
	}

	for i := range stats {
		if len(stats[i].CheckEvidence) > 0 && stats[i].EvidenceID == nil && len(stats[i].EvidenceIDs) == 0 {
			EncodeStatisticEvidence(&stats[i], configIDs)
		}
		if stats[i].ResponseBody != "" && stats[i].ResponseBodyID == nil {
			if id := bodyIDs[stats[i].ResponseBody]; id > 0 {
				stats[i].ResponseBodyID = new(id)
			}
		}
	}

	return configIDs, nil
}

// EncodeStatisticEvidence writes signed checker_configs.id values onto stat.
func EncodeStatisticEvidence(stat *domain.ProxyStatistic, configIDs map[CheckerConfigKey]int32) {
	if stat == nil || len(stat.CheckEvidence) == 0 {
		return
	}
	encoded := make([]int32, 0, len(stat.CheckEvidence))
	for _, ev := range stat.CheckEvidence {
		if ev.WorkspaceID == 0 {
			continue
		}
		id := configIDs[CheckerConfigKey{WorkspaceID: ev.WorkspaceID, ConfigKey: ev.ConfigKey}]
		if id <= 0 {
			continue
		}
		if !ev.Alive {
			id = -id
		}
		encoded = append(encoded, id)
	}
	switch len(encoded) {
	case 0:
		stat.EvidenceID = nil
		stat.EvidenceIDs = nil
	case 1:
		stat.EvidenceID = new(encoded[0])
		stat.EvidenceIDs = nil
	default:
		stat.EvidenceID = nil
		stat.EvidenceIDs = domain.Int32Array(encoded)
	}
}

// HydrateProxyStatistics restores CheckEvidence and ResponseBody on loaded
// ProxyStatistic rows from checker_configs and proxy_response_bodies.
func HydrateProxyStatistics(db *gorm.DB, stats []domain.ProxyStatistic) error {
	if db == nil || len(stats) == 0 {
		return nil
	}
	var configIDs []int32
	var bodyIDs []int32
	for i := range stats {
		if stats[i].EvidenceID != nil && *stats[i].EvidenceID != 0 {
			configIDs = append(configIDs, *stats[i].EvidenceID)
		}
		for _, v := range stats[i].EvidenceIDs {
			if v != 0 {
				configIDs = append(configIDs, v)
			}
		}
		if stats[i].ResponseBodyID != nil && *stats[i].ResponseBodyID > 0 {
			bodyIDs = append(bodyIDs, *stats[i].ResponseBodyID)
		}
	}
	configs, err := LoadCheckerConfigMapByIDs(db, configIDs)
	if err != nil {
		return err
	}
	bodies, err := LoadResponseBodiesByIDs(db, bodyIDs)
	if err != nil {
		return err
	}
	for i := range stats {
		DecodeStatisticEvidence(&stats[i], configs)
		if stats[i].ResponseBodyID != nil {
			stats[i].ResponseBody = bodies[*stats[i].ResponseBodyID]
		}
	}
	return nil
}

// DecodeStatisticEvidence populates stat.CheckEvidence from its compact
// EvidenceID / EvidenceIDs columns using the loaded checker_configs map.
func DecodeStatisticEvidence(stat *domain.ProxyStatistic, configs map[int32]domain.CheckerConfig) {
	if stat == nil {
		return
	}
	if stat.EvidenceID != nil && *stat.EvidenceID != 0 {
		v := *stat.EvidenceID
		id, alive := v, true
		if id < 0 {
			id, alive = -id, false
		}
		if cfg, ok := configs[id]; ok {
			stat.CheckEvidence = []domain.WorkspaceCheckEvidence{{
				WorkspaceID: cfg.WorkspaceID,
				ConfigKey:   cfg.ConfigKey,
				Alive:       alive,
			}}
		}
		return
	}
	if len(stat.EvidenceIDs) == 0 {
		return
	}
	out := make([]domain.WorkspaceCheckEvidence, 0, len(stat.EvidenceIDs))
	for _, v := range stat.EvidenceIDs {
		if v == 0 {
			continue
		}
		id, alive := v, true
		if id < 0 {
			id, alive = -id, false
		}
		if cfg, ok := configs[id]; ok {
			out = append(out, domain.WorkspaceCheckEvidence{
				WorkspaceID: cfg.WorkspaceID,
				ConfigKey:   cfg.ConfigKey,
				Alive:       alive,
			})
		}
	}
	stat.CheckEvidence = out
}

// WorkspaceStatisticEvidenceFilterSQL returns a WHERE predicate matching legacy
// unattributed statistics or rows carrying evidence for the given workspace.
// Both subqueries on checker_configs are uncorrelated so PostgreSQL evaluates
// them once (as a hashed SubPlan / InitPlan) instead of rescanning checker_configs
// per statistics row as a workspace accumulates settings versions.
func WorkspaceStatisticEvidenceFilterSQL(sqlite bool, table string, workspaceID uint) (string, []any) {
	if sqlite {
		return "(" + table + ".evidence_id IS NULL AND " + table + ".evidence_ids IS NULL) OR (" +
				table + ".evidence_id IS NOT NULL AND ABS(" + table + ".evidence_id) IN (SELECT id FROM checker_configs WHERE workspace_id = ?)) OR (" +
				table + ".evidence_ids IS NOT NULL AND EXISTS (SELECT 1 FROM json_each(" + table + ".evidence_ids) e WHERE ABS(CAST(e.value AS INTEGER)) IN (SELECT id FROM checker_configs WHERE workspace_id = ?)))",
			[]any{workspaceID, workspaceID}
	}
	return "(" + table + ".evidence_id IS NULL AND " + table + ".evidence_ids IS NULL) OR (" +
			table + ".evidence_id IS NOT NULL AND ABS(" + table + ".evidence_id) IN (SELECT id FROM checker_configs WHERE workspace_id = ?)) OR (" +
			table + ".evidence_ids IS NOT NULL AND " + table + ".evidence_ids && ARRAY(SELECT s.id FROM checker_configs cc CROSS JOIN LATERAL (VALUES (cc.id), (-cc.id)) AS s(id) WHERE cc.workspace_id = ?))",
		[]any{workspaceID, workspaceID}
}

// WorkspaceStatisticAliveExprSQL returns a boolean expression yielding the
// given workspace's verdict for one proxy_statistics row using uncorrelated
// lookups against checker_configs so cost stays flat as versions accumulate.
func WorkspaceStatisticAliveExprSQL(sqlite bool, table string, workspaceID uint) (string, []any) {
	if sqlite {
		return "CASE WHEN " + table + ".evidence_id IS NULL AND " + table + ".evidence_ids IS NULL THEN " + table + ".alive " +
				"WHEN " + table + ".evidence_id IS NOT NULL THEN " + table + ".evidence_id IN (SELECT id FROM checker_configs WHERE workspace_id = ?) " +
				"ELSE EXISTS (SELECT 1 FROM json_each(" + table + ".evidence_ids) e WHERE CAST(e.value AS INTEGER) IN (SELECT id FROM checker_configs WHERE workspace_id = ?)) END",
			[]any{workspaceID, workspaceID}
	}
	return "CASE WHEN " + table + ".evidence_id IS NULL AND " + table + ".evidence_ids IS NULL THEN " + table + ".alive " +
			"WHEN " + table + ".evidence_id IS NOT NULL THEN " + table + ".evidence_id IN (SELECT id FROM checker_configs WHERE workspace_id = ?) " +
			"ELSE " + table + ".evidence_ids && ARRAY(SELECT id FROM checker_configs WHERE workspace_id = ?) END",
		[]any{workspaceID, workspaceID}
}

// WorkspaceStatisticConfigMatchExprSQL returns a non-null boolean predicate
// matching one protocol_id and checker_configs.id (either alive or dead).
func WorkspaceStatisticConfigMatchExprSQL(sqlite bool, table string, protocolID int, configID int32) (string, []any) {
	if sqlite {
		return "COALESCE(" + table + ".protocol_id = ? AND (COALESCE(" + table + ".evidence_id IN (?, ?), 0) OR EXISTS (SELECT 1 FROM json_each(" + table + ".evidence_ids) e WHERE CAST(e.value AS INTEGER) IN (?, ?))), 0)",
			[]any{protocolID, configID, -configID, configID, -configID}
	}
	return "COALESCE(" + table + ".protocol_id = ? AND (COALESCE(" + table + ".evidence_id IN (?, ?), FALSE) OR COALESCE(? = ANY(" + table + ".evidence_ids), FALSE) OR COALESCE(? = ANY(" + table + ".evidence_ids), FALSE)), FALSE)",
		[]any{protocolID, configID, -configID, configID, -configID}
}

package schema

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

func PrepareCheckerSettingsSchema(db *gorm.DB) error {
	if db.Dialector.Name() != "postgres" {
		return nil
	}
	if err := ensureCheckerConfigTablesPostgres(db); err != nil {
		return err
	}
	if db.Migrator().HasTable(&domain.Workspace{}) {
		for _, column := range []string{
			"checker_http_config_id integer NOT NULL DEFAULT 0",
			"checker_https_config_id integer NOT NULL DEFAULT 0",
			"checker_socks4_config_id integer NOT NULL DEFAULT 0",
			"checker_socks5_config_id integer NOT NULL DEFAULT 0",
		} {
			if err := db.Exec("ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS " + column).Error; err != nil {
				return err
			}
		}
		if err := backfillWorkspaceCheckerConfigIDs(db); err != nil {
			return err
		}
	}
	if db.Migrator().HasTable(&domain.ProxyCheckerPlan{}) {
		if err := migrateProxyCheckerPlansConfigIDPostgres(db); err != nil {
			return err
		}
	}
	if db.Migrator().HasTable(&domain.ProxyReputation{}) {
		if err := EnsureProxyReputationSchema(db); err != nil {
			return err
		}
	}
	if db.Migrator().HasTable(&domain.UserProxyFilterIndex{}) {
		if err := prepareProxyFilterIndexCompactPostgres(db); err != nil {
			return err
		}
	}
	if !db.Migrator().HasTable(&domain.ProxyLatestStatistic{}) {
		return nil
	}
	for _, column := range []string{
		"workspace_id bigint NOT NULL DEFAULT 0",
		"config_id integer NOT NULL DEFAULT 0",
		"transport_protocol varchar(8) NOT NULL DEFAULT ''",
	} {
		if err := db.Exec("ALTER TABLE proxy_latest_statistics ADD COLUMN IF NOT EXISTS " + column).Error; err != nil {
			return err
		}
	}
	hasLegacyConfigKey := db.Migrator().HasColumn("proxy_latest_statistics", "config_key")
	if hasLegacyConfigKey {
		if err := db.Exec(`
			INSERT INTO checker_configs (workspace_id, config_key)
			SELECT DISTINCT workspace_id, config_key
			FROM proxy_latest_statistics
			WHERE workspace_id > 0 AND COALESCE(config_key, '') <> ''
			ON CONFLICT (workspace_id, config_key) DO NOTHING
		`).Error; err != nil {
			return fmt.Errorf("seed checker configs from latest statistics: %w", err)
		}
		if err := db.Exec(`
			UPDATE proxy_latest_statistics pls
			SET config_id = cc.id
			FROM checker_configs cc
			WHERE pls.config_id = 0
			  AND pls.workspace_id = cc.workspace_id
			  AND pls.config_key = cc.config_key
			  AND COALESCE(pls.config_key, '') <> ''
		`).Error; err != nil {
			return fmt.Errorf("backfill latest statistics config_id: %w", err)
		}
	}

	var primary struct {
		Name    string
		Columns string
	}
	if err := db.Raw(`
		SELECT c.conname AS name,
		       COALESCE(string_agg(a.attname, ',' ORDER BY ord.pos), '') AS columns
		FROM pg_constraint c
		CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS ord(attnum, pos)
		JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ord.attnum
		WHERE c.conrelid = 'proxy_latest_statistics'::regclass
		  AND c.contype = 'p'
		GROUP BY c.conname
	`).Scan(&primary).Error; err != nil {
		return err
	}
	if primary.Columns != "workspace_id,config_id,proxy_id,protocol_id" {
		if err := db.Transaction(func(tx *gorm.DB) error {
			if primary.Name != "" {
				if err := tx.Exec(`ALTER TABLE proxy_latest_statistics DROP CONSTRAINT "` + strings.ReplaceAll(primary.Name, `"`, `""`) + `"`).Error; err != nil {
					return err
				}
			}
			return tx.Exec("ALTER TABLE proxy_latest_statistics ADD PRIMARY KEY (workspace_id, config_id, proxy_id, protocol_id)").Error
		}); err != nil {
			return err
		}
	}

	cleanupStmts := []string{
		`DROP INDEX IF EXISTS idx_latest_protocol_alive`,
		`DROP INDEX IF EXISTS idx_proxy_latest_statistics_checked_at`,
		`DROP INDEX IF EXISTS idx_proxy_latest_statistics_proxy_checked_stat`,
		`ALTER TABLE proxy_latest_statistics DROP COLUMN IF EXISTS config_key`,
		`ALTER TABLE proxy_latest_statistics DROP COLUMN IF EXISTS created_at`,
		`ALTER TABLE proxy_latest_statistics DROP COLUMN IF EXISTS updated_at`,
	}
	for _, stmt := range cleanupStmts {
		if err := db.Exec(stmt).Error; err != nil {
			return err
		}
	}
	return narrowLatestStatisticColumnTypesPostgres(db)
}

func EnsureCheckerSettingsSchema(db *gorm.DB) error {
	if !db.Migrator().HasTable(&domain.Workspace{}) {
		return nil
	}
	if err := db.AutoMigrate(&domain.CheckerConfig{}, &domain.ProxyResponseBody{}, &domain.ProxyCheckerPlan{}, &domain.CheckerProxyChange{}); err != nil {
		return err
	}
	if err := backfillWorkspaceCheckerConfigIDs(db); err != nil {
		return err
	}
	if db.Dialector.Name() == "postgres" && db.Migrator().HasTable(&domain.ManagedProxy{}) {
		if err := db.Exec(`DO $$ BEGIN
IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'proxy_checker_plans'::regclass AND conname = 'fk_proxy_checker_plans_managed_proxy') THEN
ALTER TABLE proxy_checker_plans ADD CONSTRAINT fk_proxy_checker_plans_managed_proxy FOREIGN KEY (workspace_id, proxy_id) REFERENCES user_proxies (workspace_id, proxy_id) ON UPDATE CASCADE ON DELETE CASCADE;
END IF; END $$;`).Error; err != nil {
			return err
		}
	}
	if db.Dialector.Name() == "postgres" && db.Migrator().HasTable(&domain.ManagedProxy{}) {
		if err := db.Exec(`ALTER TABLE checker_proxy_changes DROP CONSTRAINT IF EXISTS fk_checker_proxy_changes_managed_proxy`).Error; err != nil {
			return err
		}
		if err := db.Exec(`DO $$ BEGIN
IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'checker_proxy_changes'::regclass AND conname = 'fk_checker_proxy_changes_workspace') THEN
ALTER TABLE checker_proxy_changes ADD CONSTRAINT fk_checker_proxy_changes_workspace FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON UPDATE CASCADE ON DELETE CASCADE;
END IF; END $$;`).Error; err != nil {
			return err
		}
	}
	if db.Dialector.Name() != "postgres" || !db.Migrator().HasTable(&domain.ProxyStatistic{}) {
		return nil
	}
	if err := ensureCheckerConfigTablesPostgres(db); err != nil {
		return err
	}
	for _, column := range []string{
		"evidence_id integer",
		"evidence_ids integer[]",
		"response_body_id integer",
		"transport_protocol varchar(8) NOT NULL DEFAULT ''",
		"check_timeout integer NOT NULL DEFAULT 0",
		"check_retries smallint NOT NULL DEFAULT 0",
	} {
		if err := db.Exec("ALTER TABLE proxy_statistics ADD COLUMN IF NOT EXISTS " + column).Error; err != nil {
			return fmt.Errorf("checker history attribution: %w", err)
		}
	}
	if err := migrateLegacyProxyStatisticsPostgres(db); err != nil {
		return err
	}
	return ensureProxyStatisticsCompactLayoutPostgres(db)
}

func ensureCheckerConfigTablesPostgres(db *gorm.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS checker_configs (
			id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
			workspace_id bigint NOT NULL,
			config_key varchar(64) NOT NULL
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_checker_configs_workspace_key ON checker_configs (workspace_id, config_key)`,
		`CREATE TABLE IF NOT EXISTS proxy_response_bodies (
			id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
			last_seen_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
			body_hash bytea NOT NULL,
			body bytea NOT NULL
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_proxy_response_bodies_body_hash ON proxy_response_bodies (body_hash)`,
		`CREATE INDEX IF NOT EXISTS idx_proxy_response_bodies_last_seen_at ON proxy_response_bodies (last_seen_at)`,
	}
	for _, stmt := range stmts {
		if err := db.Exec(stmt).Error; err != nil {
			return fmt.Errorf("checker config tables: %w", err)
		}
	}
	return nil
}

func backfillWorkspaceCheckerConfigIDs(db *gorm.DB) error {
	if !db.Migrator().HasTable(&domain.Workspace{}) || !db.Migrator().HasTable(&domain.CheckerConfig{}) {
		return nil
	}
	pairs := []struct {
		keyCol string
		idCol  string
	}{
		{"checker_http_key", "checker_http_config_id"},
		{"checker_https_key", "checker_https_config_id"},
		{"checker_socks4_key", "checker_socks4_config_id"},
		{"checker_socks5_key", "checker_socks5_config_id"},
	}
	for _, pair := range pairs {
		if !db.Migrator().HasColumn("workspaces", pair.keyCol) || !db.Migrator().HasColumn("workspaces", pair.idCol) {
			continue
		}
		if err := db.Exec(fmt.Sprintf(`
			INSERT INTO checker_configs (workspace_id, config_key)
			SELECT DISTINCT id, %s
			FROM workspaces
			WHERE COALESCE(%s, '') <> ''
			ON CONFLICT (workspace_id, config_key) DO NOTHING
		`, pair.keyCol, pair.keyCol)).Error; err != nil {
			return fmt.Errorf("seed checker configs from workspaces.%s: %w", pair.keyCol, err)
		}
		if pg.IsPostgresDialect(db) {
			if err := db.Exec(fmt.Sprintf(`
				UPDATE workspaces w
				SET %s = COALESCE(cc.id, 0)
				FROM (SELECT id, %s AS key FROM workspaces) src
				LEFT JOIN checker_configs cc ON cc.workspace_id = src.id AND cc.config_key = src.key
				WHERE w.id = src.id
				  AND w.%s IS DISTINCT FROM COALESCE(cc.id, 0)
			`, pair.idCol, pair.keyCol, pair.idCol)).Error; err != nil {
				return fmt.Errorf("backfill workspaces.%s: %w", pair.idCol, err)
			}
		} else {
			if err := db.Exec(fmt.Sprintf(`
				UPDATE workspaces
				SET %s = COALESCE((
					SELECT cc.id FROM checker_configs cc
					WHERE cc.workspace_id = workspaces.id AND cc.config_key = workspaces.%s
				), 0)
			`, pair.idCol, pair.keyCol)).Error; err != nil {
				return fmt.Errorf("backfill workspaces.%s: %w", pair.idCol, err)
			}
		}
	}
	return nil
}

func migrateProxyCheckerPlansConfigIDPostgres(db *gorm.DB) error {
	if err := db.Exec(`ALTER TABLE proxy_checker_plans ADD COLUMN IF NOT EXISTS config_id integer NOT NULL DEFAULT 0`).Error; err != nil {
		return err
	}
	if db.Migrator().HasColumn("proxy_checker_plans", "config_key") {
		if err := db.Exec(`
			INSERT INTO checker_configs (workspace_id, config_key)
			SELECT DISTINCT workspace_id, config_key
			FROM proxy_checker_plans
			WHERE workspace_id > 0 AND COALESCE(config_key, '') <> ''
			ON CONFLICT (workspace_id, config_key) DO NOTHING
		`).Error; err != nil {
			return fmt.Errorf("seed checker configs from proxy_checker_plans: %w", err)
		}
		if err := db.Exec(`
			UPDATE proxy_checker_plans cp
			SET config_id = cc.id
			FROM checker_configs cc
			WHERE cp.config_id = 0
			  AND cp.workspace_id = cc.workspace_id
			  AND cp.config_key = cc.config_key
			  AND COALESCE(cp.config_key, '') <> ''
		`).Error; err != nil {
			return fmt.Errorf("backfill proxy_checker_plans.config_id: %w", err)
		}
		if err := db.Exec(`ALTER TABLE proxy_checker_plans DROP COLUMN IF EXISTS config_key`).Error; err != nil {
			return err
		}
	}
	return alterColumnTypeIfNeededPostgres(db, "proxy_checker_plans", "protocol_id", "smallint", "protocol_id::smallint")
}

func narrowLatestStatisticColumnTypesPostgres(db *gorm.DB) error {
	return alterColumnTypesIfNeededPostgres(db, "proxy_latest_statistics", []columnTypeSpec{
		{"protocol_id", "smallint", "protocol_id::smallint"},
		{"level_id", "smallint", "level_id::smallint"},
		{"attempt", "smallint", "attempt::smallint"},
		{"response_time", "integer", "response_time::integer"},
		{"judge_id", "integer", "judge_id::integer"},
	})
}

func prepareProxyFilterIndexCompactPostgres(db *gorm.DB) error {
	if err := dropRetiredProxyFilterIndexes(db); err != nil {
		return err
	}
	for _, col := range []string{"country_key", "type_key", "anonymity_key", "created_at"} {
		if err := db.Exec(`ALTER TABLE user_proxy_filter_indexes DROP COLUMN IF EXISTS ` + pg.QuoteIdentifier(col)).Error; err != nil {
			return err
		}
	}
	return alterColumnTypesIfNeededPostgres(db, "user_proxy_filter_indexes", []columnTypeSpec{
		{"attempt", "smallint", "attempt::smallint"},
		{"health_overall", "real", "health_overall::real"},
		{"health_http", "real", "health_http::real"},
		{"health_https", "real", "health_https::real"},
		{"health_socks4", "real", "health_socks4::real"},
		{"health_socks5", "real", "health_socks5::real"},
		{"reputation_score", "real", "reputation_score::real"},
	})
}

func proxyStatisticsUpdateTargetsPostgres(db *gorm.DB) ([]string, error) {
	var parts []struct {
		SchemaName string
		TableName  string
	}
	if err := db.Raw(`
		SELECT n.nspname AS schema_name, c.relname AS table_name
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE i.inhparent = 'proxy_statistics'::regclass
		  AND c.relkind = 'r'
		ORDER BY c.relname
	`).Scan(&parts).Error; err != nil {
		return nil, err
	}
	if len(parts) == 0 {
		return []string{"proxy_statistics"}, nil
	}
	targets := make([]string, len(parts))
	for i, part := range parts {
		targets[i] = pg.QuoteIdentifier(part.SchemaName) + "." + pg.QuoteIdentifier(part.TableName)
	}
	return targets, nil
}

func migrateLegacyProxyStatisticsPostgres(db *gorm.DB) error {
	hasCheckEvidence := db.Migrator().HasColumn("proxy_statistics", "check_evidence")
	hasResponseBody := db.Migrator().HasColumn("proxy_statistics", "response_body")
	if !hasCheckEvidence && !hasResponseBody {
		return nil
	}

	if hasCheckEvidence {
		if err := db.Exec(`
			INSERT INTO checker_configs (workspace_id, config_key)
			SELECT DISTINCT e.workspace_id, COALESCE(e.config_key, '')
			FROM proxy_statistics ps
			CROSS JOIN LATERAL jsonb_to_recordset(COALESCE(ps.check_evidence, '[]'::jsonb)) AS e(workspace_id bigint, config_key text, alive boolean)
			WHERE e.workspace_id > 0
			ON CONFLICT (workspace_id, config_key) DO NOTHING
		`).Error; err != nil {
			return fmt.Errorf("migrate check_evidence configs: %w", err)
		}
	}

	targets, err := proxyStatisticsUpdateTargetsPostgres(db)
	if err != nil {
		return fmt.Errorf("list proxy_statistics partitions: %w", err)
	}

	if hasResponseBody {
		if err := extractLegacyResponseBodiesPostgres(db, targets); err != nil {
			return err
		}
	}

	// Drop the retired (created_at, id) secondary index before updating or
	// rewriting proxy_statistics so PostgreSQL does not maintain it needlessly.
	if err := db.Exec(`DROP INDEX IF EXISTS idx_proxy_statistics_created_at_id`).Error; err != nil {
		return err
	}

	setClauses := make([]string, 0, 3)
	whereClauses := make([]string, 0, 2)
	if hasCheckEvidence {
		setClauses = append(setClauses,
			`evidence_id = CASE
				WHEN ps.evidence_id IS NOT NULL OR ps.evidence_ids IS NOT NULL THEN ps.evidence_id
				WHEN ps.check_evidence IS NOT NULL AND jsonb_array_length(ps.check_evidence) = 1 THEN (
					SELECT CASE WHEN COALESCE((ps.check_evidence->0->>'alive')::boolean, false) THEN cc.id ELSE -cc.id END
					FROM checker_configs cc
					WHERE cc.workspace_id = (ps.check_evidence->0->>'workspace_id')::bigint
					  AND cc.config_key = COALESCE(ps.check_evidence->0->>'config_key', '')
					LIMIT 1
				)
				ELSE NULL
			END`,
			`evidence_ids = CASE
				WHEN ps.evidence_id IS NOT NULL OR ps.evidence_ids IS NOT NULL THEN ps.evidence_ids
				WHEN ps.check_evidence IS NOT NULL AND jsonb_array_length(ps.check_evidence) > 1 THEN (
					SELECT array_agg(CASE WHEN COALESCE((e.elem->>'alive')::boolean, false) THEN cc.id ELSE -cc.id END ORDER BY e.ord)
					FROM jsonb_array_elements(ps.check_evidence) WITH ORDINALITY AS e(elem, ord)
					JOIN checker_configs cc
					  ON cc.workspace_id = (e.elem->>'workspace_id')::bigint
					 AND cc.config_key = COALESCE(e.elem->>'config_key', '')
				)
				ELSE NULL
			END`,
		)
		whereClauses = append(whereClauses,
			`(ps.evidence_id IS NULL AND ps.evidence_ids IS NULL AND ps.check_evidence IS NOT NULL AND jsonb_array_length(ps.check_evidence) > 0)`,
		)
	}
	if hasResponseBody {
		setClauses = append(setClauses,
			`response_body_id = CASE
				WHEN ps.response_body_id IS NOT NULL THEN ps.response_body_id
				WHEN ps.response_body IS NOT NULL AND ps.response_body <> '' THEN (
					SELECT prb.id
					FROM proxy_response_bodies prb
					WHERE prb.body_hash = sha256(convert_to(ps.response_body, 'UTF8'))
					LIMIT 1
				)
				ELSE NULL
			END`,
		)
		whereClauses = append(whereClauses,
			`(ps.response_body_id IS NULL AND ps.response_body IS NOT NULL AND ps.response_body <> '')`,
		)
	}

	setSQL := strings.Join(setClauses, ", ")
	whereSQL := strings.Join(whereClauses, " OR ")
	for _, target := range targets {
		stmt := fmt.Sprintf(`UPDATE %s ps SET %s WHERE %s`, target, setSQL, whereSQL)
		if err := db.Exec(stmt).Error; err != nil {
			return fmt.Errorf("backfill compact proxy_statistics columns on %s: %w", target, err)
		}
	}
	return nil
}

func extractLegacyResponseBodiesPostgres(db *gorm.DB, targets []string) error {
	const (
		sliceSize       = 25_000
		insertBatchSize = 1500
		maxBodyCache    = 200_000
	)
	type uncachedBody struct {
		raw    string
		hash   []byte
		key    string
		seenAt time.Time
	}

	var encoder domain.ResponseBodyEncoder
	cachedIDByHash := make(map[string]int32)
	cachedSeenByHash := make(map[string]time.Time)
	pendingSeenByID := make(map[int32]time.Time)

	flushPendingSeen := func() error {
		if len(pendingSeenByID) == 0 {
			return nil
		}
		ids := make([]int32, 0, len(pendingSeenByID))
		for id := range pendingSeenByID {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		const updateChunk = 2000
		for start := 0; start < len(ids); start += updateChunk {
			chunk := ids[start:min(start+updateChunk, len(ids))]
			values := make([]string, len(chunk))
			args := make([]any, 0, len(chunk)*2)
			for i, id := range chunk {
				values[i] = "(?::integer, ?::timestamptz)"
				args = append(args, id, pendingSeenByID[id])
			}
			if err := db.Exec(`
				UPDATE proxy_response_bodies prb
				SET last_seen_at = GREATEST(prb.last_seen_at, v.seen_at)
				FROM (VALUES `+strings.Join(values, ",")+`) AS v(id, seen_at)
				WHERE prb.id = v.id
			`, args...).Error; err != nil {
				return fmt.Errorf("update migrated response body timestamps: %w", err)
			}
		}
		clear(pendingSeenByID)
		return nil
	}

	for _, target := range targets {
		var hasCursor bool
		var lastCreatedAt time.Time
		var lastID uint64
		for {
			var rows []struct {
				ResponseBody    string
				MaxSeen         time.Time
				CursorCreatedAt time.Time
				CursorID        uint64
			}
			var err error
			if !hasCursor {
				err = db.Raw(fmt.Sprintf(`
					WITH slice AS (
						SELECT id, created_at, response_body
						FROM %s
						WHERE response_body IS NOT NULL AND response_body <> '' AND response_body_id IS NULL
						ORDER BY created_at ASC, id ASC
						LIMIT ?
					),
					cursor_row AS (
						SELECT created_at, id FROM slice ORDER BY created_at DESC, id DESC LIMIT 1
					)
					SELECT s.response_body, MAX(s.created_at) AS max_seen,
					       c.created_at AS cursor_created_at, c.id AS cursor_id
					FROM slice s
					CROSS JOIN cursor_row c
					GROUP BY s.response_body, c.created_at, c.id
				`, target), sliceSize).Scan(&rows).Error
			} else {
				err = db.Raw(fmt.Sprintf(`
					WITH slice AS (
						SELECT id, created_at, response_body
						FROM %s
						WHERE (created_at, id) > (?, ?)
						  AND response_body IS NOT NULL AND response_body <> '' AND response_body_id IS NULL
						ORDER BY created_at ASC, id ASC
						LIMIT ?
					),
					cursor_row AS (
						SELECT created_at, id FROM slice ORDER BY created_at DESC, id DESC LIMIT 1
					)
					SELECT s.response_body, MAX(s.created_at) AS max_seen,
					       c.created_at AS cursor_created_at, c.id AS cursor_id
					FROM slice s
					CROSS JOIN cursor_row c
					GROUP BY s.response_body, c.created_at, c.id
				`, target), lastCreatedAt, lastID, sliceSize).Scan(&rows).Error
			}
			if err != nil {
				return fmt.Errorf("load legacy response bodies from %s: %w", target, err)
			}
			if len(rows) == 0 {
				break
			}
			lastCreatedAt = rows[0].CursorCreatedAt
			lastID = rows[0].CursorID
			hasCursor = true

			uncached := make([]uncachedBody, 0)
			seenByHash := make(map[string]time.Time)
			for _, row := range rows {
				hash := domain.HashResponseBody(row.ResponseBody)
				key := string(hash)
				if id, ok := cachedIDByHash[key]; ok {
					if row.MaxSeen.After(cachedSeenByHash[key]) {
						cachedSeenByHash[key] = row.MaxSeen
						if prev, exists := pendingSeenByID[id]; !exists || row.MaxSeen.After(prev) {
							pendingSeenByID[id] = row.MaxSeen
						}
					}
					continue
				}
				uncached = append(uncached, uncachedBody{
					raw:    row.ResponseBody,
					hash:   hash,
					key:    key,
					seenAt: row.MaxSeen,
				})
				seenByHash[key] = row.MaxSeen
			}

			if len(uncached) > 0 {
				sort.Slice(uncached, func(i, j int) bool {
					return bytes.Compare(uncached[i].hash, uncached[j].hash) < 0
				})
				for start := 0; start < len(uncached); start += insertBatchSize {
					chunk := uncached[start:min(start+insertBatchSize, len(uncached))]
					values := make([]string, len(chunk))
					args := make([]any, 0, len(chunk)*3)
					for i, entry := range chunk {
						values[i] = "(?, ?, ?)"
						args = append(args, entry.seenAt, entry.hash, encoder.Encode(entry.raw))
					}
					var resolved []struct {
						ID       int32
						BodyHash []byte
					}
					query := `INSERT INTO proxy_response_bodies (last_seen_at, body_hash, body) VALUES ` +
						strings.Join(values, ",") +
						` ON CONFLICT (body_hash) DO UPDATE SET last_seen_at = GREATEST(proxy_response_bodies.last_seen_at, EXCLUDED.last_seen_at) RETURNING id, body_hash`
					if err := db.Raw(query, args...).Scan(&resolved).Error; err != nil {
						return fmt.Errorf("store migrated response bodies: %w", err)
					}
					for _, r := range resolved {
						key := string(r.BodyHash)
						if len(cachedIDByHash) < maxBodyCache {
							cachedIDByHash[key] = r.ID
							cachedSeenByHash[key] = seenByHash[key]
						}
					}
				}
			}

			if len(pendingSeenByID) >= 5000 {
				if err := flushPendingSeen(); err != nil {
					return err
				}
			}
		}
	}
	return flushPendingSeen()
}

func ensureProxyStatisticsCompactLayoutPostgres(db *gorm.DB) error {
	clauses := make([]string, 0, 12)
	if db.Migrator().HasColumn("proxy_statistics", "check_evidence") {
		clauses = append(clauses, `DROP COLUMN IF EXISTS check_evidence`)
	}
	if db.Migrator().HasColumn("proxy_statistics", "response_body") {
		clauses = append(clauses, `DROP COLUMN IF EXISTS response_body`)
	}
	typeClauses, err := collectAlterColumnTypeClausesPostgres(db, "proxy_statistics", []columnTypeSpec{
		{"attempt", "smallint", "attempt::smallint"},
		{"response_time", "integer", "response_time::integer"},
		{"check_timeout", "integer", "check_timeout::integer"},
		{"check_retries", "smallint", "check_retries::smallint"},
		{"protocol_id", "smallint", "protocol_id::smallint"},
		{"level_id", "smallint", "level_id::smallint"},
		{"judge_id", "integer", "judge_id::integer"},
	})
	if err != nil {
		return err
	}
	clauses = append(clauses, typeClauses...)

	partitioned, err := IsProxyStatisticsPartitioned(db)
	if err != nil {
		return err
	}
	var reorderPK bool
	var oldPKName string
	if partitioned {
		var pk struct {
			Name string
			Cols string
		}
		if err := db.Raw(`
			SELECT c.conname AS name,
			       COALESCE(string_agg(a.attname, ',' ORDER BY ord.pos), '') AS cols
			FROM pg_constraint c
			CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS ord(attnum, pos)
			JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ord.attnum
			WHERE c.conrelid = 'proxy_statistics'::regclass
			  AND c.contype = 'p'
			GROUP BY c.conname
		`).Scan(&pk).Error; err != nil {
			return fmt.Errorf("inspect proxy_statistics primary key: %w", err)
		}
		if pk.Cols != "created_at,id" {
			reorderPK = true
			oldPKName = pk.Name
		}
	}

	if reorderPK && oldPKName != "" {
		clauses = append([]string{`DROP CONSTRAINT ` + pg.QuoteIdentifier(oldPKName)}, clauses...)
	}
	if reorderPK {
		clauses = append(clauses, `ADD PRIMARY KEY (created_at, id)`)
	}
	if len(clauses) > 0 {
		if err := db.Exec(`ALTER TABLE proxy_statistics ` + strings.Join(clauses, ", ")).Error; err != nil {
			return fmt.Errorf("compact proxy_statistics layout: %w", err)
		}
	}
	return db.Exec(`DROP INDEX IF EXISTS idx_proxy_statistics_created_at_id`).Error
}

type columnTypeSpec struct {
	col    string
	target string
	using  string
}

func alterColumnTypeIfNeededPostgres(db *gorm.DB, table, column, targetType, usingExpr string) error {
	return alterColumnTypesIfNeededPostgres(db, table, []columnTypeSpec{
		{col: column, target: targetType, using: usingExpr},
	})
}

func alterColumnTypesIfNeededPostgres(db *gorm.DB, table string, specs []columnTypeSpec) error {
	clauses, err := collectAlterColumnTypeClausesPostgres(db, table, specs)
	if err != nil || len(clauses) == 0 {
		return err
	}
	stmt := fmt.Sprintf(
		`ALTER TABLE %s %s`,
		pg.QuoteIdentifier(table),
		strings.Join(clauses, ", "),
	)
	return db.Exec(stmt).Error
}

func collectAlterColumnTypeClausesPostgres(db *gorm.DB, table string, specs []columnTypeSpec) ([]string, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	var current []struct {
		Name string
		Type string
	}
	if err := db.Raw(`
		SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema()
		  AND c.relname = ?
		  AND a.attnum > 0
		  AND NOT a.attisdropped
	`, table).Scan(&current).Error; err != nil {
		return nil, err
	}
	typeByCol := make(map[string]string, len(current))
	for _, row := range current {
		typeByCol[row.Name] = row.Type
	}
	clauses := make([]string, 0, len(specs))
	for _, spec := range specs {
		cur, exists := typeByCol[spec.col]
		if !exists || cur == "" || cur == spec.target {
			continue
		}
		clauses = append(clauses, fmt.Sprintf(
			`ALTER COLUMN %s TYPE %s USING %s`,
			pg.QuoteIdentifier(spec.col),
			spec.target,
			spec.using,
		))
	}
	return clauses, nil
}

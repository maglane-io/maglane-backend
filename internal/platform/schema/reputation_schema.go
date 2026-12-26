package schema

import (
	"fmt"
	"strings"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

const proxyReputationIndexName = "idx_proxy_reputation_proxy_kind"

func EnsureProxyReputationSchema(db *gorm.DB) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}
	if !db.Migrator().HasTable("proxy_reputations") {
		return nil
	}

	if pg.IsPostgresDialect(db) {
		// Leave room on heap pages so steady-state score/signal and rolling
		// window refreshes execute as HOT updates without rewriting indexes.
		if err := db.Exec(`ALTER TABLE proxy_reputations SET (fillfactor = 70)`).Error; err != nil {
			return fmt.Errorf("set proxy reputation fillfactor: %w", err)
		}
		if db.Migrator().HasTable("proxy_reputation_windows") {
			if err := db.Exec(`ALTER TABLE proxy_reputation_windows SET (fillfactor = 70)`).Error; err != nil {
				return fmt.Errorf("set proxy reputation window fillfactor: %w", err)
			}
		}
		if err := migrateProxyReputationsCompactPostgres(db); err != nil {
			return fmt.Errorf("compact proxy reputations: %w", err)
		}
	}

	indexExists, err := HasProxyReputationIndex(db)
	if err != nil {
		return fmt.Errorf("check proxy reputation index: %w", err)
	}
	if indexExists {
		return nil
	}

	if err := removeDuplicateProxyReputations(db); err != nil {
		return fmt.Errorf("deduplicate proxy reputations: %w", err)
	}

	if err := EnsureProxyReputationIndex(db); err != nil {
		return err
	}

	return nil
}

func migrateProxyReputationsCompactPostgres(db *gorm.DB) error {
	if db.Migrator().HasColumn("proxy_reputations", "id") {
		if err := removeDuplicateProxyReputations(db); err != nil {
			return err
		}
		const migratePK = `
DO $$
DECLARE
	pk_name text;
	pk_cols text;
BEGIN
	SELECT c.conname, string_agg(a.attname, ',' ORDER BY ord.pos)
	INTO pk_name, pk_cols
	FROM pg_constraint c
	CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS ord(attnum, pos)
	JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ord.attnum
	WHERE c.conrelid = 'proxy_reputations'::regclass
	  AND c.contype = 'p'
	GROUP BY c.conname;

	IF pk_cols IS DISTINCT FROM 'proxy_id,kind' THEN
		IF pk_name IS NOT NULL THEN
			EXECUTE format('ALTER TABLE proxy_reputations DROP CONSTRAINT %I', pk_name);
		END IF;
		DROP INDEX IF EXISTS idx_proxy_reputation_proxy_kind;
		ALTER TABLE proxy_reputations ADD PRIMARY KEY (proxy_id, kind);
	END IF;
END $$;
`
		if err := db.Exec(migratePK).Error; err != nil {
			return err
		}
		for _, stmt := range []string{
			`ALTER TABLE proxy_reputations DROP COLUMN IF EXISTS id`,
			`ALTER TABLE proxy_reputations DROP COLUMN IF EXISTS updated_at`,
		} {
			if err := db.Exec(stmt).Error; err != nil {
				return err
			}
		}
	} else {
		if err := db.Exec(`ALTER TABLE proxy_reputations DROP COLUMN IF EXISTS updated_at`).Error; err != nil {
			return err
		}
		if err := db.Exec(`DROP INDEX IF EXISTS idx_proxy_reputation_proxy_kind`).Error; err != nil {
			return err
		}
	}

	for _, stmt := range []string{
		`DROP INDEX IF EXISTS idx_proxy_reputations_kind_search_trgm`,
		`DROP INDEX IF EXISTS idx_proxy_reputations_label_search_trgm`,
	} {
		if err := db.Exec(stmt).Error; err != nil {
			return err
		}
	}

	if err := alterColumnTypeIfNeededPostgres(db, "proxy_reputations", "score", "real", "score::real"); err != nil {
		return err
	}

	var signalsType string
	if err := db.Raw(`
		SELECT format_type(a.atttypid, a.atttypmod)
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema()
		  AND c.relname = 'proxy_reputations'
		  AND a.attname = 'signals'
		  AND a.attnum > 0
		  AND NOT a.attisdropped
	`).Scan(&signalsType).Error; err != nil {
		return err
	}
	if signalsType != "jsonb" && signalsType != "json" {
		return nil
	}

	if err := db.Exec(`ALTER TABLE proxy_reputations ADD COLUMN IF NOT EXISTS signals_bin bytea`).Error; err != nil {
		return err
	}
	const batchSize = 1000
	var lastProxyID uint64
	var lastKind string
	for {
		var rows []struct {
			ProxyID uint64
			Kind    string
			Signals []byte
		}
		if err := db.Raw(`
			SELECT proxy_id, kind, signals::text::bytea AS signals
			FROM proxy_reputations
			WHERE (proxy_id, kind) > (?, ?)
			ORDER BY proxy_id ASC, kind ASC
			LIMIT ?
		`, lastProxyID, lastKind, batchSize).Scan(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		values := make([]string, 0, len(rows))
		args := make([]any, 0, len(rows)*3)
		for _, row := range rows {
			lastProxyID = row.ProxyID
			lastKind = row.Kind
			if len(row.Signals) == 0 {
				continue
			}
			encoded, err := domain.EncodeReputationSignalsJSON(row.Signals)
			if err != nil {
				encoded = row.Signals
			}
			values = append(values, "(?::bigint, ?::varchar, ?::bytea)")
			args = append(args, row.ProxyID, row.Kind, encoded)
		}
		if len(values) > 0 {
			if err := db.Exec(`
				UPDATE proxy_reputations pr
				SET signals_bin = v.signals
				FROM (VALUES `+strings.Join(values, ",")+`) AS v(proxy_id, kind, signals)
				WHERE pr.proxy_id = v.proxy_id AND pr.kind = v.kind
			`, args...).Error; err != nil {
				return err
			}
		}
		if len(rows) < batchSize {
			break
		}
	}
	const swapSignals = `
DO $$
BEGIN
	IF EXISTS (
		SELECT 1 FROM information_schema.columns
		WHERE table_schema = current_schema()
		  AND table_name = 'proxy_reputations'
		  AND column_name = 'signals_bin'
	) THEN
		ALTER TABLE proxy_reputations DROP COLUMN signals;
		ALTER TABLE proxy_reputations RENAME COLUMN signals_bin TO signals;
	END IF;
END $$;
`
	return db.Exec(swapSignals).Error
}

func EnsureProxyReputationIndex(db *gorm.DB) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}
	if exists, err := HasProxyReputationIndex(db); err == nil && exists {
		return nil
	}

	query := fmt.Sprintf("CREATE UNIQUE INDEX IF NOT EXISTS %s ON proxy_reputations (proxy_id, kind)", proxyReputationIndexName)
	if err := db.Exec(query).Error; err != nil {
		return fmt.Errorf("create proxy reputation index: %w", err)
	}

	return nil
}

func HasProxyReputationIndex(db *gorm.DB) (bool, error) {
	if db == nil {
		return false, fmt.Errorf("nil database connection")
	}
	if pg.IsPostgresDialect(db) {
		var hasUnique bool
		if err := db.Raw(`
			SELECT EXISTS (
				SELECT 1
				FROM pg_index i
				JOIN pg_class t ON t.oid = i.indrelid
				JOIN pg_namespace n ON n.oid = t.relnamespace
				WHERE n.nspname = current_schema()
				  AND t.relname = 'proxy_reputations'
				  AND i.indisunique
				  AND i.indisvalid
				  AND (
					SELECT string_agg(a.attname, ',' ORDER BY ord.pos)
					FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS ord(attnum, pos)
					JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ord.attnum
					WHERE ord.pos <= i.indnkeyatts
				  ) = 'proxy_id,kind'
			)
		`).Scan(&hasUnique).Error; err != nil {
			return false, err
		}
		return hasUnique, nil
	}
	if db.Migrator().HasIndex("proxy_reputations", proxyReputationIndexName) {
		return true, nil
	}
	var pkCount int
	if err := db.Raw(`SELECT COUNT(*) FROM pragma_table_info('proxy_reputations') WHERE pk > 0 AND name IN ('proxy_id', 'kind')`).Scan(&pkCount).Error; err == nil && pkCount == 2 {
		return true, nil
	}
	return false, nil
}

func removeDuplicateProxyReputations(db *gorm.DB) error {
	if db.Migrator().HasColumn("proxy_reputations", "id") {
		const cleanupQuery = `
WITH ranked AS (
	SELECT
		id,
		ROW_NUMBER() OVER (PARTITION BY proxy_id, kind ORDER BY calculated_at DESC, id DESC) AS rn
	FROM proxy_reputations
)
DELETE FROM proxy_reputations
WHERE id IN (SELECT id FROM ranked WHERE rn > 1);
`
		return db.Exec(cleanupQuery).Error
	}
	if !pg.IsPostgresDialect(db) {
		return nil
	}
	const cleanupByCTID = `
WITH ranked AS (
	SELECT
		ctid,
		ROW_NUMBER() OVER (PARTITION BY proxy_id, kind ORDER BY calculated_at DESC, ctid DESC) AS rn
	FROM proxy_reputations
)
DELETE FROM proxy_reputations
WHERE ctid IN (SELECT ctid FROM ranked WHERE rn > 1);
`
	return db.Exec(cleanupByCTID).Error
}

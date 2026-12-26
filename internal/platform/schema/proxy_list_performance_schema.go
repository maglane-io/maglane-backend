package schema

import (
	"fmt"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

func EnsureProxyListPerformanceSchema(db *gorm.DB) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}
	if !pg.IsPostgresDialect(db) {
		return nil
	}

	if db.Migrator().HasTable(&domain.WorkspaceProxyFilterIndex{}) {
		var interrupted []struct{ SchemaName, IndexName string }
		if err := db.Raw(`
			SELECT n.nspname AS schema_name, c.relname AS index_name
			FROM pg_index i
			JOIN pg_class c ON c.oid = i.indexrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE i.indrelid = 'user_proxy_filter_indexes'::regclass
			  AND NOT i.indisvalid AND c.relname IN (
				'idx_workspace_proxy_filter_page',
				'idx_workspace_proxy_filter_option_country',
				'idx_workspace_proxy_filter_option_type',
				'idx_workspace_proxy_filter_option_anonymity'
			  )
		`).Scan(&interrupted).Error; err != nil {
			return fmt.Errorf("inspect interrupted proxy list index creation: %w", err)
		}
		for _, index := range interrupted {
			if err := db.Exec("DROP INDEX CONCURRENTLY IF EXISTS " + pg.QuoteIdentifier(index.SchemaName) + "." + pg.QuoteIdentifier(index.IndexName)).Error; err != nil {
				return fmt.Errorf("remove interrupted proxy list index %s: %w", index.IndexName, err)
			}
		}
		indexes := []string{`
			CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workspace_proxy_filter_page
			ON user_proxy_filter_indexes (workspace_id, alive DESC, latest_check DESC, proxy_id ASC)
		`, `
			CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workspace_proxy_filter_option_country
			ON user_proxy_filter_indexes (workspace_id, (COALESCE(NULLIF(country, ''), 'N/A')))
		`, `
			CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workspace_proxy_filter_option_type
			ON user_proxy_filter_indexes (workspace_id, (COALESCE(NULLIF(estimated_type, ''), 'N/A')))
		`, `
			CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workspace_proxy_filter_option_anonymity
			ON user_proxy_filter_indexes (workspace_id, (COALESCE(NULLIF(anonymity_level, ''), 'N/A')))
		`}
		for _, statement := range indexes {
			if err := db.Exec(statement).Error; err != nil {
				return fmt.Errorf("proxy list page/filter index schema: %w", err)
			}
		}
	}

	if db.Migrator().HasTable(&domain.ProxyLatestStatistic{}) {
		stmts := []string{
			`ALTER TABLE proxy_latest_statistics ADD COLUMN IF NOT EXISTS response_time integer`,
			`ALTER TABLE proxy_latest_statistics ADD COLUMN IF NOT EXISTS attempt smallint`,
			`ALTER TABLE proxy_latest_statistics ADD COLUMN IF NOT EXISTS level_id smallint`,
			`ALTER TABLE proxy_latest_statistics ADD COLUMN IF NOT EXISTS judge_id integer`,
			`UPDATE proxy_latest_statistics AS pls
			 SET response_time = ps.response_time,
			     attempt = ps.attempt,
			     level_id = ps.level_id,
			     judge_id = ps.judge_id
			 FROM proxy_statistics AS ps
			 WHERE ps.created_at = pls.checked_at
			   AND ps.id = pls.statistic_id
			   AND (
			       pls.response_time IS NULL OR
			       pls.attempt IS NULL OR
			       pls.judge_id IS NULL
			   )`,
			`DROP INDEX IF EXISTS idx_proxy_latest_statistics_proxy_checked_stat`,
		}
		for _, stmt := range stmts {
			if err := db.Exec(stmt).Error; err != nil {
				return fmt.Errorf("proxy list latest-statistic schema: %w", err)
			}
		}
	}

	if db.Migrator().HasTable(&domain.ProxyScrapeSite{}) {
		if err := ensureProxyScrapeSiteCascadeConstraints(db); err != nil {
			return err
		}
		if err := db.Exec(`
			CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_proxy_scrape_site_scrape_proxy
			ON proxy_scrape_site (scrape_site_id, proxy_id)
		`).Error; err != nil {
			return fmt.Errorf("proxy list scrape-source index schema: %w", err)
		}
	}

	return nil
}

func ensureProxyScrapeSiteCascadeConstraints(db *gorm.DB) error {
	const constraintsSQL = `
DO $$
DECLARE
	constraint_row RECORD;
BEGIN
	FOR constraint_row IN
		SELECT c.conname
		FROM pg_constraint c
		JOIN pg_attribute a
		  ON a.attrelid = c.conrelid
		 AND a.attnum = c.conkey[1]
		WHERE c.conrelid = 'proxy_scrape_site'::regclass
		  AND c.contype = 'f'
		  AND cardinality(c.conkey) = 1
		  AND a.attname = 'proxy_id'
		  AND NOT (
			  c.confrelid = 'proxies'::regclass
			  AND c.confdeltype = 'c'
			  AND c.confupdtype = 'c'
		  )
	LOOP
		EXECUTE format(
			'ALTER TABLE proxy_scrape_site DROP CONSTRAINT %I',
			constraint_row.conname
		);
	END LOOP;

	IF NOT EXISTS (
		SELECT 1
		FROM pg_constraint c
		JOIN pg_attribute a
		  ON a.attrelid = c.conrelid
		 AND a.attnum = c.conkey[1]
		WHERE c.conrelid = 'proxy_scrape_site'::regclass
		  AND c.contype = 'f'
		  AND cardinality(c.conkey) = 1
		  AND a.attname = 'proxy_id'
		  AND c.confrelid = 'proxies'::regclass
		  AND c.confdeltype = 'c'
		  AND c.confupdtype = 'c'
	) THEN
		ALTER TABLE proxy_scrape_site
			ADD CONSTRAINT fk_proxy_scrape_site_proxy_cascade
			FOREIGN KEY (proxy_id)
			REFERENCES proxies(id)
			ON UPDATE CASCADE
			ON DELETE CASCADE
			NOT VALID;
	END IF;

	FOR constraint_row IN
		SELECT c.conname
		FROM pg_constraint c
		JOIN pg_attribute a
		  ON a.attrelid = c.conrelid
		 AND a.attnum = c.conkey[1]
		WHERE c.conrelid = 'proxy_scrape_site'::regclass
		  AND c.contype = 'f'
		  AND cardinality(c.conkey) = 1
		  AND a.attname = 'scrape_site_id'
		  AND NOT (
			  c.confrelid = 'scrape_sites'::regclass
			  AND c.confdeltype = 'c'
			  AND c.confupdtype = 'c'
		  )
	LOOP
		EXECUTE format(
			'ALTER TABLE proxy_scrape_site DROP CONSTRAINT %I',
			constraint_row.conname
		);
	END LOOP;

	IF NOT EXISTS (
		SELECT 1
		FROM pg_constraint c
		JOIN pg_attribute a
		  ON a.attrelid = c.conrelid
		 AND a.attnum = c.conkey[1]
		WHERE c.conrelid = 'proxy_scrape_site'::regclass
		  AND c.contype = 'f'
		  AND cardinality(c.conkey) = 1
		  AND a.attname = 'scrape_site_id'
		  AND c.confrelid = 'scrape_sites'::regclass
		  AND c.confdeltype = 'c'
		  AND c.confupdtype = 'c'
	) THEN
		ALTER TABLE proxy_scrape_site
			ADD CONSTRAINT fk_proxy_scrape_site_source_cascade
			FOREIGN KEY (scrape_site_id)
			REFERENCES scrape_sites(id)
			ON UPDATE CASCADE
			ON DELETE CASCADE
			NOT VALID;
	END IF;
END $$;
`

	if err := db.Exec(constraintsSQL).Error; err != nil {
		return fmt.Errorf("proxy scrape-source cascade constraints: %w", err)
	}
	return nil
}

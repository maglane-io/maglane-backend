package schema

import (
	"fmt"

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

func EnsureProxyReputationIndex(db *gorm.DB) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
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
	return db.Migrator().HasIndex("proxy_reputations", proxyReputationIndexName), nil
}

func removeDuplicateProxyReputations(db *gorm.DB) error {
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

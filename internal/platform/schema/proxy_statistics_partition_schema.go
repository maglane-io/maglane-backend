package schema

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/support"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
)

const (
	envProxyStatisticsRetentionDaysForPartition = "PROXY_STATISTICS_RETENTION_DAYS"
	EnvProxyStatisticsPartitionPrecreateMonths  = "PROXY_STATISTICS_PARTITION_PRECREATE_MONTHS"
	EnvProxyStatisticsPartitionPastMonths       = "PROXY_STATISTICS_PARTITION_PAST_MONTHS"
	envProxyStatisticsAutoPartitionMigration    = "PROXY_STATISTICS_AUTO_PARTITION_MIGRATION"
	defaultProxyStatisticsRetentionDaysForPart  = 30
	DefaultPartitionPrecreateMonths             = 2
)

func EnsureProxyStatisticsPartitionSchema(db *gorm.DB) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}
	if !db.Migrator().HasTable(&domain.ProxyStatistic{}) {
		return nil
	}
	if !pg.IsPostgresDialector(db) {
		return nil
	}

	partitioned, err := IsProxyStatisticsPartitioned(db)
	if err != nil {
		return err
	}
	if !partitioned {
		if !support.GetEnvBool(envProxyStatisticsAutoPartitionMigration, true) {
			log.Warn("proxy_statistics table is not partitioned; automatic migration disabled")
			return nil
		}

		log.Warn("proxy_statistics table is not partitioned; attempting automatic migration to partitioned table")
		if err := migrateProxyStatisticsToPartitioned(db, time.Now().UTC()); err != nil {
			return err
		}
	}

	return EnsureProxyStatisticsMonthlyPartitions(db, time.Now().UTC())
}

func EnsureProxyStatisticsMonthlyPartitions(db *gorm.DB, now time.Time) error {
	currentMonth := MonthStartUTC(now)
	retentionDays := support.GetEnvInt(envProxyStatisticsRetentionDaysForPartition, defaultProxyStatisticsRetentionDaysForPart)
	if retentionDays <= 0 {
		retentionDays = defaultProxyStatisticsRetentionDaysForPart
	}

	pastMonths := support.GetEnvInt(EnvProxyStatisticsPartitionPastMonths, retentionDays/30+1)
	if pastMonths < 2 {
		pastMonths = 2
	}

	precreateMonths := support.GetEnvInt(EnvProxyStatisticsPartitionPrecreateMonths, DefaultPartitionPrecreateMonths)
	if precreateMonths < 1 {
		precreateMonths = DefaultPartitionPrecreateMonths
	}

	startMonth := currentMonth.AddDate(0, -pastMonths, 0)
	endMonth := currentMonth.AddDate(0, precreateMonths, 0)

	if err := EnsureProxyStatisticsDefaultPartition(db); err != nil {
		return err
	}

	for month := startMonth; !month.After(endMonth); month = month.AddDate(0, 1, 0) {
		if err := EnsureProxyStatisticsMonthlyPartition(db, month); err != nil {
			return err
		}
	}

	return nil
}

func EnsureProxyStatisticsDefaultPartition(db *gorm.DB) error {
	hasDefault, err := hasProxyStatisticsDefaultPartition(db)
	if err != nil {
		return err
	}
	if hasDefault {
		return nil
	}

	return ensureDefaultPartitionForTable(db, "proxy_statistics", "proxy_statistics_default")
}

func EnsureProxyStatisticsMonthlyPartition(db *gorm.DB, month time.Time) error {
	return ensureMonthlyPartitionForTable(db, "proxy_statistics", "proxy_statistics", month)
}

func migrateProxyStatisticsToPartitioned(db *gorm.DB, now time.Time) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}
	if !pg.IsPostgresDialector(db) {
		return nil
	}

	tx := db.Begin(&sql.TxOptions{})
	if tx.Error != nil {
		return tx.Error
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback().Error
		}
	}()

	if err := tx.Exec(`LOCK TABLE proxy_statistics IN ACCESS EXCLUSIVE MODE`).Error; err != nil {
		return err
	}

	partitioned, err := IsProxyStatisticsPartitioned(tx)
	if err != nil {
		return err
	}
	if partitioned {
		if err := tx.Commit().Error; err != nil {
			return err
		}
		tx = nil
		return nil
	}

	const stagingTable = "proxy_statistics_partitioned_new"
	if err := tx.Exec(`DROP TABLE IF EXISTS ` + pg.QuoteIdentifier(stagingTable)).Error; err != nil {
		return err
	}

	createStmt := `
CREATE TABLE ` + pg.QuoteIdentifier(stagingTable) + ` (
	LIKE proxy_statistics INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING STORAGE INCLUDING COMMENTS,
	PRIMARY KEY (created_at, id)
) PARTITION BY RANGE (created_at)
`
	if err := tx.Exec(createStmt).Error; err != nil {
		return err
	}

	if err := rebindProxyStatisticsIdentity(tx, stagingTable); err != nil {
		return err
	}

	if err := addProxyStatisticsFKConstraints(tx, stagingTable); err != nil {
		return err
	}

	ranges, err := proxyStatisticsPartitionRange(tx, now)
	if err != nil {
		return err
	}

	if err := ensureDefaultPartitionForTable(tx, stagingTable, "proxy_statistics_default"); err != nil {
		return err
	}
	for month := ranges.start; !month.After(ranges.end); month = month.AddDate(0, 1, 0) {
		// Use final partition names so post-rename startup doesn't try to create
		// another table for an already-covered range.
		if err := ensureMonthlyPartitionForTable(tx, stagingTable, "proxy_statistics", month); err != nil {
			return err
		}
	}

	if err := tx.Exec(`INSERT INTO ` + pg.QuoteIdentifier(stagingTable) + ` SELECT * FROM proxy_statistics ORDER BY id`).Error; err != nil {
		return err
	}

	if err := tx.Exec(`DROP TABLE proxy_statistics`).Error; err != nil {
		return err
	}
	if err := tx.Exec(`ALTER TABLE ` + pg.QuoteIdentifier(stagingTable) + ` RENAME TO proxy_statistics`).Error; err != nil {
		return err
	}
	if err := reseedProxyStatisticsIDSequence(tx, "proxy_statistics"); err != nil {
		return err
	}

	if err := tx.Commit().Error; err != nil {
		return err
	}
	tx = nil
	log.Info("proxy_statistics migration to partitioned table completed")
	return nil
}

func rebindProxyStatisticsIdentity(db *gorm.DB, table string) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}

	qualified := pg.QuoteIdentifier(table)
	if err := db.Exec(`ALTER TABLE ` + qualified + ` ALTER COLUMN id DROP DEFAULT`).Error; err != nil {
		return err
	}
	if err := db.Exec(`ALTER TABLE ` + qualified + ` ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY`).Error; err != nil {
		return err
	}

	return nil
}

func addProxyStatisticsFKConstraints(db *gorm.DB, table string) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}

	stmts := []string{
		fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (protocol_id) REFERENCES protocols(id) ON UPDATE CASCADE ON DELETE SET NULL`, pg.QuoteIdentifier(table), pg.QuoteIdentifier(table+"_protocol_fk")),
		fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (level_id) REFERENCES anonymity_levels(id) ON UPDATE CASCADE ON DELETE SET NULL`, pg.QuoteIdentifier(table), pg.QuoteIdentifier(table+"_level_fk")),
		fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (proxy_id) REFERENCES proxies(id) ON UPDATE CASCADE ON DELETE CASCADE`, pg.QuoteIdentifier(table), pg.QuoteIdentifier(table+"_proxy_fk")),
		fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (judge_id) REFERENCES judges(id) ON UPDATE CASCADE ON DELETE CASCADE`, pg.QuoteIdentifier(table), pg.QuoteIdentifier(table+"_judge_fk")),
	}

	for _, stmt := range stmts {
		if err := db.Exec(stmt).Error; err != nil {
			return err
		}
	}

	return nil
}

type partitionRange struct {
	start time.Time
	end   time.Time
}

func proxyStatisticsPartitionRange(db *gorm.DB, now time.Time) (partitionRange, error) {
	currentMonth := MonthStartUTC(now)
	retentionDays := support.GetEnvInt(envProxyStatisticsRetentionDaysForPartition, defaultProxyStatisticsRetentionDaysForPart)
	if retentionDays <= 0 {
		retentionDays = defaultProxyStatisticsRetentionDaysForPart
	}
	pastMonths := support.GetEnvInt(EnvProxyStatisticsPartitionPastMonths, retentionDays/30+1)
	if pastMonths < 2 {
		pastMonths = 2
	}
	precreateMonths := support.GetEnvInt(EnvProxyStatisticsPartitionPrecreateMonths, DefaultPartitionPrecreateMonths)
	if precreateMonths < 1 {
		precreateMonths = DefaultPartitionPrecreateMonths
	}

	start := currentMonth.AddDate(0, -pastMonths, 0)
	end := currentMonth.AddDate(0, precreateMonths, 0)

	var minCreated sql.NullTime
	if err := db.Raw(`SELECT MIN(created_at) FROM proxy_statistics`).Scan(&minCreated).Error; err != nil {
		return partitionRange{}, err
	}
	if minCreated.Valid {
		minMonth := MonthStartUTC(minCreated.Time)
		if minMonth.Before(start) {
			start = minMonth
		}
	}

	return partitionRange{start: start, end: end}, nil
}

func ensureDefaultPartitionForTable(db *gorm.DB, parent string, name string) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}
	stmt := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s PARTITION OF %s DEFAULT`, pg.QuoteIdentifier(name), pg.QuoteIdentifier(parent))
	return db.Exec(stmt).Error
}

func ensureMonthlyPartitionForTable(db *gorm.DB, parent string, partitionPrefix string, month time.Time) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}

	start := MonthStartUTC(month)
	end := start.AddDate(0, 1, 0)

	exists, err := hasPartitionForRange(db, parent, start, end)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}

	name := partitionPrefix + "_" + strconv.Itoa(start.Year()) + "_" + fmt.Sprintf("%02d", int(start.Month()))
	stmt := fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s')`,
		pg.QuoteIdentifier(name),
		pg.QuoteIdentifier(parent),
		start.Format("2006-01-02 15:04:05-07"),
		end.Format("2006-01-02 15:04:05-07"),
	)
	return db.Transaction(func(tx *gorm.DB) error {
		// Serializes concurrent precreation and prevents inserts into DEFAULT
		// while its rows are moved. A busy database retries on the next pass.
		if err := tx.Exec(`SET LOCAL lock_timeout = '2s'`).Error; err != nil {
			return err
		}
		if err := tx.Exec(`LOCK TABLE ` + pg.QuoteIdentifier(parent) + ` IN ACCESS EXCLUSIVE MODE`).Error; err != nil {
			return err
		}
		exists, err := hasPartitionForRange(tx, parent, start, end)
		if err != nil || exists {
			return err
		}
		var defaultName string
		if err := tx.Raw(`SELECT child.relname FROM pg_inherits i
			JOIN pg_class parent ON parent.oid = i.inhparent
			JOIN pg_class child ON child.oid = i.inhrelid
			JOIN pg_namespace ns ON ns.oid = child.relnamespace
			WHERE parent.relname = ? AND ns.nspname = current_schema()
			AND pg_get_expr(child.relpartbound, child.oid) = 'DEFAULT'`, parent).Scan(&defaultName).Error; err != nil {
			return err
		}
		if defaultName == "" {
			return tx.Exec(stmt).Error
		}
		if err := tx.Exec(`CREATE TABLE ` + pg.QuoteIdentifier(name) + ` (LIKE ` + pg.QuoteIdentifier(parent) + ` INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING CONSTRAINTS INCLUDING STORAGE INCLUDING INDEXES)`).Error; err != nil {
			return err
		}
		move := `WITH moved AS (DELETE FROM ` + pg.QuoteIdentifier(defaultName) + ` WHERE created_at >= ? AND created_at < ? RETURNING *)
			INSERT INTO ` + pg.QuoteIdentifier(name) + ` OVERRIDING SYSTEM VALUE SELECT * FROM moved`
		if err := tx.Exec(move, start, end).Error; err != nil {
			return err
		}
		attach := fmt.Sprintf(`ALTER TABLE %s ATTACH PARTITION %s FOR VALUES FROM ('%s') TO ('%s')`, pg.QuoteIdentifier(parent), pg.QuoteIdentifier(name), start.Format("2006-01-02 15:04:05-07"), end.Format("2006-01-02 15:04:05-07"))
		return tx.Exec(attach).Error
	})
}

func hasPartitionForRange(db *gorm.DB, parent string, start time.Time, end time.Time) (bool, error) {
	var exists bool
	query := `
SELECT EXISTS (
	SELECT 1
	FROM pg_inherits i
	JOIN pg_class p ON p.oid = i.inhparent
	JOIN pg_class c ON c.oid = i.inhrelid
	JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE p.relname = ?
	  AND n.nspname = current_schema()
	  AND pg_get_expr(c.relpartbound, c.oid) <> 'DEFAULT'
	  AND (regexp_match(pg_get_expr(c.relpartbound, c.oid), $$FROM \('([^']+)'\)$$))[1]::timestamptz = ?
	  AND (regexp_match(pg_get_expr(c.relpartbound, c.oid), $$TO \('([^']+)'\)$$))[1]::timestamptz = ?
)`
	if err := db.Raw(query, parent, start.UTC(), end.UTC()).Scan(&exists).Error; err != nil {
		return false, err
	}
	return exists, nil
}

func reseedProxyStatisticsIDSequence(db *gorm.DB, table string) error {
	if db == nil {
		return fmt.Errorf("nil database connection")
	}

	var sequence sql.NullString
	if err := db.Raw(`SELECT pg_get_serial_sequence(?, 'id')`, table).Scan(&sequence).Error; err != nil {
		return err
	}
	if !sequence.Valid || strings.TrimSpace(sequence.String) == "" {
		return nil
	}

	var maxID sql.NullInt64
	if err := db.Raw(`SELECT MAX(id) FROM ` + pg.QuoteIdentifier(table)).Scan(&maxID).Error; err != nil {
		return err
	}
	if maxID.Valid && maxID.Int64 > 0 {
		return db.Exec(`SELECT setval(?::regclass, ?, true)`, sequence.String, maxID.Int64).Error
	}

	return db.Exec(`SELECT setval(?::regclass, 1, false)`, sequence.String).Error
}

func IsProxyStatisticsPartitioned(db *gorm.DB) (bool, error) {
	var partitioned bool
	query := `
SELECT c.relkind = 'p' AS partitioned
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema()
  AND c.relname = 'proxy_statistics'
LIMIT 1`

	if err := db.Raw(query).Scan(&partitioned).Error; err != nil {
		return false, err
	}
	return partitioned, nil
}

func hasProxyStatisticsDefaultPartition(db *gorm.DB) (bool, error) {
	var hasDefault bool
	query := `
SELECT EXISTS (
	SELECT 1
	FROM pg_inherits i
	JOIN pg_class child ON child.oid = i.inhrelid
	WHERE i.inhparent = 'proxy_statistics'::regclass
	  AND pg_get_expr(child.relpartbound, child.oid) = 'DEFAULT'
)`

	if err := db.Raw(query).Scan(&hasDefault).Error; err != nil {
		return false, err
	}
	return hasDefault, nil
}

type proxyStatisticsPartitionInfo struct {
	Name       string
	UpperBound time.Time
}

func ListProxyStatisticsPartitions(db *gorm.DB) ([]proxyStatisticsPartitionInfo, error) {
	var rows []struct {
		PartitionName string
		UpperBound    sql.NullTime
	}

	query := `
SELECT
	child.relname AS partition_name,
	(regexp_match(pg_get_expr(child.relpartbound, child.oid), $$TO \('([^']+)'\)$$))[1]::timestamptz AS upper_bound
FROM pg_inherits i
JOIN pg_class parent ON parent.oid = i.inhparent
JOIN pg_class child ON child.oid = i.inhrelid
JOIN pg_namespace ns ON ns.oid = child.relnamespace
WHERE parent.relname = 'proxy_statistics'
  AND ns.nspname = current_schema()
  AND pg_get_expr(child.relpartbound, child.oid) <> 'DEFAULT'
ORDER BY upper_bound ASC`

	if err := db.Raw(query).Scan(&rows).Error; err != nil {
		return nil, err
	}

	out := make([]proxyStatisticsPartitionInfo, 0, len(rows))
	for _, row := range rows {
		// A partition without an upper timestamp never expires.
		if !row.UpperBound.Valid {
			continue
		}
		out = append(out, proxyStatisticsPartitionInfo{
			Name:       row.PartitionName,
			UpperBound: row.UpperBound.Time.UTC(),
		})
	}

	return out, nil
}

// PartitionHasLatestStatisticReferences reports whether latest evidence still
// points at a row of the partition. Row retention deletes every other expired
// row first, so the oldest remaining row usually answers in two index probes.
// Otherwise one scan of the latest rows probes the partition's primary key for
// those inside its time range; joining both tables would read the whole
// partition, which can hold a month of checks.
func PartitionHasLatestStatisticReferences(db *gorm.DB, partition string) (bool, error) {
	query := strings.ReplaceAll(`
SELECT EXISTS (
	SELECT 1
	FROM (SELECT created_at, id FROM {partition} ORDER BY created_at, id LIMIT 1) oldest
	JOIN proxy_latest_statistics pls ON pls.checked_at = oldest.created_at AND pls.statistic_id = oldest.id
) OR EXISTS (
	SELECT 1
	FROM proxy_latest_statistics pls
	WHERE pls.checked_at BETWEEN (SELECT MIN(created_at) FROM {partition}) AND (SELECT MAX(created_at) FROM {partition})
	  AND EXISTS (
		SELECT 1 FROM {partition} part
		WHERE part.created_at = pls.checked_at AND part.id = pls.statistic_id
		OFFSET 0
	  )
)`, "{partition}", pg.QuoteIdentifier(partition))

	var exists bool
	if err := db.Raw(query).Scan(&exists).Error; err != nil {
		return false, err
	}
	return exists, nil
}

func MonthStartUTC(ts time.Time) time.Time {
	return time.Date(ts.UTC().Year(), ts.UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
}

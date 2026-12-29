package schema

import (
	"errors"

	"maglane/internal/platform/pg"

	"gorm.io/gorm"
)

// retiredDailyCheckCounterTables held per-route daily check counters, their
// compacted totals and backfill markers. Since the dashboard snapshot release
// (ADR 0017) nothing reads or writes them.
func retiredDailyCheckCounterTables() []string {
	return []string{"proxy_daily_checks", "proxy_check_totals", "proxy_daily_check_proxy_backfills"}
}

// retiredTableLockTimeout bounds the wait for each table's exclusive lock. A
// timeout fails the migration instead of queueing every later reader behind it.
const retiredTableLockTimeout = "5s"

// DropRetiredDailyCheckCounters drops the daily check counter tables. It runs
// one release after the release that stopped writing them, so adjacent
// releases in a rolling upgrade never write to a dropped table. Installations
// must not skip that release.
func DropRetiredDailyCheckCounters(db *gorm.DB) error {
	if !pg.IsPostgresDialect(db) {
		for _, table := range retiredDailyCheckCounterTables() {
			if err := db.Exec("DROP TABLE IF EXISTS " + table).Error; err != nil {
				return err
			}
		}
		return nil
	}
	return db.Connection(func(conn *gorm.DB) (err error) {
		if err := conn.Exec("SET lock_timeout = '" + retiredTableLockTimeout + "'").Error; err != nil {
			return err
		}
		// The pinned connection returns to the pool afterwards; it must not
		// keep the timeout.
		defer func() { err = errors.Join(err, conn.Exec("RESET lock_timeout").Error) }()
		for _, table := range retiredDailyCheckCounterTables() {
			if err := conn.Exec("DROP TABLE IF EXISTS " + table).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

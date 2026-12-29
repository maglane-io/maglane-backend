package geolite

import (
	"context"
	"testing"

	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// setupGeoLitePostgres opens an isolated, migrated PostgreSQL schema from the
// test kit and makes it the shared pool handle for one test. It skips outside
// integration mode.
func setupGeoLitePostgres(t testing.TB) *gorm.DB {
	t.Helper()
	db := testdb.OpenPostgres(t)
	previous := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = previous })
	return db
}

// The helpers below are copies of the core's and the runtime's test helpers
// of the same names, for the tests that moved here with GeoLite.

func setupIPGeolocationTest(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&domain.IPGeolocationLookup{}, &domain.IPGeolocationState{}); err != nil {
		t.Fatal(err)
	}
	previous := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = previous })
	if _, err := database.GetIPGeolocationState(context.Background()); err != nil {
		t.Fatal(err)
	}
	return db
}

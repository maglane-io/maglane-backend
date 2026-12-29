package bootstrap

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/support"
	testdb "maglane/internal/testkit/db"

	"github.com/alicebob/miniredis/v2"
)

// An upgraded installation holds its old timers in Redis, this instance has a
// stale settings file with other timers, and Redis fails while it starts. Only
// the shared timers may be converted, once Redis answers. The test runs in its
// own process because Redis synchronization is enabled once per process.
func TestStartupConvertsOnlySharedLegacyTimers(t *testing.T) {
	const helper = "MAGLANE_TEST_LEGACY_CADENCE_HELPER"
	if os.Getenv(helper) == "" {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
		command.Env = append(os.Environ(), helper+"=1")
		// The subscription may still save settings while the process ends, so
		// the whole process works in the temporary directory.
		command.Dir = t.TempDir()
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, output)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	server := miniredis.RunT(t)
	t.Setenv("REDIS_URL", "redis://"+server.Addr())
	t.Setenv("REDIS_MODE", "single")
	t.Setenv("REDIS_PASSWORD", "")
	db := testdb.OpenSQLite(t)
	pg.DB = db

	user := domain.User{Email: "legacy@example.test", Password: "hash", Role: "user"}
	if err := db.Create(&user).Error; err != nil {
		t.Fatal(err)
	}
	workspaceID := testdb.CreateWorkspaceForUser(t, db, user).ID
	intervals := func() (time.Duration, time.Duration) {
		var workspace domain.Workspace
		if err := db.First(&workspace, workspaceID).Error; err != nil {
			t.Fatal(err)
		}
		return time.Duration(workspace.CheckIntervalSeconds) * time.Second, time.Duration(workspace.ScrapeIntervalSeconds) * time.Second
	}

	if err := os.Mkdir("data", 0o700); err != nil {
		t.Fatal(err)
	}
	stale := `{"checker":{"checker_timer":{"hours":1}},"scraper":{"scraper_timer":{"hours":2}}}`
	if err := os.WriteFile("data/settings.json", []byte(stale), 0o600); err != nil {
		t.Fatal(err)
	}
	shared := `{"checker":{"checker_timer":{"hours":5}},"scraper":{"scraper_timer":{"hours":10}}}`
	if err := server.Set("maglane:config:settings", shared); err != nil {
		t.Fatal(err)
	}
	if err := config.ReadSettings(); err != nil {
		t.Fatal(err)
	}
	client, err := support.GetRedisClient()
	if err != nil {
		t.Fatal(err)
	}

	server.SetError("ERR injected failure")
	config.EnableRedisSynchronization(ctx, client)
	server.SetError("")
	convertLegacyCadence(ctx)
	if check, scrape := intervals(); check != 0 || scrape != 0 {
		t.Fatalf("timers of the local file were converted to %s / %s although Redis was not read", check, scrape)
	}

	// The database fails during the first conversion.
	config.EnableRedisSynchronization(ctx, client)
	canceled, stop := context.WithCancel(ctx)
	stop()
	convertLegacyCadence(canceled)
	if config.PendingLegacyCadence() == nil {
		t.Fatal("a failed conversion dropped the pending timers")
	}

	recoverRedisSynchronization(ctx)
	if check, scrape := intervals(); check != 5*time.Hour || scrape != 10*time.Hour {
		t.Fatalf("workspace intervals = %s / %s, want the shared 5h / 10h", check, scrape)
	}
	verify := func(when string) {
		cfg := config.GetConfig()
		if !cfg.Checker.UnlimitedMonthlyChecks || !cfg.Scraper.UnlimitedMonthlyScrapes || cfg.LegacyCadence != nil {
			t.Fatalf("%s: unlimited checks=%t scrapes=%t pending=%+v", when,
				cfg.Checker.UnlimitedMonthlyChecks, cfg.Scraper.UnlimitedMonthlyScrapes, cfg.LegacyCadence)
		}
	}
	verify("after conversion")
	if err := config.ReadSettings(); err != nil {
		t.Fatal(err)
	}
	verify("in the settings file")
}

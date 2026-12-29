package database

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
)

// onSQLiteAndPostgres runs a test on both dialects. The PostgreSQL half skips
// outside integration mode.
func onSQLiteAndPostgres(t *testing.T, test func(*testing.T, *gorm.DB)) {
	t.Helper()
	for name, open := range map[string]func(testing.TB) *gorm.DB{"sqlite": testdb.OpenSQLite, "postgres": testdb.OpenPostgres} {
		t.Run(name, func(t *testing.T) {
			db := open(t)
			previous := pg.DB
			pg.DB = db
			t.Cleanup(func() { pg.DB = previous })
			test(t, db)
		})
	}
}

// failLifecycleUpdate makes the database reject updates of one managed route.
func failLifecycleUpdate(t *testing.T, db *gorm.DB, workspaceID uint, proxyID uint64) {
	t.Helper()
	condition := fmt.Sprintf("NEW.workspace_id = %d AND NEW.proxy_id = %d", workspaceID, proxyID)
	statements := []string{`CREATE TRIGGER fail_pause BEFORE UPDATE ON user_proxies WHEN ` + condition +
		` BEGIN SELECT RAISE(ABORT, 'injected pause failure'); END`}
	if pg.IsPostgresDialect(db) {
		statements = []string{
			`CREATE FUNCTION fail_pause() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected pause failure'; END $$`,
			`CREATE TRIGGER fail_pause BEFORE UPDATE ON user_proxies FOR EACH ROW WHEN (` + condition + `) EXECUTE FUNCTION fail_pause()`,
		}
	}
	for _, statement := range statements {
		if err := db.Exec(statement).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func seedCleanupRoutes(t *testing.T, db *gorm.DB, count int) []domain.Proxy {
	t.Helper()
	routes := make([]domain.Proxy, count)
	for i := range routes {
		routes[i] = domain.Proxy{IP: fmt.Sprintf("10.20.%d.%d", i>>8, i&255), Port: 8080}
	}
	if err := db.CreateInBatches(&routes, 500).Error; err != nil {
		t.Fatal(err)
	}
	return routes
}

func manageCleanupRoutes(t *testing.T, db *gorm.DB, workspaceID uint, routes []domain.Proxy, failures uint16) {
	t.Helper()
	managed := make([]domain.ManagedProxy, len(routes))
	for i, route := range routes {
		managed[i] = domain.ManagedProxy{WorkspaceID: workspaceID, ProxyID: route.ID, State: domain.ManagedProxyStateActive, ConsecutiveFailures: failures}
	}
	if err := db.CreateInBatches(&managed, 500).Error; err != nil {
		t.Fatal(err)
	}
	if err := refreshWorkspaceUsageActiveRoutes(db, workspaceID); err != nil {
		t.Fatal(err)
	}
}

func assertWorkspaceActiveRoutes(t *testing.T, db *gorm.DB, workspaceID uint, want int64) {
	t.Helper()
	var active int64
	if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id = ? AND state = ?", workspaceID, domain.ManagedProxyStateActive).
		Count(&active).Error; err != nil {
		t.Fatal(err)
	}
	var usage domain.WorkspaceUsagePeriod
	start, _ := workspaceUsageMonth(time.Now())
	if err := db.First(&usage, "workspace_id = ? AND period_start = ?", workspaceID, start).Error; err != nil {
		t.Fatal(err)
	}
	if active != want || usage.ActiveRoutes != uint64(want) {
		t.Fatalf("workspace %d has %d active routes and usage of %d, want %d", workspaceID, active, usage.ActiveRoutes, want)
	}
}

func proxyIDSet(proxies []domain.Proxy) []uint64 {
	ids := make([]uint64, len(proxies))
	for i, proxy := range proxies {
		ids[i] = proxy.ID
	}
	slices.Sort(ids)
	return ids
}

// The first batch of 2,000 ends inside the second workspace, whose remaining
// routes have lower IDs than most routes of the first. Only a cursor over both
// key columns reaches them.
func seedFailureCleanup(t *testing.T, db *gorm.DB) (first, second, keeper domain.Workspace, routes []domain.Proxy) {
	t.Helper()
	workspaces := []domain.Workspace{
		{Name: "First", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 3},
		{Name: "Second", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 3},
		{Name: "Keeper", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 3},
	}
	for i := range workspaces {
		if err := db.Create(&workspaces[i]).Error; err != nil {
			t.Fatal(err)
		}
	}
	routes = seedCleanupRoutes(t, db, autoRemoveCleanupBatchSize-1)
	manageCleanupRoutes(t, db, workspaces[0].ID, routes, 3)
	manageCleanupRoutes(t, db, workspaces[1].ID, routes[:3], 4)
	manageCleanupRoutes(t, db, workspaces[2].ID, routes[:1], 0)
	return workspaces[0], workspaces[1], workspaces[2], routes
}

func TestFailureCleanupPausesEveryBatch(t *testing.T) {
	onSQLiteAndPostgres(t, func(t *testing.T, db *gorm.DB) {
		first, second, keeper, routes := seedFailureCleanup(t, db)

		paused, inactive, refresh, err := CleanupAutoRemovalViolations(context.Background())
		if err != nil {
			t.Fatalf("cleanup failed after reporting %d pauses: %v", paused, err)
		}
		if want := int64(len(routes) + 3); paused != want {
			t.Fatalf("paused %d managed proxies, want %d", paused, want)
		}
		if !slices.Equal(proxyIDSet(inactive), proxyIDSet(routes[1:])) {
			t.Fatalf("%d routes leave the queue, want %d", len(inactive), len(routes)-1)
		}
		if len(refresh) != 1 || refresh[0].ID != routes[0].ID || len(refresh[0].Workspaces) != 1 || refresh[0].Workspaces[0].ID != keeper.ID {
			t.Fatalf("refreshed routes = %+v, want route %d for workspace %d", refresh, routes[0].ID, keeper.ID)
		}
		assertWorkspaceActiveRoutes(t, db, first.ID, 0)
		assertWorkspaceActiveRoutes(t, db, second.ID, 0)
		assertWorkspaceActiveRoutes(t, db, keeper.ID, 1)
	})
}

func TestFailureCleanupReportsCommittedBatchesWithLaterError(t *testing.T) {
	onSQLiteAndPostgres(t, func(t *testing.T, db *gorm.DB) {
		first, second, _, routes := seedFailureCleanup(t, db)
		failLifecycleUpdate(t, db, second.ID, routes[2].ID)

		paused, inactive, refresh, err := CleanupAutoRemovalViolations(context.Background())
		if err == nil || !strings.Contains(err.Error(), "injected pause failure") {
			t.Fatalf("cleanup error = %v, want the injected failure", err)
		}
		if paused != autoRemoveCleanupBatchSize {
			t.Fatalf("reported %d pauses, want the %d of the first batch", paused, autoRemoveCleanupBatchSize)
		}
		if !slices.Equal(proxyIDSet(inactive), proxyIDSet(routes[3:])) || !slices.Equal(proxyIDSet(refresh), proxyIDSet(routes[:3])) {
			t.Fatalf("queue changes = %d inactive, %d refreshed; want %d and 3", len(inactive), len(refresh), len(routes)-3)
		}
		assertWorkspaceActiveRoutes(t, db, first.ID, 0)
		assertWorkspaceActiveRoutes(t, db, second.ID, 2)
	})
}

func TestCapacityCleanupReportsCommittedWorkspacesWithLaterError(t *testing.T) {
	onSQLiteAndPostgres(t, func(t *testing.T, db *gorm.DB) {
		if !pg.IsPostgresDialect(db) {
			// SQLite cannot execute the PostgreSQL read-model refresh statements.
			if err := db.Migrator().DropTable(&domain.WorkspaceProxyFilterIndex{}, &domain.WorkspaceScrapeSourceStat{}); err != nil {
				t.Fatal(err)
			}
		}
		workspaces := []domain.Workspace{{Name: "First"}, {Name: "Second"}, {Name: "Third"}}
		routes := seedCleanupRoutes(t, db, 6)
		for i := range workspaces {
			if err := db.Create(&workspaces[i]).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceSubscription{WorkspaceID: workspaces[i].ID, OverageMode: domain.WorkspaceOverageDisabled}).Error; err != nil {
				t.Fatal(err)
			}
			manageCleanupRoutes(t, db, workspaces[i].ID, routes[2*i:2*i+2], 0)
		}
		if err := db.Model(&domain.WorkspaceSubscription{}).Where("1 = 1").Updates(map[string]any{
			"included_active_routes": 1, "additional_active_routes": 0, "overage_active_routes": 0,
		}).Error; err != nil {
			t.Fatal(err)
		}
		failLifecycleUpdate(t, db, workspaces[1].ID, routes[3].ID)

		paused, inactive, refresh, err := CleanupProxyLimitViolations(context.Background())
		if err == nil || !strings.Contains(err.Error(), "injected pause failure") {
			t.Fatalf("cleanup error = %v, want the injected failure", err)
		}
		if paused != 1 || len(inactive) != 1 || inactive[0].ID != routes[1].ID || len(refresh) != 0 {
			t.Fatalf("queue changes = paused %d, inactive %v, refresh %v; want route %d inactive", paused, proxyIDSet(inactive), proxyIDSet(refresh), routes[1].ID)
		}
		assertWorkspaceActiveRoutes(t, db, workspaces[0].ID, 1)
		assertWorkspaceActiveRoutes(t, db, workspaces[1].ID, 2)
	})
}

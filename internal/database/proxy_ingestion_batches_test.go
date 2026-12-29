package database

import (
	"fmt"
	"strings"
	"testing"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func TestProxyIngestionInsertParameterBudget(t *testing.T) {
	for _, count := range []int{1, 5461, 5462, 8191, 8192, 65536} {
		for _, managed := range []bool{false, true} {
			t.Run(fmt.Sprintf("rows=%d/managed=%t", count, managed), func(t *testing.T) {
				db, err := gorm.Open(postgres.New(postgres.Config{DSN: "host=localhost user=test dbname=test"}), &gorm.Config{
					DryRun: true, DisableAutomaticPing: true, SkipDefaultTransaction: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				db = db.Session(&gorm.Session{SkipHooks: true})
				var rows, model any
				if managed {
					proxies := make([]domain.ManagedProxy, count)
					for i := range proxies {
						proxies[i] = domain.ManagedProxy{WorkspaceID: 1, ProxyID: uint64(i + 1)}
					}
					rows, model = proxies, domain.ManagedProxy{}
				} else {
					proxies := make([]domain.Proxy, count)
					// Explicit IDs consume parameters too, unlike DEFAULT in new route imports.
					for i := range proxies {
						proxies[i] = domain.Proxy{ID: uint64(i + 1), IP: "192.0.2.1", Port: 8080}
					}
					rows, model = proxies, domain.Proxy{}
				}
				batchSize, err := calculateCreateBatchSize(db, model, count)
				if err != nil {
					t.Fatal(err)
				}
				statements, inserted := 0, 0
				if err := db.Callback().Create().After("gorm:create").Register("test:parameter_budget", func(tx *gorm.DB) {
					statements++
					inserted += tx.Statement.ReflectValue.Len()
					if got := len(tx.Statement.Vars); got > MaxParamsPerBatch {
						t.Errorf("insert binds %d parameters, maximum %d", got, MaxParamsPerBatch)
					}
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, batchSize).Error; err != nil {
					t.Fatal(err)
				}
				if statements == 0 || inserted != count {
					t.Fatalf("inserted %d rows in %d statements, want %d", inserted, statements, count)
				}
			})
		}
	}
}

func TestProxyIngestionPanicRollsBackAndReturnsError(t *testing.T) {
	onSQLiteAndPostgres(t, func(t *testing.T, db *gorm.DB) {
		if !pg.IsPostgresDialect(db) {
			// SQLite cannot execute the PostgreSQL read-model refresh statements.
			if err := db.Migrator().DropTable(&domain.WorkspaceProxyFilterIndex{}, &domain.WorkspaceScrapeSourceStat{}); err != nil {
				t.Fatal(err)
			}
		}
		workspace := domain.Workspace{Name: "Panicking import"}
		if err := db.Create(&workspace).Error; err != nil {
			t.Fatal(err)
		}
		routes := []domain.Proxy{{IP: "192.0.2.31", Port: 8080}, {IP: "192.0.2.32", Port: 8080}}
		countRows := func() (proxies, managed int64) {
			t.Helper()
			if err := db.Model(&domain.Proxy{}).Count(&proxies).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Model(&domain.ManagedProxy{}).Count(&managed).Error; err != nil {
				t.Fatal(err)
			}
			return proxies, managed
		}

		// The routes and their management are already written when this panics.
		const callback = "test:panic_after_managed_insert"
		if err := db.Callback().Create().After("gorm:create").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "user_proxies" {
				panic("injected import panic")
			}
		}); err != nil {
			t.Fatal(err)
		}
		saved, err := InsertAndGetProxiesWithWorkspace(routes, workspace.ID)
		if removeErr := db.Callback().Create().Remove(callback); removeErr != nil {
			t.Fatal(removeErr)
		}
		if err == nil || !strings.Contains(err.Error(), "injected import panic") {
			t.Fatalf("panicking import returned %d routes and error %v, want the panic as an error", len(saved), err)
		}
		if len(saved) != 0 {
			t.Fatalf("panicking import returned %d routes", len(saved))
		}
		if proxies, managed := countRows(); proxies != 0 || managed != 0 {
			t.Fatalf("panicking import left %d routes and %d managed rows", proxies, managed)
		}

		if saved, err = InsertAndGetProxiesWithWorkspace(routes, workspace.ID); err != nil || len(saved) != len(routes) {
			t.Fatalf("import after the panic returned %d routes and error %v", len(saved), err)
		}
	})
}

package schema_test

import (
	"testing"

	"maglane/internal/domain"
	"maglane/internal/platform/schema"
	testdb "maglane/internal/testkit/db"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type migratedCheckerSettings struct {
	HTTPProtocol, HTTPSProtocol, SOCKS4Protocol, SOCKS5Protocol bool
	Timeout, Retries                                            int
	UseHttpsForSocks, AutoRemoveFailingProxies                  bool
	AutoRemoveFailureThreshold                                  int
}

// A legacy account that turned an option off, or set a number to zero, must not
// get the column default back when its settings move to a personal workspace.
func TestPersonalWorkspaceMigrationKeepsDisabledCheckerOptions(t *testing.T) {
	open := map[string]func(*testing.T) *gorm.DB{
		"sqlite": func(t *testing.T) *gorm.DB {
			db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{})
			if err != nil {
				t.Fatal(err)
			}
			return db
		},
		"postgres": func(t *testing.T) *gorm.DB {
			return testdb.OpenIsolatedSchema(t, testdb.PostgresDSN(t), "maglane_legacy")
		},
	}
	for dialect, openDB := range open {
		t.Run(dialect, func(t *testing.T) {
			db := openDB(t)
			if err := schema.ConfigureWorkspaceJoinTables(db); err != nil {
				t.Fatal(err)
			}
			if err := db.AutoMigrate(&domain.User{}); err != nil {
				t.Fatal(err)
			}
			accounts := []struct {
				email    string
				settings map[string]any
				want     migratedCheckerSettings
			}{
				{"disabled@example.com", map[string]any{
					"http_protocol": true, "http_s_protocol": false, "use_https_for_socks": false,
					"timeout": 0, "retries": 0, "auto_remove_failing_proxies": true, "auto_remove_failure_threshold": 0,
				}, migratedCheckerSettings{HTTPProtocol: true, AutoRemoveFailingProxies: true}},
				{"custom@example.com", map[string]any{
					"http_s_protocol": true, "socks5_protocol": true, "use_https_for_socks": true,
					"timeout": 4200, "retries": 4, "auto_remove_failure_threshold": 9,
				}, migratedCheckerSettings{HTTPSProtocol: true, SOCKS5Protocol: true, UseHttpsForSocks: true, Timeout: 4200, Retries: 4, AutoRemoveFailureThreshold: 9}},
				{"untouched@example.com", nil,
					migratedCheckerSettings{HTTPSProtocol: true, UseHttpsForSocks: true, Timeout: 7500, Retries: 2, AutoRemoveFailureThreshold: 3}},
			}
			for _, account := range accounts {
				user := domain.User{Email: account.email, Password: "password123", Role: "user"}
				if err := db.Create(&user).Error; err != nil {
					t.Fatal(err)
				}
				if account.settings != nil {
					if err := db.Table("users").Where("id = ?", user.ID).Updates(account.settings).Error; err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := schema.PrepareWorkspaceOwnershipMigration(db); err != nil {
				t.Fatal(err)
			}
			for _, account := range accounts {
				var got migratedCheckerSettings
				if err := db.Table("workspaces w").Select(`w.http_protocol, w.http_s_protocol, w.socks4_protocol, w.socks5_protocol,
w.timeout, w.retries, w.use_https_for_socks, w.auto_remove_failing_proxies, w.auto_remove_failure_threshold`).
					Joins("JOIN workspace_memberships m ON m.workspace_id = w.id JOIN users u ON u.id = m.user_id").
					Where("u.email = ?", account.email).Scan(&got).Error; err != nil {
					t.Fatal(err)
				}
				if got != account.want {
					t.Errorf("%s: migrated settings = %+v, want %+v", account.email, got, account.want)
				}
			}
		})
	}
}

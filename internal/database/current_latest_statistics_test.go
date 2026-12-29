package database

import (
	"reflect"
	"testing"

	"maglane/internal/domain"
	"maglane/internal/evidence"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
)

func TestWorkspaceLatestStatisticsMatchesLegacyEligibility(t *testing.T) {
	for _, backend := range []struct {
		name string
		open func(*testing.T) *gorm.DB
	}{{"sqlite", setupRotatingProxyTestDB}, {"postgres", func(t *testing.T) *gorm.DB { return setupProxyIngestionPostgresTest(t) }}} {
		t.Run(backend.name, func(t *testing.T) {
			db := backend.open(t)
			if err := db.AutoMigrate(&domain.WorkspaceJudge{}); err != nil {
				t.Fatal(err)
			}
			workspaces := testdb.SeedLatestEvidence(t, db)
			compare := func(workspaceID uint) {
				t.Helper()
				for _, activeOnly := range []bool{false, true} {
					reference := db.Table("("+evidence.CurrentLatestStatisticsSQL+") pls").Where("pls.checking_workspace_id = ?", workspaceID)
					if activeOnly {
						reference = reference.Joins("JOIN user_proxies active_up ON active_up.workspace_id=pls.checking_workspace_id AND active_up.proxy_id=pls.proxy_id AND active_up.state='active'")
					}
					var want, got []domain.ProxyLatestStatistic
					order := "pls.workspace_id,pls.proxy_id,pls.protocol_id,pls.config_id"
					if err := reference.Select("pls.*").Order(order).Scan(&want).Error; err != nil {
						t.Fatal(err)
					}
					if err := evidence.WorkspaceLatestStatistics(db, workspaceID, activeOnly).Select("pls.*").Order(order).Scan(&got).Error; err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("workspace=%d active=%t changed eligible evidence: got=%+v want=%+v", workspaceID, activeOnly, got, want)
					}
					if activeOnly {
						var dashboard []domain.ProxyLatestStatistic
						if err := evidence.DashboardLatestStatistics(db, workspaceID).Select("pls.*").Order(order).Scan(&dashboard).Error; err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(dashboard, want) {
							t.Fatalf("workspace=%d changed dashboard eligibility: got=%+v want=%+v", workspaceID, dashboard, want)
						}
					}
				}
			}
			for _, workspace := range workspaces {
				compare(workspace.ID)
			}
			compare(999)
			if err := db.Model(&workspaces[0]).Update("checker_dirty", true).Error; err != nil {
				t.Fatal(err)
			}
			compare(workspaces[0].ID)
			if err := db.Model(&workspaces[0]).Updates(map[string]any{"checker_dirty": false, "checker_http_key": "", "checker_http_config_id": 0}).Error; err != nil {
				t.Fatal(err)
			}
			compare(workspaces[0].ID)
		})
	}
}

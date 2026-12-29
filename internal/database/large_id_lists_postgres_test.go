package database

import (
	"context"
	"testing"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
)

// More routes than one PostgreSQL statement can bind as parameters.
const beyondBindLimit = 65_540

func seedRoutesBeyondBindLimit(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.Exec(`INSERT INTO proxies (id,host,ip_address,port,country,estimated_type)
SELECT n,'192.0.2.1','192.0.2.1',8080,'N/A','N/A' FROM generate_series(1,?::bigint) n`, beyondBindLimit).Error; err != nil {
		t.Fatal(err)
	}
}

func manageRoutesBeyondBindLimit(t *testing.T, db *gorm.DB, workspaceID uint) {
	t.Helper()
	if err := db.Exec(`INSERT INTO user_proxies (workspace_id,proxy_id,state,created_at)
SELECT ?::bigint,n,'active',CURRENT_TIMESTAMP FROM generate_series(1,?::bigint) n`, workspaceID, beyondBindLimit).Error; err != nil {
		t.Fatal(err)
	}
}

func TestDeleteAccountOwningMoreRoutesThanBindLimitPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	user := domain.User{Email: "large-account@example.test", Password: "hash", Role: "user"}
	if err := db.Create(&user).Error; err != nil {
		t.Fatal(err)
	}
	personal, other := domain.Workspace{Name: "Personal", Personal: true}, domain.Workspace{Name: "Other"}
	for _, workspace := range []*domain.Workspace{&personal, &other} {
		if err := db.Create(workspace).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Create(&domain.WorkspaceMembership{WorkspaceID: personal.ID, UserID: user.ID, Role: domain.WorkspaceRoleOwner}).Error; err != nil {
		t.Fatal(err)
	}
	seedRoutesBeyondBindLimit(t, db)
	manageRoutesBeyondBindLimit(t, db, personal.ID)
	// Another workspace keeps the first and the last route in the queue.
	kept := []domain.ManagedProxy{
		{WorkspaceID: other.ID, ProxyID: 1, Username: "first", Password: "secret"},
		{WorkspaceID: other.ID, ProxyID: beyondBindLimit, Username: "last", Password: "secret"},
	}
	if err := db.Create(&kept).Error; err != nil {
		t.Fatal(err)
	}

	result, err := DeleteUserAccountWithResult(context.Background(), user.ID)
	if err != nil {
		t.Fatalf("delete account: %v", err)
	}
	inactive := make(map[uint64]struct{}, len(result.InactiveProxies))
	for _, proxy := range result.InactiveProxies {
		inactive[proxy.ID] = struct{}{}
	}
	if len(inactive) != beyondBindLimit-2 || len(result.InactiveProxies) != len(inactive) {
		t.Fatalf("%d inactive routes, %d distinct, want %d", len(result.InactiveProxies), len(inactive), beyondBindLimit-2)
	}
	refreshed := make(map[uint64]string)
	for _, proxy := range result.RefreshProxies {
		if len(proxy.Workspaces) != 1 || proxy.Workspaces[0].ID != other.ID {
			t.Fatalf("route %d has owners %+v, want workspace %d", proxy.ID, proxy.Workspaces, other.ID)
		}
		refreshed[proxy.ID] = proxy.Username
	}
	if len(refreshed) != 2 || refreshed[1] != "first" || refreshed[beyondBindLimit] != "last" {
		t.Fatalf("refreshed routes = %v, want the two kept routes with credentials", refreshed)
	}
	var users, managed int64
	if err := db.Model(&domain.User{}).Count(&users).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.ManagedProxy{}).Count(&managed).Error; err != nil {
		t.Fatal(err)
	}
	if users != 0 || managed != 2 {
		t.Fatalf("after deletion %d users and %d managed routes remain, want 0 and 2", users, managed)
	}
}

func TestCapacityCleanupPausesMoreRoutesThanBindLimitPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	workspace := domain.Workspace{Name: "Downgraded"}
	if err := db.Create(&workspace).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.WorkspaceSubscription{WorkspaceID: workspace.ID, OverageMode: domain.WorkspaceOverageDisabled}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.WorkspaceSubscription{}).Where("workspace_id = ?", workspace.ID).Updates(map[string]any{
		"included_active_routes": 2, "additional_active_routes": 0, "overage_active_routes": 0,
	}).Error; err != nil {
		t.Fatal(err)
	}
	seedRoutesBeyondBindLimit(t, db)
	manageRoutesBeyondBindLimit(t, db, workspace.ID)
	if err := testdb.AnalyzeSchema(db); err != nil {
		t.Fatal(err)
	}

	paused, inactive, refresh, err := CleanupProxyLimitViolations(context.Background())
	if err != nil {
		t.Fatalf("capacity cleanup: %v", err)
	}
	if paused != beyondBindLimit-2 || len(inactive) != beyondBindLimit-2 || len(refresh) != 0 {
		t.Fatalf("paused %d, inactive %d, refresh %d; want %d paused and inactive", paused, len(inactive), len(refresh), beyondBindLimit-2)
	}
	assertWorkspaceActiveRoutes(t, db, workspace.ID, 2)
}

func TestScrapeSourceSearchBeyondBindLimitPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	workspace := domain.Workspace{Name: "Large source"}
	if err := db.Create(&workspace).Error; err != nil {
		t.Fatal(err)
	}
	site := domain.ScrapeSite{URL: "https://large-source.example.test/list"}
	if err := db.Create(&site).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: workspace.ID, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
		t.Fatal(err)
	}
	seedRoutesBeyondBindLimit(t, db)
	manageRoutesBeyondBindLimit(t, db, workspace.ID)
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO proxy_scrape_site (proxy_id,scrape_site_id) SELECT n,?::bigint FROM generate_series(1,?::bigint) n`, []any{site.ID, beyondBindLimit}},
		{`INSERT INTO user_proxy_filter_indexes (workspace_id,proxy_id,host,ip_address,port,state) SELECT ?::bigint,n,'192.0.2.1','192.0.2.1',8080,'active' FROM generate_series(1,?::bigint) n`, []any{workspace.ID, beyondBindLimit}},
		{`INSERT INTO proxy_reputations (proxy_id,kind,score,label,calculated_at) SELECT n,'overall',50,CASE WHEN n = 65539 THEN 'good' ELSE 'neutral' END,CURRENT_TIMESTAMP FROM generate_series(1,?::bigint) n`, []any{beyondBindLimit}},
	} {
		if err := db.Exec(statement.sql, statement.args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	tag, err := CreateProxyTag(workspace.ID, "Needle", "#22c55e")
	if err != nil {
		t.Fatal(err)
	}
	for _, proxyID := range []uint64{1, beyondBindLimit} {
		if _, err := ReplaceProxyTags(workspace.ID, proxyID, []uint64{tag.ID}); err != nil {
			t.Fatal(err)
		}
	}

	tagged, total, err := GetScrapeSiteProxyPageWithOptions(workspace.ID, site.ID, 1, 20, "needle", dto.ProxyListFilters{}, ProxyPageQueryOptions{IncludeHealth: true, IncludeReputation: true})
	if err != nil {
		t.Fatalf("search by tag: %v", err)
	}
	if total != 2 || len(tagged) != 2 {
		t.Fatalf("tag search found %d routes in total and %d on the page, want 2", total, len(tagged))
	}
	for _, proxy := range tagged {
		if len(proxy.Tags) != 1 || proxy.Tags[0].ID != tag.ID || (proxy.Id != 1 && proxy.Id != beyondBindLimit) {
			t.Fatalf("tag search returned route %d with tags %+v", proxy.Id, proxy.Tags)
		}
	}

	good, total, err := GetScrapeSiteProxyPageWithOptions(workspace.ID, site.ID, 1, 20, "good", dto.ProxyListFilters{}, ProxyPageQueryOptions{IncludeHealth: true, IncludeReputation: true})
	if err != nil {
		t.Fatalf("search by reputation: %v", err)
	}
	if total != 1 || len(good) != 1 || good[0].Id != 65539 {
		t.Fatalf("reputation search found %d routes: %+v", total, good)
	}
}

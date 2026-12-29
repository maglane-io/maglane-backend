package database

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm/logger"
)

type failureActionQueryCounter struct {
	logger.Interface
	queries int
}

func (counter *failureActionQueryCounter) Trace(context.Context, time.Time, func() (string, int64), error) {
	counter.queries++
}

// Run with MAGLANE_TEST_POSTGRES_DSN. Each case uses an isolated schema and the
// production read models, source statistics, usage records, and tag cascades.
func TestFailureActionsPostgresLifecycleAndOperationBudget(t *testing.T) {
	const routeCount = 10000
	const transitions = 32
	queriesByAction := make(map[string]int)
	for _, action := range []string{domain.FailureActionPause, domain.FailureActionDelete} {
		t.Run(action, func(t *testing.T) {
			db := setupProxyIngestionPostgresTest(t)
			workspace := domain.Workspace{Name: "Failure actions", FailureAction: action}
			if err := db.Create(&workspace).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceSubscription{WorkspaceID: workspace.ID, OverageMode: domain.WorkspaceOverageUnlimited}).Error; err != nil {
				t.Fatal(err)
			}
			site := domain.ScrapeSite{URL: "https://failure-actions.example.test/proxies"}
			if err := db.Create(&site).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: workspace.ID, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
				t.Fatal(err)
			}
			input := make([]domain.Proxy, routeCount)
			for index := range input {
				input[index] = domain.Proxy{IP: fmt.Sprintf("10.10.%d.%d", index>>8, index&255), Port: 8080}
			}
			proxies, err := InsertAndGetProxiesWithWorkspace(input, workspace.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(proxies[0].Workspaces) != 1 || proxies[0].Workspaces[0].FailureAction != action {
				t.Fatal("checker hydration lost failure action")
			}
			if err := AssociateProxiesToScrapeSite(site.ID, proxies); err != nil {
				t.Fatal(err)
			}
			tag := domain.ProxyTag{WorkspaceID: workspace.ID, Name: "Failure test"}
			if err := db.Create(&tag).Error; err != nil {
				t.Fatal(err)
			}
			assignments := make([]domain.ProxyTagAssignment, transitions)
			for index := range assignments {
				assignments[index] = domain.ProxyTagAssignment{WorkspaceID: workspace.ID, ProxyID: proxies[index].ID, ProxyTagID: tag.ID}
			}
			if err := db.Create(&assignments).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id = ?", workspace.ID).Update("consecutive_failures", 2).Error; err != nil {
				t.Fatal(err)
			}
			counter := &failureActionQueryCounter{Interface: db.Logger}
			db.Logger = counter
			started := time.Now()
			for _, proxy := range proxies[:transitions] {
				var changed bool
				var inactive []domain.Proxy
				if action == domain.FailureActionDelete {
					changed, inactive, err = DeleteActiveManagedProxy(workspace.ID, proxy.ID)
				} else {
					changed, inactive, err = PauseManagedProxy(workspace.ID, proxy.ID, domain.ManagedProxyPauseReasonFailure)
				}
				if err != nil || !changed || len(inactive) != 1 {
					t.Fatalf("action=%s changed=%v inactive=%d error=%v", action, changed, len(inactive), err)
				}
			}
			elapsed := time.Since(started)
			queriesByAction[action] = counter.queries
			db.Logger = counter.Interface
			t.Logf("%s: %d routes, %d transitions, %d SQL statements, %.2f ms/transition", action, routeCount, transitions, counter.queries, float64(elapsed.Microseconds())/1000/transitions)
			var usage domain.WorkspaceUsagePeriod
			if err := db.First(&usage, "workspace_id = ?", workspace.ID).Error; err != nil {
				t.Fatal(err)
			}
			if usage.ActiveRoutes != routeCount-transitions {
				t.Fatalf("active usage = %d", usage.ActiveRoutes)
			}
			var stat domain.WorkspaceScrapeSourceStat
			if err := db.First(&stat, "workspace_id = ? AND scrape_site_id = ?", workspace.ID, site.ID).Error; err != nil {
				t.Fatal(err)
			}
			var indexCount, tagCount int64
			if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Where("workspace_id = ?", workspace.ID).Count(&indexCount).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Model(&domain.ProxyTagAssignment{}).Where("workspace_id = ?", workspace.ID).Count(&tagCount).Error; err != nil {
				t.Fatal(err)
			}
			wantStored, wantTags := int64(routeCount), int64(transitions)
			if action == domain.FailureActionDelete {
				wantStored -= transitions
				wantTags = 0
			}
			if int64(stat.ProxyCount) != wantStored || indexCount != wantStored || tagCount != wantTags {
				t.Fatalf("read models after %s: source=%d index=%d tags=%d", action, stat.ProxyCount, indexCount, tagCount)
			}
			if _, err := InsertAndGetProxiesWithWorkspace(input[:1], workspace.ID); err != nil {
				t.Fatal(err)
			}
			var managed domain.ManagedProxy
			if err := db.First(&managed, "workspace_id = ? AND proxy_id = ?", workspace.ID, proxies[0].ID).Error; err != nil {
				t.Fatal(err)
			}
			wantState, wantFailures := domain.ManagedProxyStatePaused, uint16(2)
			if action == domain.FailureActionDelete {
				wantState, wantFailures = domain.ManagedProxyStateActive, 0
			}
			if managed.State != wantState || managed.ConsecutiveFailures != wantFailures {
				t.Fatalf("reimport after %s: state=%s failures=%d", action, managed.State, managed.ConsecutiveFailures)
			}
		})
	}
	if len(queriesByAction) == 2 && queriesByAction[domain.FailureActionDelete] > queriesByAction[domain.FailureActionPause] {
		t.Fatalf("delete added lifecycle queries: pause=%d delete=%d", queriesByAction[domain.FailureActionPause], queriesByAction[domain.FailureActionDelete])
	}
}

func TestApplyManagedProxyFailureActionsBatchPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureReadModelSchema(db); err != nil {
		t.Fatal(err)
	}

	wsPause := domain.Workspace{Name: "Batch pause", FailureAction: domain.FailureActionPause}
	wsDelete := domain.Workspace{Name: "Batch delete", FailureAction: domain.FailureActionDelete}
	wsSibling := domain.Workspace{Name: "Batch sibling", FailureAction: domain.FailureActionPause}
	for _, ws := range []*domain.Workspace{&wsPause, &wsDelete, &wsSibling} {
		if err := db.Create(ws).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&domain.WorkspaceSubscription{
			WorkspaceID: ws.ID,
			OverageMode: domain.WorkspaceOverageUnlimited,
		}).Error; err != nil {
			t.Fatal(err)
		}
	}

	site := domain.ScrapeSite{URL: "https://batch-failure.example.test/proxies"}
	if err := db.Create(&site).Error; err != nil {
		t.Fatal(err)
	}
	for _, ws := range []domain.Workspace{wsPause, wsDelete} {
		if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: ws.ID, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
			t.Fatal(err)
		}
	}

	tag := domain.ProxyTag{WorkspaceID: wsDelete.ID, Name: "Checker rule tag"}
	if err := db.Create(&tag).Error; err != nil {
		t.Fatal(err)
	}
	timeout := uint16(2000)
	cfg := wsDelete.DefaultCheckerSettings()
	cfg.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "replace", Protocols: []string{"http"}, Timeout: &timeout}}
	wsDelete.CheckerConfig = cfg
	if err := db.Model(&wsDelete).Select("CheckerConfig").Updates(&wsDelete).Error; err != nil {
		t.Fatal(err)
	}

	// Import 4 proxies into wsPause and wsDelete; proxy[3] is also actively managed by wsSibling.
	input := []domain.Proxy{
		{IP: "10.50.0.1", Port: 8080},
		{IP: "10.50.0.2", Port: 8080},
		{IP: "10.50.0.3", Port: 8080},
		{IP: "10.50.0.4", Port: 8080},
	}
	proxies, err := InsertAndGetProxiesWithWorkspace(input, wsPause.ID, wsDelete.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := InsertAndGetProxiesWithWorkspace(input[3:4], wsSibling.ID); err != nil {
		t.Fatal(err)
	}
	if err := AssociateProxiesToScrapeSite(site.ID, proxies); err != nil {
		t.Fatal(err)
	}

	// Tag proxy[0] in wsDelete and compile its checker plan.
	if err := db.Create(&domain.ProxyTagAssignment{WorkspaceID: wsDelete.ID, ProxyID: proxies[0].ID, ProxyTagID: tag.ID}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCheckerWorkspace(context.Background(), wsDelete.ID); err != nil {
		t.Fatal(err)
	}

	// Drop proxy[1]'s filter index row in wsPause to verify missing-row fallback on pause.
	if err := db.Where("workspace_id = ? AND proxy_id = ?", wsPause.ID, proxies[1].ID).Delete(&domain.WorkspaceProxyFilterIndex{}).Error; err != nil {
		t.Fatal(err)
	}
	// Drop wsPause's usage row to verify missing-month usage fallback; keep wsDelete's usage row to verify O(1) decrement.
	if err := db.Where("workspace_id = ?", wsPause.ID).Delete(&domain.WorkspaceUsagePeriod{}).Error; err != nil {
		t.Fatal(err)
	}
	// Manually pause proxy[2] in wsDelete beforehand: it must be skipped (not deleted!).
	if err := db.Model(&domain.ManagedProxy{}).
		Where("workspace_id = ? AND proxy_id = ?", wsDelete.ID, proxies[2].ID).
		Updates(map[string]any{"state": domain.ManagedProxyStatePaused, "pause_reason": domain.ManagedProxyPauseReasonManual}).Error; err != nil {
		t.Fatal(err)
	}
	if err := refreshWorkspaceUsageActiveRoutes(db, wsDelete.ID); err != nil {
		t.Fatal(err)
	}
	if err := readmodel.RefreshWorkspaceScrapeSourceStats(db, ""); err != nil {
		t.Fatal(err)
	}

	queries := &testdb.QueryRecorder{Interface: db.Logger}
	db.Logger = queries
	res, err := ApplyManagedProxyFailureActions([]ManagedProxyFailureActionRequest{
		// Pause proxies[0], proxies[1], proxies[3] in wsPause (plus a duplicate to verify dedup).
		{WorkspaceID: wsPause.ID, ProxyID: proxies[0].ID, Action: domain.FailureActionPause},
		{WorkspaceID: wsPause.ID, ProxyID: proxies[0].ID, Action: domain.FailureActionPause},
		{WorkspaceID: wsPause.ID, ProxyID: proxies[1].ID, Action: domain.FailureActionPause},
		{WorkspaceID: wsPause.ID, ProxyID: proxies[3].ID, Action: domain.FailureActionPause},
		// Delete proxies[0] (tagged), proxies[1] (untagged), proxies[2] (already paused -> skip), proxies[3] (sibling active).
		{WorkspaceID: wsDelete.ID, ProxyID: proxies[0].ID, Action: domain.FailureActionDelete},
		{WorkspaceID: wsDelete.ID, ProxyID: proxies[1].ID, Action: domain.FailureActionDelete},
		{WorkspaceID: wsDelete.ID, ProxyID: proxies[2].ID, Action: domain.FailureActionDelete},
		{WorkspaceID: wsDelete.ID, ProxyID: proxies[3].ID, Action: domain.FailureActionDelete},
	})
	db.Logger = queries.Interface
	if err != nil {
		t.Fatal(err)
	}

	// Verify no synchronous scrape-source aggregation ran inside ApplyManagedProxyFailureActions.
	for _, q := range queries.Queries {
		if strings.Contains(q, "INSERT INTO user_scrape_source_stats") {
			t.Fatalf("batch failure actions ran synchronous scrape-source stats aggregation: %s", q)
		}
	}

	// 6 pairs transitioned: 3 in wsPause + 3 active in wsDelete (proxy[2] skipped because already paused).
	if len(res.Changed) != 6 {
		t.Fatalf("changed = %d, want 6: %+v", len(res.Changed), res.Changed)
	}
	if _, ok := res.Changed[ManagedProxyFailureActionKey{WorkspaceID: wsDelete.ID, ProxyID: proxies[2].ID}]; ok {
		t.Fatal("already-paused managed proxy was deleted")
	}

	// proxies[0] and proxies[1] now have no active owners; proxies[3] still has wsSibling active.
	if len(res.Inactive) != 2 {
		t.Fatalf("inactive = %d, want 2: %+v", len(res.Inactive), res.Inactive)
	}
	for _, idx := range []int{0, 1} {
		p, ok := res.Inactive[proxies[idx].ID]
		if !ok || len(p.Hash) == 0 {
			t.Fatalf("expected proxy[%d] (%d) in inactive with hash, got %+v", idx, proxies[idx].ID, p)
		}
	}
	if _, ok := res.Inactive[proxies[3].ID]; ok {
		t.Fatal("proxy[3] still actively managed by wsSibling should not be inactive")
	}

	// Verify wsPause filter indexes updated (including proxy[1] which had no index row before!).
	for _, idx := range []int{0, 1, 3} {
		var f domain.WorkspaceProxyFilterIndex
		if err := db.First(&f, "workspace_id = ? AND proxy_id = ?", wsPause.ID, proxies[idx].ID).Error; err != nil {
			t.Fatalf("load wsPause filter index for proxy[%d]: %v", idx, err)
		}
		if f.State != domain.ManagedProxyStatePaused || f.PauseReason != domain.ManagedProxyPauseReasonFailure {
			t.Fatalf("wsPause proxy[%d] filter index = %q/%q, want paused/failure", idx, f.State, f.PauseReason)
		}
	}

	// Verify wsDelete removed managed proxies, filter indexes, tags, checker plans, and recorded tombstone.
	var delRemaining, delIndexRemaining, delTags, delPlans, delTombstones int64
	if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id = ?", wsDelete.ID).Count(&delRemaining).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Where("workspace_id = ?", wsDelete.ID).Count(&delIndexRemaining).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.ProxyTagAssignment{}).Where("workspace_id = ?", wsDelete.ID).Count(&delTags).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.ProxyCheckerPlan{}).Where("workspace_id = ?", wsDelete.ID).Count(&delPlans).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.CheckerProxyChange{}).Where("workspace_id = ? AND proxy_id = ? AND deleted = TRUE", wsDelete.ID, proxies[0].ID).Count(&delTombstones).Error; err != nil {
		t.Fatal(err)
	}
	if delRemaining != 1 || delIndexRemaining != 1 || delTags != 0 || delPlans != 0 || delTombstones != 1 {
		t.Fatalf("wsDelete state: managed=%d index=%d tags=%d plans=%d tombstones=%d", delRemaining, delIndexRemaining, delTags, delPlans, delTombstones)
	}

	// Verify active route usage: wsPause fallback counted 1 active remaining (proxy[2]); wsDelete decremented 3 -> 0.
	var usagePause, usageDelete domain.WorkspaceUsagePeriod
	if err := db.First(&usagePause, "workspace_id = ?", wsPause.ID).Error; err != nil || usagePause.ActiveRoutes != 1 {
		t.Fatalf("wsPause usage = %+v err=%v, want ActiveRoutes=1", usagePause, err)
	}
	if err := db.First(&usageDelete, "workspace_id = ?", wsDelete.ID).Error; err != nil || usageDelete.ActiveRoutes != 0 {
		t.Fatalf("wsDelete usage = %+v err=%v, want ActiveRoutes=0", usageDelete, err)
	}

	// Draining read models flushes the coalesced source stats for wsDelete (4 -> 1 remaining).
	drainCtx, drainCancel := context.WithCancel(context.Background())
	drainCancel()
	readmodel.StartReadModelRefreshRoutine(drainCtx)
	var statDelete domain.WorkspaceScrapeSourceStat
	if err := db.First(&statDelete, "workspace_id = ? AND scrape_site_id = ?", wsDelete.ID, site.ID).Error; err != nil {
		t.Fatal(err)
	}
	if statDelete.ProxyCount != 1 {
		t.Fatalf("wsDelete scrape source proxy_count after drain = %d, want 1", statDelete.ProxyCount)
	}
}

func TestApplyManagedProxyFailureActionsConcurrentPauseRacePostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureReadModelSchema(db); err != nil {
		t.Fatal(err)
	}

	ws := domain.Workspace{Name: "Concurrent pause race", FailureAction: domain.FailureActionDelete}
	if err := db.Create(&ws).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.WorkspaceSubscription{WorkspaceID: ws.ID, OverageMode: domain.WorkspaceOverageUnlimited}).Error; err != nil {
		t.Fatal(err)
	}
	tag := domain.ProxyTag{WorkspaceID: ws.ID, Name: "Keep on manual pause"}
	if err := db.Create(&tag).Error; err != nil {
		t.Fatal(err)
	}
	timeout := uint16(2000)
	cfg := ws.DefaultCheckerSettings()
	cfg.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "replace", Protocols: []string{"http"}, Timeout: &timeout}}
	ws.CheckerConfig = cfg
	if err := db.Model(&ws).Select("CheckerConfig").Updates(&ws).Error; err != nil {
		t.Fatal(err)
	}

	proxies, err := InsertAndGetProxiesWithWorkspace([]domain.Proxy{{IP: "10.51.0.1", Port: 8080}}, ws.ID)
	if err != nil {
		t.Fatal(err)
	}
	proxyID := proxies[0].ID
	if err := db.Create(&domain.ProxyTagAssignment{WorkspaceID: ws.ID, ProxyID: proxyID, ProxyTagID: tag.ID}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCheckerWorkspace(context.Background(), ws.ID); err != nil {
		t.Fatal(err)
	}
	var wantPlans int64
	if err := db.Model(&domain.ProxyCheckerPlan{}).Where("workspace_id = ? AND proxy_id = ?", ws.ID, proxyID).Count(&wantPlans).Error; err != nil || wantPlans == 0 {
		t.Fatalf("expected checker plan overrides before race: count=%d err=%v", wantPlans, err)
	}

	// Lock the managed proxy row in a separate transaction to simulate a manual
	// pause racing with automatic failure deletion.
	pauseTx := db.Begin()
	if pauseTx.Error != nil {
		t.Fatal(pauseTx.Error)
	}
	defer func() { _ = pauseTx.Rollback().Error }()
	if err := pauseTx.Exec(`SELECT 1 FROM user_proxies WHERE workspace_id = ? AND proxy_id = ? FOR UPDATE`, ws.ID, proxyID).Error; err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		res ManagedProxyFailureActionResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := ApplyManagedProxyFailureActions([]ManagedProxyFailureActionRequest{{
			WorkspaceID: ws.ID,
			ProxyID:     proxyID,
			Action:      domain.FailureActionDelete,
		}})
		done <- outcome{res: res, err: err}
	}()

	// Give the automatic delete a moment to take its snapshot (seeing active)
	// and block on locked_active FOR UPDATE OF up.
	time.Sleep(100 * time.Millisecond)
	if err := pauseTx.Model(&domain.ManagedProxy{}).
		Where("workspace_id = ? AND proxy_id = ?", ws.ID, proxyID).
		Updates(map[string]any{"state": domain.ManagedProxyStatePaused, "pause_reason": domain.ManagedProxyPauseReasonManual}).Error; err != nil {
		t.Fatal(err)
	}
	if err := pauseTx.Commit().Error; err != nil {
		t.Fatal(err)
	}

	out := <-done
	if out.err != nil {
		t.Fatalf("ApplyManagedProxyFailureActions error: %v", out.err)
	}
	if len(out.res.Changed) != 0 {
		t.Fatalf("concurrently paused route was deleted: %+v", out.res.Changed)
	}

	var managed domain.ManagedProxy
	if err := db.First(&managed, "workspace_id = ? AND proxy_id = ?", ws.ID, proxyID).Error; err != nil {
		t.Fatalf("manually paused route was removed: %v", err)
	}
	if managed.State != domain.ManagedProxyStatePaused {
		t.Fatalf("state = %q, want paused", managed.State)
	}
	var tags, plans, tombstones int64
	if err := db.Model(&domain.ProxyTagAssignment{}).Where("workspace_id = ? AND proxy_id = ?", ws.ID, proxyID).Count(&tags).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.ProxyCheckerPlan{}).Where("workspace_id = ? AND proxy_id = ?", ws.ID, proxyID).Count(&plans).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.CheckerProxyChange{}).Where("workspace_id = ? AND proxy_id = ? AND deleted = TRUE", ws.ID, proxyID).Count(&tombstones).Error; err != nil {
		t.Fatal(err)
	}
	if tags != 1 || plans != wantPlans || tombstones != 0 {
		t.Fatalf("manual pause lost checker state: tags=%d plans=%d (want %d) tombstones=%d", tags, plans, wantPlans, tombstones)
	}
}

func TestApplyManagedProxyFailureActionsConcurrentLockOrderPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureReadModelSchema(db); err != nil {
		t.Fatal(err)
	}

	workspaces := []domain.Workspace{
		{Name: "Lock ws A", FailureAction: domain.FailureActionDelete},
		{Name: "Lock ws B", FailureAction: domain.FailureActionPause},
	}
	for i := range workspaces {
		if err := db.Create(&workspaces[i]).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&domain.WorkspaceSubscription{
			WorkspaceID: workspaces[i].ID,
			OverageMode: domain.WorkspaceOverageUnlimited,
		}).Error; err != nil {
			t.Fatal(err)
		}
	}
	tag := domain.ProxyTag{WorkspaceID: workspaces[0].ID, Name: "Lock tag"}
	if err := db.Create(&tag).Error; err != nil {
		t.Fatal(err)
	}
	timeout := uint16(1800)
	cfg := workspaces[0].DefaultCheckerSettings()
	cfg.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "replace", Protocols: []string{"http"}, Timeout: &timeout}}
	workspaces[0].CheckerConfig = cfg
	if err := db.Model(&workspaces[0]).Select("CheckerConfig").Updates(&workspaces[0]).Error; err != nil {
		t.Fatal(err)
	}

	const routeCount = 400
	input := make([]domain.Proxy, routeCount)
	for i := range input {
		input[i] = domain.Proxy{IP: fmt.Sprintf("10.61.%d.%d", i>>8, i&255), Port: 8080}
	}
	proxies, err := InsertAndGetProxiesWithWorkspace(input, workspaces[0].ID, workspaces[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	assignments := make([]domain.ProxyTagAssignment, routeCount/2)
	for i := range assignments {
		assignments[i] = domain.ProxyTagAssignment{WorkspaceID: workspaces[0].ID, ProxyID: proxies[i*2].ID, ProxyTagID: tag.ID}
	}
	if err := db.Create(&assignments).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCheckerWorkspace(context.Background(), workspaces[0].ID); err != nil {
		t.Fatal(err)
	}

	// Run two overlapping failure-action workers (one in reverse order to test
	// sorting), a concurrent checker snapshot loader, a re-importer, and a
	// read-model refresher simultaneously; none may deadlock.
	errs := make(chan error, 8)
	start := make(chan struct{})
	run := func(fn func() error) {
		go func() {
			<-start
			errs <- fn()
		}()
	}

	run(func() error {
		for round := 0; round < 10; round++ {
			reqs := make([]ManagedProxyFailureActionRequest, 0, 40)
			for i := round * 20; i < (round+1)*20; i++ {
				reqs = append(reqs,
					ManagedProxyFailureActionRequest{WorkspaceID: workspaces[0].ID, ProxyID: proxies[i].ID, Action: domain.FailureActionDelete},
					ManagedProxyFailureActionRequest{WorkspaceID: workspaces[1].ID, ProxyID: proxies[i].ID, Action: domain.FailureActionPause},
				)
			}
			if _, err := ApplyManagedProxyFailureActions(reqs); err != nil {
				return fmt.Errorf("forward batch %d: %w", round, err)
			}
		}
		return nil
	})
	run(func() error {
		for round := 9; round >= 0; round-- {
			reqs := make([]ManagedProxyFailureActionRequest, 0, 40)
			for i := (round+1)*20 - 1; i >= round*20; i-- {
				reqs = append(reqs,
					ManagedProxyFailureActionRequest{WorkspaceID: workspaces[1].ID, ProxyID: proxies[200+i].ID, Action: domain.FailureActionPause},
					ManagedProxyFailureActionRequest{WorkspaceID: workspaces[0].ID, ProxyID: proxies[200+i].ID, Action: domain.FailureActionDelete},
				)
			}
			if _, err := ApplyManagedProxyFailureActions(reqs); err != nil {
				return fmt.Errorf("reverse batch %d: %w", round, err)
			}
		}
		return nil
	})
	run(func() error {
		for round := 0; round < 10; round++ {
			if _, err := LoadCheckerWorkspace(context.Background(), workspaces[0].ID); err != nil {
				return fmt.Errorf("load checker workspace %d: %w", round, err)
			}
		}
		return nil
	})
	run(func() error {
		for round := 0; round < 5; round++ {
			if _, err := InsertAndGetProxiesWithWorkspace(input[round*20:(round+1)*20], workspaces[1].ID); err != nil {
				return fmt.Errorf("reimport %d: %w", round, err)
			}
		}
		return nil
	})
	run(func() error {
		ids := make([]uint64, 50)
		for i := range ids {
			ids[i] = proxies[i].ID
		}
		for round := 0; round < 5; round++ {
			if err := readmodel.RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(db, workspaces[1].ID, ids); err != nil {
				return fmt.Errorf("refresh filter index %d: %w", round, err)
			}
		}
		return nil
	})

	close(start)
	for range 5 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestApplyManagedProxyFailureActionsLargeScaleBudgetPostgres(t *testing.T) {
	const routeCount = 10000
	const batchTransitions = 250
	for _, action := range []string{domain.FailureActionPause, domain.FailureActionDelete} {
		t.Run(action, func(t *testing.T) {
			db := setupProxyIngestionPostgresTest(t)
			if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsureReadModelSchema(db); err != nil {
				t.Fatal(err)
			}
			ws := domain.Workspace{Name: "Scale " + action, FailureAction: action}
			if err := db.Create(&ws).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceSubscription{WorkspaceID: ws.ID, OverageMode: domain.WorkspaceOverageUnlimited}).Error; err != nil {
				t.Fatal(err)
			}
			site := domain.ScrapeSite{URL: "https://scale-failure.example.test/proxies"}
			if err := db.Create(&site).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: ws.ID, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
				t.Fatal(err)
			}
			tag := domain.ProxyTag{WorkspaceID: ws.ID, Name: "Scale tag"}
			if err := db.Create(&tag).Error; err != nil {
				t.Fatal(err)
			}
			timeout := uint16(2000)
			cfg := ws.DefaultCheckerSettings()
			cfg.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "replace", Protocols: []string{"http"}, Timeout: &timeout}}
			ws.CheckerConfig = cfg
			if err := db.Model(&ws).Select("CheckerConfig").Updates(&ws).Error; err != nil {
				t.Fatal(err)
			}

			input := make([]domain.Proxy, routeCount)
			for i := range input {
				input[i] = domain.Proxy{IP: fmt.Sprintf("10.60.%d.%d", i>>8, i&255), Port: 8080}
			}
			proxies, err := InsertAndGetProxiesWithWorkspace(input, ws.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := AssociateProxiesToScrapeSite(site.ID, proxies); err != nil {
				t.Fatal(err)
			}
			assignments := make([]domain.ProxyTagAssignment, batchTransitions/4)
			for i := range assignments {
				assignments[i] = domain.ProxyTagAssignment{WorkspaceID: ws.ID, ProxyID: proxies[i*4].ID, ProxyTagID: tag.ID}
			}
			if err := db.Create(&assignments).Error; err != nil {
				t.Fatal(err)
			}
			if _, err := LoadCheckerWorkspace(context.Background(), ws.ID); err != nil {
				t.Fatal(err)
			}
			if err := testdb.AnalyzeSchema(db); err != nil {
				t.Fatal(err)
			}

			reqs := make([]ManagedProxyFailureActionRequest, batchTransitions)
			for i := range reqs {
				reqs[i] = ManagedProxyFailureActionRequest{WorkspaceID: ws.ID, ProxyID: proxies[i].ID, Action: action}
			}

			recorder := &testdb.QueryRecorder{Interface: db.Logger}
			db.Logger = recorder
			started := time.Now()
			res, err := ApplyManagedProxyFailureActions(reqs)
			elapsed := time.Since(started)
			db.Logger = recorder.Interface
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Changed) != batchTransitions || len(res.Inactive) != batchTransitions {
				t.Fatalf("changed=%d inactive=%d want %d", len(res.Changed), len(res.Inactive), batchTransitions)
			}
			// A single 250-route batch must use constant O(1) SQL statements, not O(N).
			if len(recorder.Queries) > 10 {
				t.Fatalf("batch of %d %s actions issued %d SQL statements, want <= 10:\n%s",
					batchTransitions, action, len(recorder.Queries), strings.Join(recorder.Queries, "\n"))
			}
			t.Logf("batch %s: routes=%d transitions=%d sql=%d elapsed=%s (%.3f ms/transition)",
				action, routeCount, batchTransitions, len(recorder.Queries), elapsed, float64(elapsed.Microseconds())/1000/batchTransitions)
		})
	}
}

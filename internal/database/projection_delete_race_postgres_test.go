package database

import (
	"errors"
	"fmt"
	"testing"

	"maglane/internal/domain"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
)

// Refreshes run while every lifecycle path deletes, pauses and imports the
// same routes. None may deadlock, and no projection row may outlive its route.
func TestProjectionRefreshDuringRouteLifecyclePostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := schema.EnsureReadModelSchema(db); err != nil {
		t.Fatal(err)
	}
	workspaces := []domain.Workspace{
		{Name: "Projection race A", FailureAction: domain.FailureActionDelete},
		{Name: "Projection race B", FailureAction: domain.FailureActionDelete},
	}
	for i := range workspaces {
		if err := db.Create(&workspaces[i]).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&domain.WorkspaceSubscription{WorkspaceID: workspaces[i].ID, OverageMode: domain.WorkspaceOverageUnlimited}).Error; err != nil {
			t.Fatal(err)
		}
	}
	a, b := workspaces[0].ID, workspaces[1].ID

	const routes, rounds = 200, 30
	input := make([]domain.Proxy, routes)
	for i := range input {
		input[i] = domain.Proxy{IP: fmt.Sprintf("10.62.0.%d", i), Port: 8080}
	}
	proxies, err := InsertAndGetProxiesWithWorkspace(input, a, b)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]uint64, routes)
	for i, proxy := range proxies {
		ids[i] = proxy.ID
	}

	// The writers work on overlapping halves in opposite orders.
	manualIDs := make([]int, 0, routes*3/4)
	for i := routes*3/4 - 1; i >= 0; i-- {
		manualIDs = append(manualIDs, int(ids[i]))
	}
	failures := make([]ManagedProxyFailureActionRequest, 0, routes)
	for i := routes - 1; i >= routes/2; i-- {
		failures = append(failures,
			ManagedProxyFailureActionRequest{WorkspaceID: b, ProxyID: ids[i], Action: domain.FailureActionDelete},
			ManagedProxyFailureActionRequest{WorkspaceID: a, ProxyID: ids[i], Action: domain.FailureActionPause})
	}
	writers := []func(round int) error{
		func(int) error {
			_, _, err := DeleteProxyRelation(a, manualIDs)
			return err
		},
		func(int) error {
			_, err := ApplyManagedProxyFailureActions(failures)
			return err
		},
		func(int) error {
			_, err := InsertAndGetProxiesWithWorkspace(input, b, a)
			return err
		},
	}
	// Each writer commits a route and its projection row together, so no
	// snapshot may show the row alone. A later import would hide one again.
	checkOrphans := func(err error) error {
		var orphans int64
		if err := errors.Join(err, db.Raw(`SELECT COUNT(*) FROM user_proxy_filter_indexes ufi
WHERE NOT EXISTS (SELECT 1 FROM user_proxies up WHERE up.workspace_id = ufi.workspace_id AND up.proxy_id = ufi.proxy_id)`).Scan(&orphans).Error); err != nil {
			return err
		}
		if orphans != 0 {
			return fmt.Errorf("%d projection rows outlived their routes", orphans)
		}
		return nil
	}
	refreshers := []func(round int) error{
		// New metadata makes every projected row of both workspaces stale.
		func(round int) error {
			if err := db.Exec("UPDATE proxies SET country = ? WHERE id IN ?", fmt.Sprintf("C%d", round%10), ids).Error; err != nil {
				return err
			}
			return checkOrphans(readmodel.RefreshWorkspaceProxyFilterIndexes(db, "WHERE up.proxy_id IN ?", ids))
		},
		func(int) error {
			return checkOrphans(errors.Join(
				readmodel.RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(db, b, ids),
				readmodel.RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(db, a, ids)))
		},
	}

	stop := make(chan struct{})
	written := make(chan error, len(writers))
	refreshed := make(chan error, len(refreshers))
	for i, write := range writers {
		go func() {
			for round := range rounds {
				if err := write(round); err != nil {
					written <- fmt.Errorf("writer %d, round %d: %w", i, round, err)
					return
				}
			}
			written <- nil
		}()
	}
	for i, refresh := range refreshers {
		go func() {
			for round := 0; ; round++ {
				select {
				case <-stop:
					refreshed <- nil
					return
				default:
				}
				if err := refresh(round); err != nil {
					refreshed <- fmt.Errorf("refresher %d, round %d: %w", i, round, err)
					return
				}
			}
		}()
	}
	for range writers {
		if err := <-written; err != nil {
			t.Error(err)
		}
	}
	close(stop)
	for range refreshers {
		if err := <-refreshed; err != nil {
			t.Error(err)
		}
	}

	// One more import gives both workspaces every route again; a refresh must
	// still be able to project all of them.
	if _, err := InsertAndGetProxiesWithWorkspace(input, a, b); err != nil {
		t.Fatal(err)
	}
	if err := readmodel.RefreshWorkspaceProxyFilterIndexes(db, "WHERE up.proxy_id IN ?", ids); err != nil {
		t.Fatal(err)
	}
	var projected int64
	if err := db.Table("user_proxy_filter_indexes").Count(&projected).Error; err != nil {
		t.Fatal(err)
	}
	if projected != 2*routes {
		t.Errorf("projected %d of %d routes after the last refresh", projected, 2*routes)
	}
}

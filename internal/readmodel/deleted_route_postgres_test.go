package readmodel

import (
	"context"
	"testing"
	"time"

	"maglane/internal/domain"

	"gorm.io/gorm"
)

// startBlockedRefresh runs one projection refresh on its own connection and
// returns once it waits for a row lock or has finished without waiting.
func startBlockedRefresh(t *testing.T, db *gorm.DB, pairs []readModelProjectionPair) (blocked bool, done <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	result := make(chan error, 1)
	pid := make(chan int, 1)
	go func() {
		result <- db.WithContext(ctx).Connection(func(session *gorm.DB) error {
			var backend int
			if err := session.Raw("SELECT pg_backend_pid()").Scan(&backend).Error; err != nil {
				return err
			}
			pid <- backend
			return refreshWorkspaceProxyFilterPairs(session, pairs)
		})
	}()
	backend := <-pid
	for {
		var waiting bool
		if err := db.Raw("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = ? AND NOT granted)", backend).Scan(&waiting).Error; err != nil {
			t.Fatal(err)
		}
		if waiting {
			return true, result
		}
		select {
		case err := <-result:
			finished := make(chan error, 1)
			finished <- err
			return false, finished
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// A refresh reads ownership from its snapshot. When a deletion commits after
// that snapshot, the refresh must not write the route back: nothing would
// remove the row again, and the proxy list reads it without ownership.
func TestReadModelRefreshDoesNotRestoreDeletedRoutePostgres(t *testing.T) {
	for _, tc := range []struct {
		name      string
		projected bool // the route had an index row before the deletion
		commit    bool
	}{
		{"projected route deleted", true, true},
		{"unprojected route deleted", false, true},
		{"projected route kept by a rollback", true, false},
		{"unprojected route kept by a rollback", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, proxyID, owners := seedReadModelFanoutTest(t)
			pairs := make([]readModelProjectionPair, len(owners))
			for i, owner := range owners {
				pairs[i] = readModelProjectionPair{WorkspaceID: owner, ProxyID: proxyID}
			}
			if err := refreshWorkspaceProxyFilterPairs(db, pairs); err != nil {
				t.Fatal(err)
			}
			victim := owners[3]
			if !tc.projected {
				if err := db.Exec("DELETE FROM user_proxy_filter_indexes WHERE workspace_id = ?", victim).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Exec("UPDATE proxies SET country = 'DE' WHERE id = ?", proxyID).Error; err != nil {
				t.Fatal(err)
			}

			// The same two statements, in the same order, as a lifecycle delete.
			deletion := db.Begin()
			if deletion.Error != nil {
				t.Fatal(deletion.Error)
			}
			defer deletion.Rollback()
			if err := deletion.Exec("DELETE FROM user_proxies WHERE workspace_id = ? AND proxy_id = ?", victim, proxyID).Error; err != nil {
				t.Fatal(err)
			}
			if err := DeleteWorkspaceProxyFilterIndexPairs(deletion, []WorkspaceProxyPair{{WorkspaceID: victim, ProxyID: proxyID}}); err != nil {
				t.Fatal(err)
			}
			blocked, done := startBlockedRefresh(t, db, pairs)
			finish := deletion.Rollback
			if tc.commit {
				finish = deletion.Commit
			}
			if err := finish().Error; err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("refresh failed: %v (waited: %t)", err, blocked)
			}

			var countries []struct {
				WorkspaceID uint
				Country     string
			}
			if err := db.Model(&domain.WorkspaceProxyFilterIndex{}).Select("workspace_id, country").
				Where("proxy_id = ?", proxyID).Order("workspace_id").Scan(&countries).Error; err != nil {
				t.Fatal(err)
			}
			want := len(owners)
			if tc.commit {
				want--
			}
			if len(countries) != want {
				t.Errorf("indexed owners = %v, want %d of %v (refresh waited: %t)", countries, want, owners, blocked)
			}
			for _, row := range countries {
				if row.WorkspaceID == victim && tc.commit {
					t.Errorf("the refresh restored the route workspace %d had deleted", victim)
				}
				if row.Country != "DE" {
					t.Errorf("workspace %d kept the old content %q", row.WorkspaceID, row.Country)
				}
			}
		})
	}
}

// Account deletion locks the workspace, then removes projection rows before
// ownership rows. A refresh that writes both an existing and a missing row of
// that workspace must neither deadlock with it nor restore either row.
func TestReadModelRefreshDuringAccountDeletionPostgres(t *testing.T) {
	db, projectedID, owners := seedReadModelFanoutTest(t)
	workspaceID := owners[0]
	missing := domain.Proxy{IP: "192.0.2.77", Port: 81}
	if err := db.Create(&missing).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("INSERT INTO user_proxies (workspace_id, proxy_id, state) VALUES (?, ?, 'active')", workspaceID, missing.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := refreshWorkspaceProxyFilterPairs(db, []readModelProjectionPair{{WorkspaceID: workspaceID, ProxyID: projectedID}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE proxies SET country = 'DE' WHERE id = ?", projectedID).Error; err != nil {
		t.Fatal(err)
	}

	deletion := db.Begin()
	if deletion.Error != nil {
		t.Fatal(deletion.Error)
	}
	defer deletion.Rollback()
	for _, statement := range []string{
		"SELECT 1 FROM workspaces WHERE id = ? FOR UPDATE",
		"DELETE FROM user_proxy_filter_indexes WHERE workspace_id = ?",
	} {
		if err := deletion.Exec(statement, workspaceID).Error; err != nil {
			t.Fatal(err)
		}
	}
	blocked, done := startBlockedRefresh(t, db, []readModelProjectionPair{
		{WorkspaceID: workspaceID, ProxyID: projectedID},
		{WorkspaceID: workspaceID, ProxyID: missing.ID},
	})
	if !blocked {
		t.Fatal("the refresh did not wait for the deletion")
	}
	if err := deletion.Exec("DELETE FROM user_proxies WHERE workspace_id = ?", workspaceID).Error; err != nil {
		t.Fatal("account deletion: ", err)
	}
	if err := deletion.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal("refresh: ", err)
	}
	var left int64
	if err := db.Table("user_proxy_filter_indexes").Where("workspace_id = ?", workspaceID).Count(&left).Error; err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("%d projection rows outlived the account", left)
	}
}

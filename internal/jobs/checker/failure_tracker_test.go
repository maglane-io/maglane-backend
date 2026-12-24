package checker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maglane/internal/checkerconfig"
	"maglane/internal/checkpace"
	"maglane/internal/domain"
	proxyqueue "maglane/internal/jobs/queue/proxy"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

func TestFailureTrackerIncrementAndDefaultAutoPause(t *testing.T) {
	r := startTestRuntime(t)
	db := setupCheckerTestDB(t)

	user := domain.User{
		Email:                      "tracker-auto@example.com",
		Password:                   "password123",
		AutoRemoveFailingProxies:   true,
		AutoRemoveFailureThreshold: 2,
		HTTPSProtocol:              true,
		UseHttpsForSocks:           true,
	}
	if err := db.Create(&user).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	createCheckerWorkspace(t, db, user)

	proxy := domain.Proxy{
		IP:            "10.0.0.41",
		Port:          8080,
		Country:       "AA",
		EstimatedType: "residential",
	}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatalf("create proxy: %v", err)
	}

	link := domain.UserProxy{WorkspaceID: user.ID, ProxyID: proxy.ID}
	if err := db.Create(&link).Error; err != nil {
		t.Fatalf("link proxy: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	event := failureEvent{
		WorkspaceID:       user.ID,
		Success:           false,
		AutoRemove:        true,
		FailureThreshold:  user.AutoRemoveFailureThreshold,
		HasEligibleChecks: true,
	}

	if _, _, err := r.processFailureEvents(ctx, proxy.ID, []failureEvent{event}); err != nil {
		t.Fatalf("first failure: %v", err)
	}

	var state domain.UserProxy
	if err := db.First(&state, "workspace_id = ? AND proxy_id = ?", user.ID, proxy.ID).Error; err != nil {
		t.Fatalf("load user proxy state: %v", err)
	}
	if state.ConsecutiveFailures != 1 {
		t.Fatalf("consecutive failures = %d, want 1", state.ConsecutiveFailures)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()

	removed, orphaned, err := r.processFailureEvents(ctx2, proxy.ID, []failureEvent{event})
	if err != nil {
		t.Fatalf("second failure: %v", err)
	}
	if removed == nil {
		t.Fatalf("expected removed map to be populated")
	}
	if _, ok := removed[user.ID]; !ok {
		t.Fatalf("user %d not reported as removed", user.ID)
	}
	if len(orphaned) != 1 {
		t.Fatalf("orphaned proxies = %d, want 1", len(orphaned))
	}
	if orphaned[0].ID != proxy.ID {
		t.Fatalf("orphaned proxy id = %d, want %d", orphaned[0].ID, proxy.ID)
	}

	var remaining int64
	if err := db.Model(&domain.ManagedProxy{}).
		Where("workspace_id = ? AND proxy_id = ?", user.ID, proxy.ID).
		Count(&remaining).Error; err != nil {
		t.Fatalf("count managed proxy: %v", err)
	}
	if remaining != 1 {
		t.Fatalf("managed proxy rows remaining = %d, want 1", remaining)
	}
	var managed domain.ManagedProxy
	if err := db.First(&managed, "workspace_id = ? AND proxy_id = ?", user.ID, proxy.ID).Error; err != nil {
		t.Fatalf("load paused managed proxy: %v", err)
	}
	if managed.State != domain.ManagedProxyStatePaused || managed.PauseReason != domain.ManagedProxyPauseReasonFailure {
		t.Fatalf("managed proxy lifecycle = %q/%q, want paused/failure", managed.State, managed.PauseReason)
	}
}

func TestHandleFailureTrackingUsesEachWorkspaceAction(t *testing.T) {
	r := startTestRuntime(t)
	db := setupCheckerTestDB(t)
	workspaces := []domain.Workspace{
		{Name: "Pause workspace", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 2},
		{Name: "Delete workspace", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 2, FailureAction: domain.FailureActionDelete},
	}
	if err := db.Create(&workspaces).Error; err != nil {
		t.Fatal(err)
	}
	proxy := domain.Proxy{IP: "192.0.2.43", Port: 8080}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatal(err)
	}
	for _, workspace := range workspaces {
		if err := db.Create(&domain.ManagedProxy{WorkspaceID: workspace.ID, ProxyID: proxy.ID, ConsecutiveFailures: 1}).Error; err != nil {
			t.Fatal(err)
		}
	}
	proxy.Workspaces = workspaces
	removed, inactive := r.handleFailureTracking(proxy, map[uint]bool{}, map[uint]bool{workspaces[0].ID: true, workspaces[1].ID: true})
	if len(removed) != 2 || len(inactive) != 1 || inactive[0].ID != proxy.ID {
		t.Fatalf("failure actions returned removed=%v inactive=%v", removed, inactive)
	}
	var paused domain.ManagedProxy
	if err := db.First(&paused, "workspace_id = ? AND proxy_id = ?", workspaces[0].ID, proxy.ID).Error; err != nil {
		t.Fatal(err)
	}
	if paused.State != domain.ManagedProxyStatePaused || paused.PauseReason != domain.ManagedProxyPauseReasonFailure {
		t.Fatalf("default action produced %q/%q", paused.State, paused.PauseReason)
	}
	var count int64
	if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id = ? AND proxy_id = ?", workspaces[1].ID, proxy.ID).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("delete workspace still manages route: count=%d err=%v", count, err)
	}
	if err := db.Model(&domain.Proxy{}).Where("id = ?", proxy.ID).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("shared route was removed: count=%d err=%v", count, err)
	}
}

func TestDeleteFailureActionRequiresEligibleFailureAndEnabledThreshold(t *testing.T) {
	r := startTestRuntime(t)
	for _, test := range []struct {
		name         string
		enabled      bool
		eligible     bool
		success      bool
		threshold    uint8
		wantFailures uint16
	}{
		{name: "disabled", eligible: true, threshold: 2, wantFailures: 2},
		{name: "zero threshold", enabled: true, eligible: true, wantFailures: 2},
		{name: "below threshold", enabled: true, eligible: true, threshold: 3, wantFailures: 2},
		{name: "no eligible checks", enabled: true, threshold: 2, wantFailures: 1},
		{name: "success resets streak", enabled: true, eligible: true, success: true, threshold: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := setupCheckerTestDB(t)
			workspace := domain.Workspace{Name: "Delete guards", FailureAction: domain.FailureActionDelete}
			if err := db.Create(&workspace).Error; err != nil {
				t.Fatal(err)
			}
			proxy := domain.Proxy{IP: "192.0.2.44", Port: 8080}
			if err := db.Create(&proxy).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.ManagedProxy{WorkspaceID: workspace.ID, ProxyID: proxy.ID, ConsecutiveFailures: 1}).Error; err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			removed, inactive, err := r.processFailureEvents(ctx, proxy.ID, []failureEvent{{WorkspaceID: workspace.ID, AutoRemove: test.enabled, FailureThreshold: test.threshold, FailureAction: domain.FailureActionDelete, HasEligibleChecks: test.eligible, Success: test.success}})
			if err != nil {
				t.Fatal(err)
			}
			if len(removed) != 0 || len(inactive) != 0 {
				t.Fatalf("unexpected lifecycle action: removed=%v inactive=%v", removed, inactive)
			}
			var managed domain.ManagedProxy
			if err := db.First(&managed, "workspace_id = ? AND proxy_id = ?", workspace.ID, proxy.ID).Error; err != nil {
				t.Fatal(err)
			}
			if managed.State != domain.ManagedProxyStateActive || managed.ConsecutiveFailures != test.wantFailures {
				t.Fatalf("managed proxy = %+v, want active with %d failures", managed, test.wantFailures)
			}
		})
	}
}

func TestFailureTrackingRetainsCommittedDeletionsOnActionError(t *testing.T) {
	r := startTestRuntime(t)
	for _, failure := range []string{"later deletion", "inactive lookup"} {
		t.Run(failure, func(t *testing.T) {
			db := setupCheckerTestDB(t)
			workspaces := []domain.Workspace{
				{Name: "First delete", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 1, FailureAction: domain.FailureActionDelete},
				{Name: "Second delete", AutoRemoveFailingProxies: true, AutoRemoveFailureThreshold: 1, FailureAction: domain.FailureActionDelete},
			}
			if err := db.Create(&workspaces).Error; err != nil {
				t.Fatal(err)
			}
			proxy := domain.Proxy{IP: "192.0.2.45", Port: 8080}
			if err := db.Create(&proxy).Error; err != nil {
				t.Fatal(err)
			}
			for _, workspace := range workspaces {
				if err := db.Create(&domain.ManagedProxy{WorkspaceID: workspace.ID, ProxyID: proxy.ID}).Error; err != nil {
					t.Fatal(err)
				}
			}
			injected := errors.New("test lifecycle failure")
			if failure == "later deletion" {
				deletions := 0
				if err := db.Callback().Delete().Before("gorm:delete").Register("test:fail_second_deletion", func(tx *gorm.DB) {
					if tx.Statement.Table == "user_proxies" {
						deletions++
						if deletions == 2 {
							tx.AddError(injected)
						}
					}
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := db.Callback().Query().Before("gorm:query").Register("test:fail_inactive_lookup", func(tx *gorm.DB) {
					if tx.Statement.Table == "proxies" {
						tx.AddError(injected)
					}
				}); err != nil {
					t.Fatal(err)
				}
			}
			proxy.Workspaces = workspaces
			removed, _ := r.handleFailureTracking(proxy, map[uint]bool{}, map[uint]bool{workspaces[0].ID: true, workspaces[1].ID: true})
			wantRemoved := 1
			if failure == "inactive lookup" {
				// Batched actions commit all deletions before the single batched
				// inactive-route lookup runs, so both committed removals must be retained.
				wantRemoved = 2
			}
			if len(removed) != wantRemoved {
				t.Fatalf("committed removal lost after %s: got %v, want %d", failure, removed, wantRemoved)
			}
			if _, exists := removed[workspaces[0].ID]; !exists {
				t.Fatalf("wrong workspace removed: %v", removed)
			}
			filtered := filterRemovedWorkspaces(proxy, removed)
			if failure == "later deletion" {
				if len(filtered.Workspaces) != 1 || filtered.Workspaces[0].ID != workspaces[1].ID {
					t.Fatal("deleted workspace would remain in the queue payload")
				}
			} else if len(filtered.Workspaces) != 0 {
				t.Fatalf("deleted workspaces remained in the queue payload: %v", filtered.Workspaces)
			}
			var count int64
			if err := db.Model(&domain.ManagedProxy{}).Where("workspace_id = ? AND proxy_id = ?", workspaces[0].ID, proxy.ID).Count(&count).Error; err != nil || count != 0 {
				t.Fatalf("first deletion did not commit: count=%d error=%v", count, err)
			}
		})
	}
}

func TestFailureTrackerResetsOnSuccess(t *testing.T) {
	r := startTestRuntime(t)
	db := setupCheckerTestDB(t)

	user := domain.User{
		Email:                      "tracker-reset@example.com",
		Password:                   "password123",
		AutoRemoveFailingProxies:   true,
		AutoRemoveFailureThreshold: 3,
		HTTPSProtocol:              true,
		UseHttpsForSocks:           true,
	}
	if err := db.Create(&user).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	createCheckerWorkspace(t, db, user)

	proxy := domain.Proxy{
		IP:            "10.0.0.42",
		Port:          8081,
		Country:       "AA",
		EstimatedType: "residential",
	}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatalf("create proxy: %v", err)
	}

	link := domain.UserProxy{
		WorkspaceID:         user.ID,
		ProxyID:             proxy.ID,
		ConsecutiveFailures: 3,
	}
	if err := db.Create(&link).Error; err != nil {
		t.Fatalf("create user proxy: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	event := failureEvent{
		WorkspaceID:       user.ID,
		Success:           true,
		AutoRemove:        true,
		FailureThreshold:  user.AutoRemoveFailureThreshold,
		HasEligibleChecks: true,
	}

	if _, _, err := r.processFailureEvents(ctx, proxy.ID, []failureEvent{event}); err != nil {
		t.Fatalf("reset event: %v", err)
	}

	var state domain.UserProxy
	if err := db.First(&state, "workspace_id = ? AND proxy_id = ?", user.ID, proxy.ID).Error; err != nil {
		t.Fatalf("reload user proxy: %v", err)
	}
	if state.ConsecutiveFailures != 0 {
		t.Fatalf("consecutive failures after reset = %d, want 0", state.ConsecutiveFailures)
	}
}

func TestFailureTrackerUnblocksHealthyRequestsWhileActionsRun(t *testing.T) {
	r := startTestRuntime(t)
	db := setupCheckerTestDB(t)

	ws := domain.Workspace{
		Name:                       "Pipeline isolation",
		AutoRemoveFailingProxies:   true,
		AutoRemoveFailureThreshold: 1,
		FailureAction:              domain.FailureActionDelete,
	}
	if err := db.Create(&ws).Error; err != nil {
		t.Fatal(err)
	}
	failingProxy := domain.Proxy{IP: "10.0.1.1", Port: 8080}
	healthyProxy := domain.Proxy{IP: "10.0.1.2", Port: 8080}
	nextHealthyProxy := domain.Proxy{IP: "10.0.1.3", Port: 8080}
	for _, p := range []*domain.Proxy{&failingProxy, &healthyProxy, &nextHealthyProxy} {
		if err := db.Create(p).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&domain.ManagedProxy{WorkspaceID: ws.ID, ProxyID: p.ID, ConsecutiveFailures: 2}).Error; err != nil {
			t.Fatal(err)
		}
	}

	actionEntered := make(chan struct{})
	releaseAction := make(chan struct{})
	var enteredOnce sync.Once
	// Block inside ApplyManagedProxyFailureActions on the post-commit inactive
	// route lookup so SQLite shared-cache tests do not hold a table write lock
	// while the next healthy streak batch writes to user_proxies.
	if err := db.Callback().Query().Before("gorm:query").Register("test:block_failure_action", func(tx *gorm.DB) {
		if tx.Statement.Table == "proxies" {
			enteredOnce.Do(func() { close(actionEntered) })
			<-releaseAction
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-releaseAction:
		default:
			close(releaseAction)
		}
	})

	actionDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		removed, orphaned, err := r.processFailureEvents(ctx, failingProxy.ID, []failureEvent{{
			WorkspaceID:       ws.ID,
			Success:           false,
			AutoRemove:        true,
			FailureThreshold:  1,
			FailureAction:     domain.FailureActionDelete,
			HasEligibleChecks: true,
		}})
		if err != nil {
			actionDone <- err
			return
		}
		if _, ok := removed[ws.ID]; !ok || len(orphaned) != 1 {
			actionDone <- errors.New("unexpected action result")
			return
		}
		actionDone <- nil
	}()

	// Submit a healthy reset right alongside the failing proxy (same batch).
	healthyDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _, err := r.processFailureEvents(ctx, healthyProxy.ID, []failureEvent{{
			WorkspaceID:       ws.ID,
			Success:           true,
			AutoRemove:        true,
			FailureThreshold:  1,
			FailureAction:     domain.FailureActionDelete,
			HasEligibleChecks: true,
		}})
		healthyDone <- err
	}()

	select {
	case <-actionEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("failure action stage did not start")
	}

	// Same-batch healthy check must complete while the delete stage is blocked.
	select {
	case err := <-healthyDone:
		if err != nil {
			t.Fatalf("same-batch healthy check failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("same-batch healthy check was blocked by failure action")
	}

	// A subsequent healthy check in a later batch must also complete while the
	// delete stage is still blocked.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, _, err := r.processFailureEvents(ctx, nextHealthyProxy.ID, []failureEvent{{
		WorkspaceID:       ws.ID,
		Success:           true,
		AutoRemove:        true,
		FailureThreshold:  1,
		FailureAction:     domain.FailureActionDelete,
		HasEligibleChecks: true,
	}}); err != nil {
		t.Fatalf("subsequent healthy batch was blocked by failure action: %v", err)
	}

	close(releaseAction)
	select {
	case err := <-actionDone:
		if err != nil {
			t.Fatalf("failure action failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failure action did not finish after release")
	}
}

func TestWorkerSkipsOwnershipCheckAfterOrphanedFailureAction(t *testing.T) {
	t.Setenv("PROXY_QUEUE_ENCRYPT_CREDENTIALS", "false")
	db := setupCheckerTestDB(t)

	ws := domain.Workspace{
		Name:                       "Skip ownership",
		HTTPProtocol:               true,
		Timeout:                    1000,
		Retries:                    0,
		AutoRemoveFailingProxies:   true,
		AutoRemoveFailureThreshold: 1,
		FailureAction:              domain.FailureActionPause,
	}
	if err := db.Create(&ws).Error; err != nil {
		t.Fatal(err)
	}
	proxy := domain.Proxy{IP: "10.0.2.1", Port: 8080}
	if err := proxy.GenerateHash(); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ManagedProxy{WorkspaceID: ws.ID, ProxyID: proxy.ID}).Error; err != nil {
		t.Fatal(err)
	}
	proxy.Workspaces = []domain.Workspace{ws}

	judge := &domain.Judge{ID: 1, FullString: "http://judge.example.test/check"}
	snapshot := checkerconfig.Build(ws, nil, []domain.JudgeWithRegex{{Judge: judge, Regex: "ok"}}, nil)

	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	pace := checkpace.NewPacer()
	q := proxyqueue.NewRedisProxyQueue(client, pace)
	origQueue := proxyqueue.PublicProxyQueue
	origLookup := lookupCheckerWorkspace
	origCheck := checkProxyWithRetries
	origEnqueue := enqueueProxyStatistic
	proxyqueue.PublicProxyQueue = *q
	lookupCheckerWorkspace = func(id uint) (*checkerconfig.Workspace, bool) {
		if id == ws.ID {
			return snapshot, true
		}
		return nil, true
	}
	checked := make(chan struct{}, 1)
	checkProxyWithRetries = func(domain.Proxy, *domain.Judge, string, string, uint16, uint8, *requestMeter) (string, error, int64, uint8) {
		select {
		case checked <- struct{}{}:
		default:
		}
		return "", errors.New("connection refused"), 5, 0
	}
	enqueueProxyStatistic = func(domain.ProxyStatistic, []uint) {}
	t.Cleanup(func() {
		proxyqueue.PublicProxyQueue = origQueue
		lookupCheckerWorkspace = origLookup
		checkProxyWithRetries = origCheck
		enqueueProxyStatistic = origEnqueue
	})

	var ownershipQueries atomic.Int64
	if err := db.Callback().Query().Before("gorm:query").Register("test:count_ownership", func(tx *gorm.DB) {
		if tx.Statement.Table == "user_proxies" && tx.Statement.Distinct {
			ownershipQueries.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}

	if err := q.AddToQueueNow([]domain.Proxy{proxy}); err != nil {
		t.Fatal(err)
	}

	rt := NewRuntime(pace)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); rt.RunBatchers(ctx) }()
	go func() { defer wg.Done(); rt.work(ctx) }()

	select {
	case <-checked:
	case <-time.After(3 * time.Second):
		cancel()
		wg.Wait()
		t.Fatal("worker did not check proxy")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		exists, err := client.Exists(context.Background(), "proxy:"+string(proxy.Hash)).Result()
		if err != nil {
			t.Fatal(err)
		}
		if exists == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	if exists, err := client.Exists(context.Background(), "proxy:"+string(proxy.Hash)).Result(); err != nil || exists != 0 {
		t.Fatalf("orphaned proxy stayed in queue: exists=%d err=%v", exists, err)
	}
	if got := ownershipQueries.Load(); got != 0 {
		t.Fatalf("ownership verifier ran %d queries for an already-removed orphaned proxy, want 0", got)
	}
}

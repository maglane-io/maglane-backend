package searxng

import (
	"context"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	"maglane/internal/config"
	"maglane/internal/domain"
	testdb "maglane/internal/testkit/db"
)

type probeFunc func(ctx context.Context, req ProbeRequest) ProbeResult

func (f probeFunc) Probe(ctx context.Context, req ProbeRequest) ProbeResult { return f(ctx, req) }

func singleResultClient(onSearch func()) *fakeSearchClient {
	return &fakeSearchClient{handler: func(SearchRequest) (SearchResponse, error) {
		if onSearch != nil {
			onSearch()
		}
		return SearchResponse{Results: []SearchResult{{URL: "https://example.org/proxies.txt"}}}, nil
	}}
}

func assertNothingPublished(t *testing.T, db *gorm.DB, sources *dbSourceManager) {
	t.Helper()
	var subscriptions, active int64
	if err := db.Model(&domain.WorkspaceScrapeSite{}).Count(&subscriptions).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.SearXNGDiscoveredSource{}).Where("status = ?", domain.SearXNGSourceStatusActive).Count(&active).Error; err != nil {
		t.Fatal(err)
	}
	if subscriptions != 0 || active != 0 || len(sources.enqueued) != 0 {
		t.Fatalf("run published sources: subscriptions=%d tracked=%d enqueued=%v", subscriptions, active, sources.enqueued)
	}
}

func TestServiceRunNow_RejectsWorkspaceThatLostEligibilityDuringTheRun(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "false")
	for _, tc := range []struct {
		name string
		open func(db *gorm.DB, workspaceID, userID uint) error
	}{
		{"invitation", func(db *gorm.DB, workspaceID, userID uint) error {
			return db.Create(&domain.WorkspaceInvitation{
				WorkspaceID: workspaceID, InviteeUserID: userID, InviterEmail: "admin@example.test",
				Role: domain.WorkspaceRoleViewer, ExpiresAt: time.Now().UTC().Add(time.Hour),
			}).Error
		}},
		{"member", func(db *gorm.DB, workspaceID, userID uint) error {
			return db.Create(&domain.WorkspaceMembership{WorkspaceID: workspaceID, UserID: userID, Role: domain.WorkspaceRoleViewer}).Error
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testdb.OpenSQLite(t)
			_, ws := seedUserAndWorkspace(t, db, "admin@example.test", "admin", "Admin Pool")
			regular, _ := seedUserAndWorkspace(t, db, "user@example.test", "user", "Regular")
			sources := newDBSourceManager(t, db)
			cfg := defaultTestConfig(ws.ID)
			svc := NewService(db, ServiceOptions{
				Client: singleResultClient(func() {
					if err := tc.open(db, ws.ID, regular.ID); err != nil {
						t.Errorf("open workspace to a non-admin: %v", err)
					}
				}),
				Expander:    noopExpander{},
				Prober:      acceptAllProber{},
				Sources:     sources,
				ConfigFunc:  func() config.SearXNGPluginConfig { return cfg },
				RunWithLock: immediateLock,
			})

			summary, err := svc.RunNow(context.Background())
			if !errors.Is(err, ErrTargetWorkspaceNotAdmin) || summary.SourcesAdded != 0 {
				t.Fatalf("RunNow = %+v, %v; want ErrTargetWorkspaceNotAdmin and no sources", summary, err)
			}
			assertNothingPublished(t, db, sources)
			status, err := svc.Status(context.Background())
			if err != nil || status.LastStatus != "error" || status.LastError != ErrTargetWorkspaceNotAdmin.Error() {
				t.Fatalf("status = %q %q (err %v), want the eligibility error", status.LastStatus, status.LastError, err)
			}
		})
	}
}

func TestServiceRunNow_DiscardsResultsWhenCanceledDuringTheLastProbe(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "false")
	db := testdb.OpenSQLite(t)
	_, ws := seedUserAndWorkspace(t, db, "admin@example.test", "admin", "Admin Pool")
	sources := newDBSourceManager(t, db)
	cfg := defaultTestConfig(ws.ID)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(db, ServiceOptions{
		Client:   singleResultClient(nil),
		Expander: noopExpander{},
		Prober: probeFunc(func(context.Context, ProbeRequest) ProbeResult {
			cancel()
			return ProbeResult{Accepted: true, ProxyCount: 10, UniqueIPs: 10}
		}),
		Sources:     sources,
		ConfigFunc:  func() config.SearXNGPluginConfig { return cfg },
		RunWithLock: immediateLock,
	})

	summary, err := svc.RunNow(ctx)
	if !errors.Is(err, context.Canceled) || summary.SourcesAdded != 0 {
		t.Fatalf("RunNow = %+v, %v; want context.Canceled and no sources", summary, err)
	}
	assertNothingPublished(t, db, sources)
	// The next leader must not wait an interval for a run that never finished.
	status, err := svc.Status(context.Background())
	if err != nil || status.LastRunAt != nil || status.NextRunAt != nil {
		t.Fatalf("canceled run recorded last=%v next=%v (err %v), want no completed run", status.LastRunAt, status.NextRunAt, err)
	}
}

// cancelAfterSave cancels the run once the subscription transaction committed.
type cancelAfterSave struct {
	*dbSourceManager
	cancel context.CancelFunc
}

func (m cancelAfterSave) SaveSources(ctx context.Context, workspaceID uint, urls []string, tagIDs []uint64, afterSave func(tx *gorm.DB, sites []domain.ScrapeSite) error) ([]domain.ScrapeSite, error) {
	saved, err := m.dbSourceManager.SaveSources(ctx, workspaceID, urls, tagIDs, afterSave)
	m.cancel()
	return saved, err
}

func TestServiceRunNow_RollsBackWhenCanceledBeforePublication(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "false")
	db := testdb.OpenSQLite(t)
	_, ws := seedUserAndWorkspace(t, db, "admin@example.test", "admin", "Admin Pool")
	sources := newDBSourceManager(t, db)
	cfg := defaultTestConfig(ws.ID)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(db, ServiceOptions{
		Client:      singleResultClient(nil),
		Expander:    noopExpander{},
		Prober:      acceptAllProber{},
		Sources:     cancelAfterSave{dbSourceManager: sources, cancel: cancel},
		ConfigFunc:  func() config.SearXNGPluginConfig { return cfg },
		RunWithLock: immediateLock,
	})

	if summary, err := svc.RunNow(ctx); !errors.Is(err, context.Canceled) || summary.SourcesAdded != 0 {
		t.Fatalf("RunNow = %+v, %v; want context.Canceled and no sources", summary, err)
	}
	assertNothingPublished(t, db, sources)
	var sites int64
	if err := db.Model(&domain.ScrapeSite{}).Count(&sites).Error; err != nil || sites != 0 {
		t.Fatalf("rollback left %d orphan scrape sites (err %v)", sites, err)
	}
}

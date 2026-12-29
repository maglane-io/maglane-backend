package searxng

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"maglane/internal/config"
	"maglane/internal/domain"
	sitequeue "maglane/internal/jobs/queue/sites"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"
)

func TestServiceEndToEndPostgresAndRedisQueue(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "false")

	db := testdb.OpenPostgres(t)
	prevDB := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = prevDB })

	mr := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })

	prevQueue := sitequeue.PublicScrapeSiteQueue
	sitequeue.PublicScrapeSiteQueue = *sitequeue.NewRedisScrapeSiteQueue(redisClient, nil)
	t.Cleanup(func() { sitequeue.PublicScrapeSiteQueue = prevQueue })

	_, adminWS := seedUserAndWorkspace(t, db, "pg-admin@example.test", "admin", "Postgres Admin Discovery")
	tag := domain.ProxyTag{WorkspaceID: adminWS.ID, Name: "auto-searxng", Color: "#22C55E"}
	if err := db.Create(&tag).Error; err != nil {
		t.Fatal(err)
	}

	eligible, err := NewStore(db).ListEligibleWorkspaces(context.Background())
	if err != nil {
		t.Fatalf("Postgres ListEligibleWorkspaces failed: %v", err)
	}
	foundTag := false
	for _, ws := range eligible {
		if ws.ID == adminWS.ID {
			foundTag = len(ws.Tags) == 1 && ws.Tags[0].ID == tag.ID && ws.Tags[0].Name == tag.Name
		}
	}
	if !foundTag {
		t.Fatalf("eligible workspaces = %+v, want workspace %d with tag %d", eligible, adminWS.ID, tag.ID)
	}

	searxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/search" || r.URL.Query().Get("format") != "json" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"query": "proxy list",
			"results": [
				{"url": "https://github.com/example-org/proxy-repo/blob/main/http.txt"},
				{"url": "https://vendor.example.org/landing-docs"},
				{"url": "http://127.0.0.1:9999/ssrf.txt"}
			]
		}`))
	}))
	defer searxSrv.Close()

	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/example-org/proxy-repo/main/http.txt":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("45.10.20.1:8080\n45.10.20.2:3128\n45.10.20.3:1080\n"))
		case "/landing-docs":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html><body>No proxies here, only docs</body></html>"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstreamSrv.Close()

	prober := NewHTTPProber(HTTPProberOptions{
		HTTPClient: newRoutedHTTPClient(upstreamSrv),
	})
	prober.validateURL = nil

	cfg := defaultTestConfig(adminWS.ID)
	cfg.BaseURL = searxSrv.URL
	cfg.AutoTagIDs = []uint64{tag.ID}
	cfg.PruneEmptyFailures = 1

	now := time.Now().UTC()
	svc := NewService(db, ServiceOptions{
		Expander:    noopExpander{},
		Prober:      prober,
		ConfigFunc:  func() config.SearXNGPluginConfig { return cfg },
		Now:         func() time.Time { return now },
		RunWithLock: immediateLock,
	})

	sum, err := svc.RunNow(context.Background())
	if err != nil {
		t.Fatalf("Postgres RunNow failed: %v", err)
	}
	if sum.Status != "success" || sum.SourcesAdded != 1 || sum.ActiveSources != 1 {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	// Verify real scrapestore subscription uses HTTP fetch mode and tag rule was applied.
	var sub domain.WorkspaceScrapeSite
	if err := db.Where("workspace_id = ?", adminWS.ID).First(&sub).Error; err != nil {
		t.Fatalf("load subscription: %v", err)
	}
	if sub.FetchMode != domain.ScrapeFetchHTTP || sub.ManagedBy != domain.ScrapeSourceManagedBySearXNG {
		t.Fatalf("subscription fetch_mode=%q managed_by=%q, want %q and %q", sub.FetchMode, sub.ManagedBy, domain.ScrapeFetchHTTP, domain.ScrapeSourceManagedBySearXNG)
	}
	var provenance domain.SearXNGDiscoveredSource
	if err := db.Where("workspace_id = ? AND scrape_site_id = ?", adminWS.ID, sub.ScrapeSiteID).Take(&provenance).Error; err != nil {
		t.Fatalf("provenance was not committed with the subscription: %v", err)
	}
	var rejected domain.SearXNGDiscoveredSource
	if err := db.Where("workspace_id = ? AND url = ?", adminWS.ID, "https://vendor.example.org/landing-docs").Take(&rejected).Error; err != nil {
		t.Fatalf("rejected candidate cooldown was not persisted: %v", err)
	}
	if rejected.Status != domain.SearXNGSourceStatusRejected || rejected.ScrapeSiteID != nil || rejected.CooldownUntil == nil {
		t.Fatalf("unexpected rejected candidate row: %+v", rejected)
	}
	var tagRuleCount int64
	if err := db.Model(&domain.ScrapeSourceTag{}).
		Where("workspace_id = ? AND scrape_site_id = ? AND proxy_tag_id = ?", adminWS.ID, sub.ScrapeSiteID, tag.ID).
		Count(&tagRuleCount).Error; err != nil || tagRuleCount != 1 {
		t.Fatalf("tag rules = %d, err = %v, want 1", tagRuleCount, err)
	}
	queuedCount, err := sitequeue.PublicScrapeSiteQueue.GetScrapeSiteCount()
	if err != nil || queuedCount != 1 {
		t.Fatalf("queued scrape sites = %d, err = %v, want 1", queuedCount, err)
	}

	// Mark the source empty on scrape and run again -> must prune subscription, remove from Redis queue, and delete orphan.
	scrapedAt := now.Add(time.Minute)
	if err := db.Model(&domain.WorkspaceScrapeSite{}).
		Where("workspace_id = ? AND scrape_site_id = ?", adminWS.ID, sub.ScrapeSiteID).
		Updates(map[string]any{"last_scraped_at": scrapedAt, "last_scrape_status": "empty", "last_scrape_proxy_count": 0}).Error; err != nil {
		t.Fatal(err)
	}
	now = scrapedAt.Add(time.Minute)

	sum2, err := svc.RunNow(context.Background())
	if err != nil {
		t.Fatalf("prune RunNow failed: %v", err)
	}
	if sum2.SourcesPruned != 1 || sum2.SourcesAdded != 0 {
		t.Fatalf("unexpected prune summary: %+v", sum2)
	}

	queuedAfter, err := sitequeue.PublicScrapeSiteQueue.GetScrapeSiteCount()
	if err != nil || queuedAfter != 0 {
		t.Fatalf("queued scrape sites after prune = %d, err = %v, want 0", queuedAfter, err)
	}
	var orphanSites int64
	if err := db.Model(&domain.ScrapeSite{}).Where("id = ?", sub.ScrapeSiteID).Count(&orphanSites).Error; err != nil || orphanSites != 0 {
		t.Fatalf("orphan scrape site was not deleted: count=%d err=%v", orphanSites, err)
	}
}

// An invitation that is still uncommitted when the run subscribes its results
// must be waited for: its foreign key holds the workspace row.
func TestServiceRunNow_WaitsForAnUncommittedInvitationPostgres(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "false")
	db := testdb.OpenPostgres(t)
	prevDB := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = prevDB })
	mr := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })
	prevQueue := sitequeue.PublicScrapeSiteQueue
	sitequeue.PublicScrapeSiteQueue = *sitequeue.NewRedisScrapeSiteQueue(redisClient, nil)
	t.Cleanup(func() { sitequeue.PublicScrapeSiteQueue = prevQueue })

	_, ws := seedUserAndWorkspace(t, db, "race-admin@example.test", "admin", "Race Discovery")
	regular, _ := seedUserAndWorkspace(t, db, "race-user@example.test", "user", "Race Regular")

	inviteTx := db.Begin()
	if inviteTx.Error != nil {
		t.Fatal(inviteTx.Error)
	}
	defer inviteTx.Rollback()
	var invitePID int
	if err := inviteTx.Raw("SELECT pg_backend_pid()").Scan(&invitePID).Error; err != nil {
		t.Fatal(err)
	}
	cfg := defaultTestConfig(ws.ID)
	svc := NewService(db, ServiceOptions{
		Client: singleResultClient(func() {
			if err := inviteTx.Create(&domain.WorkspaceInvitation{
				WorkspaceID: ws.ID, InviteeUserID: regular.ID, InviterEmail: "race-admin@example.test",
				Role: domain.WorkspaceRoleViewer, ExpiresAt: time.Now().UTC().Add(time.Hour),
			}).Error; err != nil {
				t.Errorf("create invitation: %v", err)
			}
		}),
		Expander:    noopExpander{},
		Prober:      acceptAllProber{},
		ConfigFunc:  func() config.SearXNGPluginConfig { return cfg },
		RunWithLock: immediateLock,
	})

	done := make(chan error, 1)
	go func() {
		_, err := svc.RunNow(context.Background())
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var blocked int64
		if err := db.Raw("SELECT count(*) FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))", invitePID).Scan(&blocked).Error; err != nil {
			t.Fatal(err)
		}
		if blocked > 0 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("run finished (%v) without waiting for the uncommitted invitation", err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("run neither finished nor waited for the invitation")
		}
	}
	if err := inviteTx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrTargetWorkspaceNotAdmin) {
		t.Fatalf("RunNow = %v, want ErrTargetWorkspaceNotAdmin", err)
	}
	var subscriptions int64
	if err := db.Model(&domain.WorkspaceScrapeSite{}).Where("workspace_id = ?", ws.ID).Count(&subscriptions).Error; err != nil || subscriptions != 0 {
		t.Fatalf("subscriptions = %d (err %v), want 0", subscriptions, err)
	}
	if queued, err := sitequeue.PublicScrapeSiteQueue.GetScrapeSiteCount(); err != nil || queued != 0 {
		t.Fatalf("queued sources = %d (err %v), want 0", queued, err)
	}
}

package scraper

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"maglane/internal/checkpace"
	"maglane/internal/domain"
	proxyqueue "maglane/internal/jobs/queue/proxy"
	sitequeue "maglane/internal/jobs/queue/sites"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"
)

// A manual and a plugin-managed subscription in the same mode share one fetch.
// The body fetched under the strict policy stays under it, whichever of them
// is due and even when the managed one ends before the body is processed.
func TestSharedFetchDropsNonPublicProxiesForEverySubscriberPostgres(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "true")
	const page = "<li>8.8.8.8:8080</li> and <li>10.0.0.5:3128</li> and <li>127.0.0.1:1080</li>"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, page) }))
	defer server.Close()
	// The strict client refuses to dial loopback. It clones DefaultTransport,
	// whose TLS dialer connects this public address to the test server.
	const publicURL = "https://93.184.216.34/list"
	transport := http.DefaultTransport.(*http.Transport)
	originalDial := transport.DialTLSContext
	transport.DialTLSContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	t.Cleanup(func() { transport.DialTLSContext = originalDial })

	const manual, managed = uint(1), uint(2)
	for _, tc := range []struct {
		name            string
		unsubscribeLate bool
	}{
		{"managed subscriber not due", false},
		{"managed subscriber gone before processing", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testdb.OpenPostgres(t)
			redisClient := usePublicScrapeQueue(t)
			previousDB, previousJobs, previousProxies := pg.DB, postProcessQueue, proxyqueue.PublicProxyQueue
			pg.DB = db
			postProcessQueue = make(chan scrapedHTMLJob, 1)
			proxyqueue.PublicProxyQueue = *proxyqueue.NewRedisProxyQueue(redisClient, nil)
			t.Cleanup(func() {
				pg.DB, postProcessQueue, proxyqueue.PublicProxyQueue = previousDB, previousJobs, previousProxies
			})
			site := domain.ScrapeSite{URL: publicURL}
			if err := db.Create(&site).Error; err != nil {
				t.Fatal(err)
			}
			for _, id := range []uint{manual, managed} {
				user := domain.User{Email: fmt.Sprintf("user-%d@example.test", id), Password: "hashed-password"}
				if err := db.Create(&user).Error; err != nil {
					t.Fatal(err)
				}
				if ws := testdb.CreateWorkspaceForUser(t, db, user); ws.ID != id {
					t.Fatalf("workspace ID = %d, want %d", ws.ID, id)
				}
			}
			subscriptions := []domain.WorkspaceScrapeSite{
				{WorkspaceID: manual, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP},
				{WorkspaceID: managed, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP, ManagedBy: domain.ScrapeSourceManagedBySearXNG},
			}
			if err := db.Create(&subscriptions).Error; err != nil {
				t.Fatal(err)
			}

			pace := checkpace.NewPacer()
			pace.Publish(checkpace.Compute(time.Now(), []checkpace.Allowance{
				{WorkspaceID: manual, MonthlyChecks: 1, MonthlyScrapes: 1_000_000, ScrapesPerCycle: 1},
				{WorkspaceID: managed, MonthlyChecks: 1, MonthlyScrapes: 1, UsedScrapes: 1, ScrapesPerCycle: 1},
			}))
			job := sitequeue.ScrapeSiteJob{Site: site}
			if !NewDispatcher(pace).scrapeSite(context.Background(), &job) || len(postProcessQueue) != 1 {
				t.Fatalf("scraped pages = %d, want 1", len(postProcessQueue))
			}
			if tc.unsubscribeLate {
				if err := db.Where("workspace_id = ?", managed).Delete(&domain.WorkspaceScrapeSite{}).Error; err != nil {
					t.Fatal(err)
				}
			}
			processScrapedHTMLJob(<-postProcessQueue)

			var subscription domain.WorkspaceScrapeSite
			if err := db.Where("workspace_id = ?", manual).Take(&subscription).Error; err != nil {
				t.Fatal(err)
			}
			if subscription.LastScrapeStatus != "success" || subscription.LastScrapeError != "" || subscription.LastScrapeProxyCount != 1 {
				t.Fatalf("manual subscriber result = %q (%s) with %d proxies, want only the public one",
					subscription.LastScrapeStatus, subscription.LastScrapeError, subscription.LastScrapeProxyCount)
			}
			var routes []domain.Proxy
			if err := db.Find(&routes).Error; err != nil {
				t.Fatal(err)
			}
			for _, route := range routes {
				if route.GetIp() != "8.8.8.8" {
					t.Fatalf("stored non-public proxy %s from a strict fetch", route.GetIp())
				}
			}
		})
	}
}

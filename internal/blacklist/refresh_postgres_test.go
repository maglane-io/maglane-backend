package blacklist

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

// setupRefreshPostgres gives a test its own migrated schema, reachable through
// both the pool and the native COPY connection, an empty cache and a settings
// file in a temporary directory.
func setupRefreshPostgres(t *testing.T) *gorm.DB {
	t.Helper()
	db := testdb.OpenPostgres(t)
	var schemaName string
	if err := db.Raw("SELECT current_schema()").Scan(&schemaName).Error; err != nil {
		t.Fatal(err)
	}
	previousDB, previousConfig := pg.DB, config.GetConfig()
	previousIPs, previousRanges := cache.Load(), rangeCache.Load()
	pg.DB = db
	pg.SetDSN(testdb.PostgresDSN(t) + " search_path=" + schemaName)
	cache.Store(map[string]struct{}{})
	rangeCache.Store(blacklistRangeCache{})
	t.Chdir(t.TempDir())
	t.Cleanup(func() {
		pg.DB = previousDB
		cache.Store(previousIPs)
		rangeCache.Store(previousRanges)
		if err := config.SetConfig(previousConfig); err != nil {
			t.Errorf("restore settings: %v", err)
		}
	})
	return db
}

func useSources(t *testing.T, sources ...string) {
	t.Helper()
	settings := config.GetConfig()
	settings.BlacklistSources = sources
	if err := config.SetConfig(settings); err != nil {
		t.Fatalf("configure sources: %v", err)
	}
}

// feedServer serves blacklist feeds whose content a test can change. A feed
// without content answers 503.
type feedServer struct {
	*httptest.Server
	mu    sync.Mutex
	feeds map[string]string
}

func newFeedServer(t *testing.T) *feedServer {
	t.Helper()
	server := &feedServer{feeds: map[string]string{}}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server.mu.Lock()
		body, available := server.feeds[r.URL.Path]
		server.mu.Unlock()
		if !available {
			http.Error(w, "192.0.2.250 is not a listed address", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	previous := httpClient
	httpClient = server.Client()
	t.Cleanup(func() {
		httpClient = previous
		server.Close()
	})
	return server
}

func (s *feedServer) serve(path string, entries ...string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.feeds[path] = strings.Join(entries, "\n")
	return s.URL + path
}

func (s *feedServer) fail(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.feeds, path)
}

func runRefresh(t *testing.T) *RefreshOutcome {
	t.Helper()
	outcome, err := Refresh(context.Background(), "test")
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	return outcome
}

// assertBlacklist checks the stored entries and that the import filter, which
// reads the cache, blocks the same single addresses.
func assertBlacklist(t *testing.T, step string, want ...string) {
	t.Helper()
	ips, err := ListBlacklistedIPs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ranges, err := ListBlacklistedRanges(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	stored := slices.Clone(ips)
	for _, entry := range ranges {
		stored = append(stored, entry.CIDR)
	}
	slices.Sort(stored)
	slices.Sort(want)
	if !slices.Equal(stored, want) {
		t.Fatalf("%s: stored blacklist = %v, want %v", step, stored, want)
	}
	if cached := cache.Load(); len(cached) != len(ips) {
		t.Fatalf("%s: cached IPs = %v, want %v", step, cached, ips)
	}
	if cached := rangeCache.Load().entries; len(cached) != len(ranges) {
		t.Fatalf("%s: cached ranges = %v, want %v", step, cached, ranges)
	}
}

func createManagedRoute(t *testing.T, db *gorm.DB, workspaceID uint, address string) domain.Proxy {
	t.Helper()
	proxy := domain.Proxy{Port: 8080, Country: "N/A", EstimatedType: "N/A"}
	if err := proxy.SetIP(address); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ManagedProxy{WorkspaceID: workspaceID, ProxyID: proxy.ID}).Error; err != nil {
		t.Fatal(err)
	}
	return proxy
}

func createWorkspace(t *testing.T, db *gorm.DB) domain.Workspace {
	t.Helper()
	workspace := domain.Workspace{Name: "Blacklist", CheckerConfig: testdb.CheckerProfiles()}
	if err := db.Create(&workspace).Error; err != nil {
		t.Fatal(err)
	}
	return workspace
}

func managedAddresses(t *testing.T, db *gorm.DB) []string {
	t.Helper()
	addresses := []string{}
	if err := db.Raw(`SELECT p.host FROM proxies p JOIN user_proxies up ON up.proxy_id = p.id ORDER BY p.host`).
		Scan(&addresses).Error; err != nil {
		t.Fatal(err)
	}
	return addresses
}

func assertManagedAddresses(t *testing.T, step string, db *gorm.DB, want ...string) {
	t.Helper()
	if got := managedAddresses(t, db); !slices.Equal(got, want) {
		t.Fatalf("%s: managed routes = %v, want %v", step, got, want)
	}
}

func TestRefreshKeepsLastGoodEntriesOfFailedSourcesPostgres(t *testing.T) {
	setupRefreshPostgres(t)
	server := newFeedServer(t)
	first := server.serve("/first", "192.0.2.1", "192.0.2.2", "192.0.2.3", "198.51.100.0/24")
	second := server.serve("/second", "192.0.2.3", "192.0.2.4", "198.51.100.0/24", "203.0.113.0/24")
	useSources(t, first, second)

	runRefresh(t)
	assertBlacklist(t, "both sources", "192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4", "198.51.100.0/24", "203.0.113.0/24")

	// The first source drops everything but one entry while the second fails.
	// Entries only the first reported go; entries the second also reported stay.
	server.serve("/first", "192.0.2.1", "192.0.2.5")
	server.fail("/second")
	runRefresh(t)
	assertBlacklist(t, "one failed source", "192.0.2.1", "192.0.2.3", "192.0.2.4", "192.0.2.5", "198.51.100.0/24", "203.0.113.0/24")

	server.fail("/first")
	runRefresh(t)
	assertBlacklist(t, "every source failed", "192.0.2.1", "192.0.2.3", "192.0.2.4", "192.0.2.5", "198.51.100.0/24", "203.0.113.0/24")

	// An empty successful response is authoritative.
	server.serve("/second")
	runRefresh(t)
	assertBlacklist(t, "empty source", "192.0.2.1", "192.0.2.5")
}

func TestRefreshDropsEntriesOfRemovedSourcesPostgres(t *testing.T) {
	setupRefreshPostgres(t)
	server := newFeedServer(t)
	kept := server.serve("/kept", "192.0.2.1", "198.51.100.0/24")
	removed := server.serve("/removed", "192.0.2.1", "192.0.2.2", "203.0.113.0/24")
	useSources(t, kept, removed)
	runRefresh(t)
	assertBlacklist(t, "both sources", "192.0.2.1", "192.0.2.2", "198.51.100.0/24", "203.0.113.0/24")

	// The entries go even when the remaining source fails at the same time.
	server.fail("/kept")
	server.fail("/removed")
	useSources(t, kept)
	runRefresh(t)
	assertBlacklist(t, "removed source", "192.0.2.1", "198.51.100.0/24")

	// The website blacklist disables a source that is still configured.
	settings := config.GetConfig()
	settings.WebsiteBlacklist = []string{"127.0.0.1"}
	if err := config.SetConfig(settings); err != nil {
		t.Fatal(err)
	}
	if !config.IsWebsiteBlocked(kept) {
		t.Fatalf("source %s is not blocked", kept)
	}
	runRefresh(t)
	assertBlacklist(t, "blocked source")

	settings.WebsiteBlacklist = nil
	if err := config.SetConfig(settings); err != nil {
		t.Fatal(err)
	}
	server.serve("/kept", "192.0.2.1")
	runRefresh(t)
	assertBlacklist(t, "restored source", "192.0.2.1")
	useSources(t)
	runRefresh(t)
	assertBlacklist(t, "no sources")
}

func TestRefreshKeepsEntriesOfTruncatedSourcesPostgres(t *testing.T) {
	setupRefreshPostgres(t)
	server := newFeedServer(t)
	useSources(t, server.serve("/feed", "192.0.2.1", "192.0.2.2", "198.51.100.0/24"))
	runRefresh(t)

	server.serve("/feed", "192.0.2.1", strings.Repeat("#"+strings.Repeat("x", 1022)+"\n", maxResponseBytes>>10), "192.0.2.2")
	runRefresh(t)
	assertBlacklist(t, "response over the size limit", "192.0.2.1", "192.0.2.2", "198.51.100.0/24")

	server.serve("/feed", "192.0.2.1", strings.Repeat("x", 1<<20+1), "192.0.2.2")
	runRefresh(t)
	assertBlacklist(t, "line over the size limit", "192.0.2.1", "192.0.2.2", "198.51.100.0/24")
}

// blockManagedRouteDeletes makes PostgreSQL reject route removal until the
// returned function runs.
func blockManagedRouteDeletes(t *testing.T, db *gorm.DB) func() {
	t.Helper()
	for _, statement := range []string{
		`CREATE FUNCTION reject_managed_route_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'route removal blocked'; END $$`,
		`CREATE TRIGGER reject_managed_route_delete BEFORE DELETE ON user_proxies FOR EACH ROW EXECUTE FUNCTION reject_managed_route_delete()`,
	} {
		if err := db.Exec(statement).Error; err != nil {
			t.Fatal(err)
		}
	}
	return func() {
		t.Helper()
		if err := db.Exec(`DROP TRIGGER reject_managed_route_delete ON user_proxies`).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func TestRefreshRetriesFailedRouteRemovalPostgres(t *testing.T) {
	db := setupRefreshPostgres(t)
	workspace := createWorkspace(t, db)
	for _, address := range []string{"192.0.2.1", "192.0.2.9", "198.51.100.7"} {
		createManagedRoute(t, db, workspace.ID, address)
	}
	server := newFeedServer(t)
	useSources(t, server.serve("/feed", "192.0.2.1", "198.51.100.0/24"))

	unblock := blockManagedRouteDeletes(t, db)
	if _, err := Refresh(context.Background(), "test"); err == nil {
		t.Fatal("refresh reported success although route removal failed")
	}
	assertManagedAddresses(t, "failed removal", db, "192.0.2.1", "192.0.2.9", "198.51.100.7")

	unblock()
	outcome := runRefresh(t)
	assertManagedAddresses(t, "retried removal", db, "192.0.2.9")
	if outcome.RelationsRemoved != 2 || len(outcome.OrphanedProxies) != 2 {
		t.Fatalf("removed relations/orphans = %d/%d, want 2/2", outcome.RelationsRemoved, len(outcome.OrphanedProxies))
	}
}

// A restarted process, or another instance, starts with a cache that already
// holds the stored entries. Routes a previous removal left behind must still go.
func TestRefreshReconcilesRoutesOnEntriesThatAreNotNewPostgres(t *testing.T) {
	db := setupRefreshPostgres(t)
	workspace := createWorkspace(t, db)
	server := newFeedServer(t)
	useSources(t, server.serve("/feed", "192.0.2.1", "2001:db8:1::/48"))
	runRefresh(t)

	for _, address := range []string{"192.0.2.1", "192.0.2.9", "2001:db8:1::7"} {
		createManagedRoute(t, db, workspace.ID, address)
	}
	if err := LoadCache(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := Refresh(context.Background(), "startup"); err != nil {
		t.Fatal(err)
	}
	assertManagedAddresses(t, "startup", db, "192.0.2.9")
}

// PostgreSQL binds at most 65535 parameters per statement. Neither the number
// of listed addresses nor the number of routes on them may exceed it.
func TestRefreshRemovesRoutesBeyondTheParameterLimitPostgres(t *testing.T) {
	db := setupRefreshPostgres(t)
	workspace := createWorkspace(t, db)
	const count = 66_000
	for _, statement := range []string{
		fmt.Sprintf(`INSERT INTO proxies (host,ip_address,port,country,estimated_type,hash)
SELECT '198.51.100.7','198.51.100.7',8080,'','',decode(md5(n::text),'hex') FROM generate_series(1,%d) n`, count),
		fmt.Sprintf(`INSERT INTO user_proxies (workspace_id,proxy_id,state) SELECT %d,id,'active' FROM proxies`, workspace.ID),
		`ANALYZE`,
	} {
		if err := db.Exec(statement).Error; err != nil {
			t.Fatal(err)
		}
	}
	createManagedRoute(t, db, workspace.ID, "192.0.2.1")
	createManagedRoute(t, db, workspace.ID, "192.0.2.9")

	entries := []string{"192.0.2.1", "198.51.100.0/24"}
	for i := range count {
		entries = append(entries, fmt.Sprintf("10.%d.%d.%d", i>>16, i>>8&255, i&255))
	}
	server := newFeedServer(t)
	useSources(t, server.serve("/feed", entries...))
	outcome := runRefresh(t)
	assertManagedAddresses(t, "large blacklist", db, "192.0.2.9")
	if outcome.RelationsRemoved != count+1 {
		t.Fatalf("removed relations = %d, want %d", outcome.RelationsRemoved, count+1)
	}
}

// Other instances reload when a refresh announces itself. A route removal that
// keeps failing must not leave them filtering imports with the previous list.
func TestRefreshAnnouncesStoredListWhenRouteRemovalFailsPostgres(t *testing.T) {
	db := setupRefreshPostgres(t)
	workspace := createWorkspace(t, db)
	createManagedRoute(t, db, workspace.ID, "192.0.2.1")
	server := newFeedServer(t)
	useSources(t, server.serve("/feed", "192.0.2.1"))

	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	subscription := client.Subscribe(t.Context(), redisBlacklistChannel)
	t.Cleanup(func() { _ = subscription.Close() })
	if _, err := subscription.Receive(t.Context()); err != nil {
		t.Fatal(err)
	}
	globalRedisSync.mu.Lock()
	globalRedisSync.client, globalRedisSync.ctx = client, context.Background()
	globalRedisSync.mu.Unlock()
	t.Cleanup(func() {
		globalRedisSync.mu.Lock()
		globalRedisSync.client, globalRedisSync.ctx = nil, nil
		globalRedisSync.mu.Unlock()
	})

	blockManagedRouteDeletes(t, db)
	if _, err := Refresh(context.Background(), "test"); err == nil {
		t.Fatal("refresh reported success although route removal failed")
	}
	select {
	case <-subscription.Channel():
	case <-time.After(5 * time.Second):
		t.Fatal("the stored list was not announced")
	}
}

func TestFailedReplacementKeepsStoredBlacklistPostgres(t *testing.T) {
	db := setupRefreshPostgres(t)
	server := newFeedServer(t)
	useSources(t, server.serve("/feed", "192.0.2.1", "198.51.100.0/24"))
	runRefresh(t)

	for _, statement := range []string{
		`CREATE FUNCTION reject_blacklist_entry() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'entry rejected'; END $$`,
		`CREATE TRIGGER reject_blacklisted_ip BEFORE INSERT ON blacklisted_ips FOR EACH ROW WHEN (NEW.ip = '192.0.2.66') EXECUTE FUNCTION reject_blacklist_entry()`,
		`CREATE TRIGGER reject_blacklisted_range BEFORE INSERT ON blacklisted_ranges FOR EACH ROW WHEN (NEW.cidr = '203.0.113.0/24') EXECUTE FUNCTION reject_blacklist_entry()`,
	} {
		if err := db.Exec(statement).Error; err != nil {
			t.Fatal(err)
		}
	}
	for name, entries := range map[string][]string{
		"range insert fails":         {"192.0.2.2", "203.0.113.0/24"},
		"address insert fails":       {"192.0.2.66", "198.51.100.0/24"},
		"COPY and its fallback fail": {"192.0.2.2", "192.0.2.66"},
	} {
		server.serve("/feed", entries...)
		if _, err := Refresh(context.Background(), "test"); err == nil {
			t.Fatalf("%s: refresh reported success", name)
		}
		assertBlacklist(t, name, "192.0.2.1", "198.51.100.0/24")
	}
}

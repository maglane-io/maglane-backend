package geolite

import (
	"context"
	"testing"
	"time"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/support"
	testdb "maglane/internal/testkit/db"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

// setupGeoRefresh gives a test its own Redis, data directory and loaded
// GeoLite databases, with the scheduled refresh a day away.
func setupGeoRefresh(t *testing.T, db *gorm.DB) *miniredis.Miniredis {
	t.Helper()
	previousDB := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = previousDB })

	server := miniredis.RunT(t)
	t.Setenv("REDIS_MODE", "single")
	t.Setenv("REDIS_URL", "redis://"+server.Addr())
	t.Setenv("REDIS_PASSWORD", "")
	_ = support.CloseRedisClient()
	t.Cleanup(func() { _ = support.CloseRedisClient() })

	t.Chdir(t.TempDir())
	originalConfig := config.GetConfig()
	t.Cleanup(func() {
		if err := config.SetConfig(originalConfig); err != nil {
			t.Error(err)
		}
	})
	settings := originalConfig
	settings.Plugins.GeoLite = config.GeoLitePluginConfig{Enabled: true, APIKey: "test-key", AutoUpdate: true}
	settings.Runtime.ProxyGeoRefreshTimer = config.Timer{Days: 1}
	if err := config.SetConfig(settings); err != nil {
		t.Fatal(err)
	}

	geoLiteMu.RLock()
	originalCountry, originalASN := countryDB, asnDB
	geoLiteMu.RUnlock()
	t.Cleanup(func() {
		geoLiteMu.Lock()
		countryDB, asnDB = originalCountry, originalASN
		geoLiteMu.Unlock()
	})
	writeTestDatabases(t, ".", "Oldland")
	if err := ReloadGeoLiteFromDisk(); err != nil {
		t.Fatal(err)
	}
	return server
}

// runInBackground stops the routine before the test's other cleanups run.
func runInBackground(t *testing.T, routine func(context.Context)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		routine(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// subscribeAsInstance applies published GeoLite databases the way every
// backend with Redis distribution does.
func subscribeAsInstance(t *testing.T, server *miniredis.Miniredis) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		subscribeToGeoLiteUpdates(ctx, client)
	}()
	t.Cleanup(func() {
		// A blocked subscription read ends with its connection, not with ctx.
		cancel()
		server.Close()
		<-done
		_ = client.Close()
	})
	waitUntil(t, "the GeoLite update subscription", func() bool {
		return len(server.PubSubChannels(geoLiteRedisChannel)) == 1
	})
	return client
}

// publishFromAnotherInstance distributes new databases like a backend whose
// download finished. Backends before the source field sent the same payload.
func publishFromAnotherInstance(t *testing.T, client *redis.Client, country string) {
	t.Helper()
	ctx := context.Background()
	for name, data := range testDatabases(country) {
		if err := client.Set(ctx, geoLiteRedisKey(name), data, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Publish(ctx, geoLiteRedisChannel, `{"files":["GeoLite2-ASN.mmdb","GeoLite2-Country.mmdb"]}`).Err(); err != nil {
		t.Fatal(err)
	}
}

// downloadDatabases completes a GeoLite update in this process.
func downloadDatabases(t *testing.T, country string) {
	t.Helper()
	original := updateGeoLiteDatabases
	updateGeoLiteDatabases = func(context.Context) (bool, error) {
		writeTestDatabases(t, ".", country)
		return true, ReloadGeoLiteFromDisk()
	}
	defer func() { updateGeoLiteDatabases = original }()
	triggerGeoLiteUpdate(context.Background(), "scheduled", false)
}

// countPasses reports every refresh pass. A pass over an empty route table is
// one query.
func countPasses(t *testing.T, db *gorm.DB) <-chan struct{} {
	t.Helper()
	passes := make(chan struct{}, 16)
	if err := db.Callback().Query().After("gorm:query").Register("test:refresh_passes", func(tx *gorm.DB) {
		if tx.Statement.Table == "proxies" {
			passes <- struct{}{}
		}
	}); err != nil {
		t.Fatal(err)
	}
	return passes
}

func waitForPass(t *testing.T, passes <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-passes:
	case <-time.After(5 * time.Second):
		t.Fatalf("no geo refresh pass after %s", what)
	}
}

func expectNoPass(t *testing.T, passes <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-passes:
		t.Fatalf("unexpected geo refresh pass: %s", what)
	case <-time.After(300 * time.Millisecond):
	}
}

func waitUntil(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestGeoRefreshRunsAfterADownloadOnTheLeader(t *testing.T) {
	db := testdb.OpenSQLite(t)
	server := setupGeoRefresh(t, db)
	passes := countPasses(t, db)
	runInBackground(t, StartProxyGeoRefreshRoutine)
	waitForPass(t, passes, "startup")
	if !server.Exists(proxyGeoRefreshLockKey) {
		t.Fatal("the routine does not hold its lease between passes")
	}

	downloadDatabases(t, "Newland")
	waitForPass(t, passes, "the download")
	expectNoPass(t, passes, "one download needs one pass")
}

func TestGeoRefreshRunsOnTheLeaderAfterAnotherInstanceDownloads(t *testing.T) {
	db := testdb.OpenSQLite(t)
	server := setupGeoRefresh(t, db)
	passes := countPasses(t, db)
	client := subscribeAsInstance(t, server)
	runInBackground(t, StartProxyGeoRefreshRoutine)
	waitForPass(t, passes, "startup")

	// This process publishes its own download and receives the message again.
	// The download already requested a pass.
	if err := PublishGeoLiteDatabases(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	expectNoPass(t, passes, "this instance's own notification")

	publishFromAnotherInstance(t, client, "Newland")
	waitForPass(t, passes, "another instance's download")
	if country, _, _ := localLocation("192.0.2.80"); country != "Newland" {
		t.Fatalf("the pass ran with the %q database", country)
	}
}

func TestGeoRefreshLeavesPassesToTheLeader(t *testing.T) {
	db := testdb.OpenSQLite(t)
	server := setupGeoRefresh(t, db)
	passes := countPasses(t, db)
	if err := server.Set(proxyGeoRefreshLockKey, "another instance"); err != nil {
		t.Fatal(err)
	}
	runInBackground(t, StartProxyGeoRefreshRoutine)

	downloadDatabases(t, "Newland")
	expectNoPass(t, passes, "another instance holds the lease")

	server.Del(proxyGeoRefreshLockKey)
	waitForPass(t, passes, "taking over the lease")
	expectNoPass(t, passes, "the first pass as leader already covers the earlier download")
}

func TestGeoRefreshStoresLabelsFromANewDatabasePostgres(t *testing.T) {
	db := testdb.OpenPostgres(t)
	server := setupGeoRefresh(t, db)
	proxy := domain.Proxy{Port: 8080, Country: "N/A", EstimatedType: "N/A"}
	if err := proxy.SetIP("192.0.2.80"); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatal(err)
	}
	waitForCountry := func(want string) {
		t.Helper()
		waitUntil(t, "stored country "+want, func() bool {
			var country string
			if err := db.Model(&domain.Proxy{}).Where("id = ?", proxy.ID).Pluck("country", &country).Error; err != nil {
				t.Fatal(err)
			}
			return country == want
		})
	}
	client := subscribeAsInstance(t, server)
	runInBackground(t, StartProxyGeoRefreshRoutine)
	waitForCountry("Oldland")

	downloadDatabases(t, "Newland")
	waitForCountry("Newland")

	publishFromAnotherInstance(t, client, "Farland")
	waitForCountry("Farland")
}

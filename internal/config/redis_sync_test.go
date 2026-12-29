package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const legacySettings = `{"checker":{"checker_timer":{"hours":5}},"scraper":{"scraper_timer":{"hours":10}}}`

// redisCommandHook intercepts the commands this package sends to read and
// change the shared configuration.
type redisCommandHook func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error

func (h redisCommandHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h redisCommandHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h redisCommandHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "get", "set", "publish", "eval", "evalsha":
			return h(ctx, cmd, next)
		}
		return next(ctx, cmd)
	}
}

func sharedConfigServer(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	withTempSettingsWorkingDir(t)
	resetConfigAfterTest(t)
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	t.Cleanup(func() {
		disconnectRedisSync()
		_ = client.Close()
		// Closing the server ends the subscribers' blocking reads. A late one
		// would apply this test's last update during the next test.
		server.Close()
		waitForConfigSubscribers(t)
	})
	return server, client
}

func waitForConfigSubscribers(t *testing.T) {
	t.Helper()
	stacks := make([]byte, 1<<20)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if !strings.Contains(string(stacks[:runtime.Stack(stacks, true)]), "subscribeToConfigUpdates") {
			return
		}
	}
	t.Error("configuration subscriber did not stop")
}

// disconnectRedisSync puts the process back in the state before
// EnableRedisSynchronization, as after a restart.
func disconnectRedisSync() {
	globalRedisSync.mu.Lock()
	if globalRedisSync.cancel != nil {
		globalRedisSync.cancel()
	}
	globalRedisSync.client, globalRedisSync.ctx, globalRedisSync.cancel = nil, nil, nil
	globalRedisSync.mu.Unlock()
}

func configWithTimeout(timeout uint32) Config {
	cfg := Config{}
	cfg.Checker.Timeout = timeout
	return cfg
}

func storeSharedConfig(t *testing.T, server *miniredis.Miniredis, cfg Config) {
	t.Helper()
	payload, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Set(redisConfigKey, string(payload)); err != nil {
		t.Fatal(err)
	}
}

func sharedConfigValue(t *testing.T, server *miniredis.Miniredis) Config {
	t.Helper()
	raw, err := server.Get(redisConfigKey)
	if err != nil {
		t.Fatalf("read shared configuration: %v", err)
	}
	return parseTestConfig(t, []byte(raw))
}

func settingsFileValue(t *testing.T) Config {
	t.Helper()
	raw, err := os.ReadFile(settingsFilePath)
	if err != nil {
		t.Fatalf("read settings file: %v", err)
	}
	return parseTestConfig(t, raw)
}

func parseTestConfig(t *testing.T, raw []byte) Config {
	t.Helper()
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func writeSettingsFile(t *testing.T, content string) {
	t.Helper()
	if err := ensureSettingsStoragePermissions(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settingsFilePath, []byte(content), settingsFileMode); err != nil {
		t.Fatal(err)
	}
}

func TestFailedSharedReadAtStartupKeepsSharedConfiguration(t *testing.T) {
	server, client := sharedConfigServer(t)
	storeSharedConfig(t, server, configWithTimeout(66))
	if err := SetConfig(configWithTimeout(55)); err != nil {
		t.Fatal(err)
	}
	var failGet atomic.Bool
	failGet.Store(true)
	client.AddHook(redisCommandHook(func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
		if cmd.Name() == "get" && failGet.Load() {
			cmd.SetErr(errors.New("connection reset"))
			return cmd.Err()
		}
		return next(ctx, cmd)
	}))

	EnableRedisSynchronization(context.Background(), client)
	if got := sharedConfigValue(t, server).Checker.Timeout; got != 66 {
		t.Fatalf("a failed read replaced the shared timeout 66 with %d", got)
	}

	// The next attempt adopts the shared settings.
	failGet.Store(false)
	EnableRedisSynchronization(context.Background(), client)
	if got := GetConfig().Checker.Timeout; got != 66 {
		t.Fatalf("timeout after recovery = %d, want the shared 66", got)
	}
	if got := sharedConfigValue(t, server).Checker.Timeout; got != 66 {
		t.Fatalf("shared timeout after recovery = %d, want 66", got)
	}
}

func TestStartupSeedsMissingSharedConfiguration(t *testing.T) {
	server, client := sharedConfigServer(t)
	if err := SetConfig(configWithTimeout(55)); err != nil {
		t.Fatal(err)
	}
	EnableRedisSynchronization(context.Background(), client)
	if got := sharedConfigValue(t, server).Checker.Timeout; got != 55 {
		t.Fatalf("seeded timeout = %d, want the local 55", got)
	}
}

func TestConcurrentStartupSeedKeepsTheFirstConfiguration(t *testing.T) {
	server, client := sharedConfigServer(t)
	if err := SetConfig(configWithTimeout(55)); err != nil {
		t.Fatal(err)
	}
	var seeded atomic.Bool
	client.AddHook(redisCommandHook(func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
		err := next(ctx, cmd)
		// Another instance starts between this instance's read and its seed.
		if cmd.Name() == "get" && seeded.CompareAndSwap(false, true) {
			storeSharedConfig(t, server, configWithTimeout(66))
		}
		return err
	}))

	EnableRedisSynchronization(context.Background(), client)
	if got := sharedConfigValue(t, server).Checker.Timeout; got != 66 {
		t.Fatalf("the second start replaced the seeded timeout 66 with %d", got)
	}
	if got := GetConfig().Checker.Timeout; got != 66 {
		t.Fatalf("the second start kept its own timeout %d, want the seeded 66", got)
	}
}

// Every single Redis failure during a save must leave Redis, the settings file
// and the process in agreement with what SetConfig reported.
func TestSaveOutcomeMatchesSharedConfigurationOnEveryRedisFailure(t *testing.T) {
	for _, lostReply := range []bool{false, true} {
		for failAt := int32(1); ; failAt++ {
			var fired atomic.Bool
			t.Run(fmt.Sprintf("lost_reply=%t/command=%d", lostReply, failAt), func(t *testing.T) {
				server, client := sharedConfigServer(t)
				writeSettingsFile(t, `{}`)
				storeSharedConfig(t, server, configWithTimeout(55))
				EnableRedisSynchronization(context.Background(), client)

				var commands atomic.Int32
				client.AddHook(redisCommandHook(func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
					if commands.Add(1) != failAt {
						return next(ctx, cmd)
					}
					fired.Store(true)
					if lostReply {
						_ = next(ctx, cmd)
					}
					cmd.SetErr(errors.New("connection reset"))
					return cmd.Err()
				}))

				want := uint32(66)
				err := SetConfig(configWithTimeout(66))
				if err != nil {
					want = 55
				}
				if got := sharedConfigValue(t, server).Checker.Timeout; got != want {
					t.Errorf("SetConfig returned %v, but the shared timeout is %d, want %d", err, got, want)
				}
				if got := GetConfig().Checker.Timeout; got != want {
					t.Errorf("SetConfig returned %v, but the active timeout is %d, want %d", err, got, want)
				}
				if got := settingsFileValue(t).Checker.Timeout; got != want {
					t.Errorf("SetConfig returned %v, but the file's timeout is %d, want %d", err, got, want)
				}
			})
			if !fired.Load() {
				break
			}
		}
	}
}

// A directory in place of settings.json lets the file be staged but not
// renamed into place.
func blockSettingsFileRename(t *testing.T) {
	t.Helper()
	if err := os.RemoveAll(settingsFilePath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(settingsFilePath+"/blocked", settingsDirectoryMode); err != nil {
		t.Fatal(err)
	}
}

func TestSaveSucceedsOnceSharedEvenIfTheLocalFileCannotBeReplaced(t *testing.T) {
	server, client := sharedConfigServer(t)
	storeSharedConfig(t, server, configWithTimeout(55))
	EnableRedisSynchronization(context.Background(), client)
	blockSettingsFileRename(t)

	if err := SetConfig(configWithTimeout(66)); err != nil {
		t.Fatalf("SetConfig failed after peers received the update: %v", err)
	}
	if shared, active := sharedConfigValue(t, server).Checker.Timeout, GetConfig().Checker.Timeout; shared != 66 || active != 66 {
		t.Fatalf("timeouts: shared=%d active=%d, want 66 in both", shared, active)
	}
}

func TestSaveWithoutRedisFailsWhenTheLocalFileCannotBeReplaced(t *testing.T) {
	withTempSettingsWorkingDir(t)
	resetConfigAfterTest(t)
	if err := SetConfig(configWithTimeout(55)); err != nil {
		t.Fatal(err)
	}
	blockSettingsFileRename(t)
	if err := SetConfig(configWithTimeout(66)); err == nil {
		t.Fatal("SetConfig succeeded without storing the settings anywhere")
	}
	if got := GetConfig().Checker.Timeout; got != 55 {
		t.Fatalf("rejected save changed the active timeout to %d", got)
	}
}

var statusUpdates = map[string]struct {
	update func(func(*Config)) error
	set    func(*Config)
	stored func(Config) bool
}{
	"geolite": {
		update: UpdateGeoLiteConfig,
		set:    func(cfg *Config) { cfg.Plugins.GeoLite.LastUpdatedAt = "2026-01-02T03:04:05Z" },
		stored: func(cfg Config) bool { return cfg.Plugins.GeoLite.LastUpdatedAt == "2026-01-02T03:04:05Z" },
	},
	"abuseipdb": {
		update: UpdateAbuseIPDBStatus,
		set:    func(cfg *Config) { cfg.Plugins.AbuseIPDB.DailyRemaining = 7 },
		stored: func(cfg Config) bool { return cfg.Plugins.AbuseIPDB.DailyRemaining == 7 },
	},
}

func TestStatusUpdateKeepsConcurrentAdminSave(t *testing.T) {
	for name, status := range statusUpdates {
		t.Run(name, func(t *testing.T) {
			withTempSettingsWorkingDir(t)
			resetConfigAfterTest(t)
			if err := SetConfig(configWithTimeout(55)); err != nil {
				t.Fatal(err)
			}
			saved := make(chan error, 1)
			err := status.update(func(cfg *Config) {
				status.set(cfg)
				// The admin saves while the status update is being prepared.
				finished := make(chan struct{})
				go func() {
					saved <- SetConfig(configWithTimeout(66))
					close(finished)
				}()
				select {
				case <-finished:
				case <-time.After(200 * time.Millisecond):
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := <-saved; err != nil {
				t.Fatal(err)
			}
			if got := GetConfig().Checker.Timeout; got != 66 {
				t.Fatalf("status update restored timeout %d after the admin saved 66", got)
			}
			if got := settingsFileValue(t).Checker.Timeout; got != 66 {
				t.Fatalf("status update restored timeout %d in the file after the admin saved 66", got)
			}
		})
	}
}

// The admin saves through another instance. This instance has not received the
// update yet, or the save lands while the status update is being committed.
func TestStatusUpdateKeepsAdminSaveFromAnotherInstance(t *testing.T) {
	for name, status := range statusUpdates {
		for _, during := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/during_commit=%t", name, during), func(t *testing.T) {
				server, client := sharedConfigServer(t)
				storeSharedConfig(t, server, configWithTimeout(55))
				EnableRedisSynchronization(context.Background(), client)
				if during {
					var saved atomic.Bool
					client.AddHook(redisCommandHook(func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
						if cmd.Name() != "get" && saved.CompareAndSwap(false, true) {
							storeSharedConfig(t, server, configWithTimeout(66))
						}
						return next(ctx, cmd)
					}))
				} else {
					storeSharedConfig(t, server, configWithTimeout(66))
				}

				if err := status.update(status.set); err != nil {
					t.Fatal(err)
				}
				shared := sharedConfigValue(t, server)
				if shared.Checker.Timeout != 66 || !status.stored(shared) {
					t.Fatalf("shared timeout=%d status stored=%t, want the admin's 66 and the status", shared.Checker.Timeout, status.stored(shared))
				}
				if active := GetConfig(); active.Checker.Timeout != 66 || !status.stored(active) {
					t.Fatalf("active timeout=%d status stored=%t, want the admin's 66 and the status", active.Checker.Timeout, status.stored(active))
				}
			})
		}
	}
}

func TestSharedLegacyTimersAwaitConversion(t *testing.T) {
	server, client := sharedConfigServer(t)
	if err := ReadSettings(); err != nil {
		t.Fatal(err)
	}
	if err := server.Set(redisConfigKey, legacySettings); err != nil {
		t.Fatal(err)
	}
	EnableRedisSynchronization(context.Background(), client)
	requirePendingTimers(t, "the shared configuration holds legacy timers")
}

func TestStaleFileTimersYieldToCurrentSharedConfiguration(t *testing.T) {
	server, client := sharedConfigServer(t)
	writeSettingsFile(t, legacySettings)
	if err := ReadSettings(); err != nil {
		t.Fatal(err)
	}
	current := configWithTimeout(66)
	current.Checker.MonthlyChecksPerWorkspace, current.Scraper.MonthlyScrapesPerWorkspace = 42, 7
	storeSharedConfig(t, server, current)
	EnableRedisSynchronization(context.Background(), client)
	if pending := PendingLegacyCadence(); pending != nil {
		t.Fatalf("timers of a stale settings file survived the shared configuration: %+v", pending)
	}
}

// The process stops before the conversion commits. Seeding Redis and saving
// settings must not have dropped the timers.
func TestUnconvertedTimersSurviveSavesAndRestarts(t *testing.T) {
	_, client := sharedConfigServer(t)
	writeSettingsFile(t, legacySettings)
	if err := ReadSettings(); err != nil {
		t.Fatal(err)
	}
	EnableRedisSynchronization(context.Background(), client)
	requirePendingTimers(t, "after seeding Redis")

	disconnectRedisSync()
	if err := ReadSettings(); err != nil {
		t.Fatal(err)
	}
	EnableRedisSynchronization(context.Background(), client)
	requirePendingTimers(t, "after a restart")

	if err := UpdateGeoLiteConfig(func(cfg *Config) { cfg.Plugins.GeoLite.LastUpdatedAt = "now" }); err != nil {
		t.Fatal(err)
	}
	requirePendingTimers(t, "after a status update")
	if err := SetConfig(configWithTimeout(66)); err != nil {
		t.Fatal(err)
	}
	requirePendingTimers(t, "after an admin save")

	disconnectRedisSync()
	if err := ReadSettings(); err != nil {
		t.Fatal(err)
	}
	requirePendingTimers(t, "in the settings file after a restart")
	EnableRedisSynchronization(context.Background(), client)
	requirePendingTimers(t, "in the shared configuration after a restart")
}

func requirePendingTimers(t *testing.T, when string) {
	t.Helper()
	pending := PendingLegacyCadence()
	if pending == nil || pending.CheckerTimer == nil || pending.ScraperTimer == nil {
		t.Fatalf("%s: legacy timers are not pending: %+v", when, pending)
	}
	if pending.CheckerTimer.Hours != 5 || pending.ScraperTimer.Hours != 10 {
		t.Fatalf("%s: pending timers = %+v / %+v, want 5h / 10h", when, *pending.CheckerTimer, *pending.ScraperTimer)
	}
}

func TestCommittedConversionEndsThePendingTimersEverywhere(t *testing.T) {
	server, client := sharedConfigServer(t)
	writeSettingsFile(t, legacySettings)
	if err := ReadSettings(); err != nil {
		t.Fatal(err)
	}
	if err := EnableRedisSynchronization(context.Background(), client); err != nil {
		t.Fatal(err)
	}
	unlimited := func(cfg *Config) { cfg.Checker.UnlimitedMonthlyChecks = true }
	if err := CommitLegacyCadence(unlimited); err != nil {
		t.Fatal(err)
	}
	for place, cfg := range map[string]Config{"redis": sharedConfigValue(t, server), "file": settingsFileValue(t), "process": GetConfig()} {
		if cfg.LegacyCadence != nil || !cfg.Checker.UnlimitedMonthlyChecks {
			t.Errorf("%s: pending=%+v unlimited=%t after the conversion", place, cfg.LegacyCadence, cfg.Checker.UnlimitedMonthlyChecks)
		}
	}

	// Another instance converted first and an admin then set a limit. A late
	// conversion here must not remove that limit.
	limited := GetConfig()
	limited.Checker.UnlimitedMonthlyChecks = false
	storeSharedConfig(t, server, limited)
	if err := CommitLegacyCadence(unlimited); err != nil {
		t.Fatal(err)
	}
	if sharedConfigValue(t, server).Checker.UnlimitedMonthlyChecks {
		t.Error("a repeated conversion replaced the limit set after the first one")
	}
}

// A shared configuration this release cannot read may belong to a newer one.
// Background status writes leave it alone; an admin save replaces it.
func TestOnlyAdminSaveReplacesUnreadableSharedConfiguration(t *testing.T) {
	server, client := sharedConfigServer(t)
	const unreadable = `{"checker":{"timeout":"soon"}}`
	if err := server.Set(redisConfigKey, unreadable); err != nil {
		t.Fatal(err)
	}
	if err := EnableRedisSynchronization(context.Background(), client); err != nil {
		t.Fatal(err)
	}
	if err := UpdateAbuseIPDBStatus(statusUpdates["abuseipdb"].set); err == nil {
		t.Error("a status update was accepted on top of an unreadable configuration")
	}
	if raw, _ := server.Get(redisConfigKey); raw != unreadable {
		t.Errorf("unreadable configuration was replaced: %s", raw)
	}
	if err := SetConfig(configWithTimeout(66)); err != nil {
		t.Fatal(err)
	}
	if got := sharedConfigValue(t, server).Checker.Timeout; got != 66 {
		t.Errorf("shared timeout after the admin save = %d, want 66", got)
	}
}

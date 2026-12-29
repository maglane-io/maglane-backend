package config

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// A Redis user without access to the update channel can store the shared
// configuration but not announce it. The save has taken effect, so it must not
// be reported as failed. miniredis has no channel permissions.
func TestSaveSucceedsWhenRedisRefusesTheAnnouncement(t *testing.T) {
	redisURL := os.Getenv("MAGLANE_TEST_REDIS_URL")
	if redisURL == "" {
		t.Skip("MAGLANE_TEST_REDIS_URL is not set")
	}
	withTempSettingsWorkingDir(t)
	resetConfigAfterTest(t)
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	options.DB = 10
	ctx := context.Background()
	admin := redis.NewClient(options)
	defer admin.Close()
	if size, err := admin.DBSize(ctx).Result(); err != nil || size != 0 {
		t.Fatalf("test requires empty Redis DB %d: %d %v", options.DB, size, err)
	}
	defer admin.FlushDB(ctx)

	user := fmt.Sprintf("config-test-%d", time.Now().UnixNano())
	if err := admin.Do(ctx, "ACL", "SETUSER", user, "on", ">secret", "~*", "+@all", "resetchannels").Err(); err != nil {
		t.Fatal(err)
	}
	defer admin.Do(ctx, "ACL", "DELUSER", user)
	restricted := *options
	restricted.Username, restricted.Password = user, "secret"
	client := redis.NewClient(&restricted)
	defer client.Close()
	defer disconnectRedisSync()

	payload, err := json.Marshal(configWithTimeout(55))
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Set(ctx, redisConfigKey, payload, 0).Err(); err != nil {
		t.Fatal(err)
	}
	EnableRedisSynchronization(ctx, client)
	if err := client.Publish(ctx, redisConfigChannel, "").Err(); err == nil {
		t.Fatal("the restricted user can publish; the test proves nothing")
	}

	if err := SetConfig(configWithTimeout(66)); err != nil {
		t.Fatalf("SetConfig failed although Redis stored the settings: %v", err)
	}
	stored, err := admin.Get(ctx, redisConfigKey).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if shared, active := parseTestConfig(t, stored).Checker.Timeout, GetConfig().Checker.Timeout; shared != 66 || active != 66 {
		t.Fatalf("timeouts: shared=%d active=%d, want 66 in both", shared, active)
	}
}

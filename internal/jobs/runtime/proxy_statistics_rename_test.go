package runtime

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"maglane/internal/domain"
	"maglane/internal/support"
)

func TestStatisticsNamespaceMigrationReplaysCommittedPendingWithoutDuplicate(t *testing.T) {
	raw := os.Getenv("MAGLANE_TEST_REDIS_URL")
	if raw == "" || os.Getenv("MAGLANE_TEST_POSTGRES_DSN") == "" {
		t.Skip("namespace replay requires disposable PostgreSQL and Redis")
	}
	address, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	address.Path = "/11"
	t.Setenv("MAGLANE_TEST_REDIS_URL", address.String())
	t.Setenv("REDIS_URL", address.String())
	t.Setenv("REDIS_MODE", "single")
	t.Setenv("PROXY_STATISTICS_REDIS_STREAM_KEY", "")
	t.Setenv("PROXY_STATISTICS_REDIS_STREAM_GROUP", "")
	if err := support.CloseRedisClient(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = support.CloseRedisClient() })
	db, client, _ := statisticsRecoveryFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if n, err := client.DBSize(ctx).Result(); err != nil || n != 0 {
		t.Fatalf("namespace replay requires empty test Redis DB 11, size=%d: %v", n, err)
	}
	t.Cleanup(func() {
		if err := client.FlushDB(context.Background()).Err(); err != nil {
			t.Errorf("clean namespace replay fixture: %v", err)
		}
	})
	const legacyStream = "magpie:proxy_statistics:stream"
	legacy := proxyStatisticStreamConfig{streamKey: legacyStream, groupName: "magpie:proxy_statistics:consumers"}

	if err := db.AutoMigrate(&domain.WorkspaceUsagePeriod{}); err != nil {
		t.Fatal(err)
	}
	seedPendingStatistic(t, client, legacy, 2, domain.ProxyStatistic{
		ProxyID: 1, ProtocolID: 1, JudgeID: 1, Alive: true, CreatedAt: time.Now().UTC(),
		WorkspaceIDs:  []uint{1},
		CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: 1, ConfigKey: "current", Alive: true}},
	})
	pending, err := client.XRange(ctx, legacy.streamKey, "-", "+").Result()
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending fixture: %v %v", pending, err)
	}
	var buffer []domain.ProxyStatistic
	var ids []string
	appendStreamMessagesToBuffer(ctx, pending[:1], &buffer, &ids, client, legacy)
	// Simulate a crash after a durable commit and before XACK.
	if !flushProxyStatisticsContext(ctx, &buffer) {
		t.Fatal("could not commit pre-rename result")
	}
	if err := client.XAdd(ctx, &redis.XAddArgs{Stream: legacy.streamKey, Values: pending[0].Values}).Err(); err != nil {
		t.Fatal(err)
	}

	migrated, err := support.GetRedisClientContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg := resolveProxyStatisticStreamConfig()
	ids = nil
	claimed, _, err := claimStaleProxyStatisticStreamMessages(ctx, migrated, cfg, "renamed-worker", "0-0")
	if err != nil || len(claimed) != 2 {
		t.Fatalf("could not reclaim migrated pending results: %v %v", claimed, err)
	}
	appendStreamMessagesToBuffer(ctx, claimed, &buffer, &ids, migrated, cfg)
	unread, err := migrated.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: cfg.groupName, Consumer: "renamed-worker", Streams: []string{cfg.streamKey, ">"}, Block: -1,
	}).Result()
	if err != nil || len(unread) != 1 || len(unread[0].Messages) != 1 {
		t.Fatalf("could not read migrated unread result: %v %v", unread, err)
	}
	appendStreamMessagesToBuffer(ctx, unread[0].Messages, &buffer, &ids, migrated, cfg)
	if !flushStreamStatisticsBuffer(ctx, &buffer, &ids, migrated, cfg) {
		t.Fatal("could not persist and acknowledge migrated results")
	}

	var rows int64
	if err := db.Model(&domain.ProxyStatistic{}).Count(&rows).Error; err != nil || rows != 3 {
		t.Fatalf("persisted %d statistics, want 3: %v", rows, err)
	}
	if err := db.Model(&domain.ProxyStatisticEvent{}).Where("stream = ?", legacyStream).Count(&rows).Error; err != nil || rows != 3 {
		t.Fatalf("persisted %d event identities, want 3 under the legacy identity: %v", rows, err)
	}
	var usage domain.WorkspaceUsagePeriod
	if err := db.Where("workspace_id = ?", 1).First(&usage).Error; err != nil || usage.CheckAttempts != 3 {
		t.Fatalf("counted %d attempts, want 3: %v", usage.CheckAttempts, err)
	}
	if n, err := migrated.XLen(ctx, cfg.streamKey).Result(); err != nil || n != 0 {
		t.Fatalf("%d results remain in the stream after acknowledgement: %v", n, err)
	}
}

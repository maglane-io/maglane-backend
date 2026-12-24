package proxyqueue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"maglane/internal/checkpace"
	"maglane/internal/domain"
	"maglane/internal/security"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestQueueKeyForMember_DeterministicShard(t *testing.T) {
	q := &RedisProxyQueue{
		queueShardKeys: buildQueueShardKeys(8),
	}

	member := "member-a"
	key1 := q.queueKeyForMember(member)
	key2 := q.queueKeyForMember(member)
	if key1 != key2 {
		t.Fatalf("expected deterministic shard key, got %q and %q", key1, key2)
	}
	if key1 == legacyQueueKey {
		t.Fatalf("expected sharded key, got legacy queue key %q", key1)
	}
}

func TestDequeueWaitDuration(t *testing.T) {
	nowMs := int64(10_000)

	if got := dequeueWaitDuration(-1, nowMs); got != idleQueueSleep {
		t.Fatalf("expected idle sleep %s, got %s", idleQueueSleep, got)
	}

	if got := dequeueWaitDuration(nowMs, nowMs); got != minDequeueSleep {
		t.Fatalf("expected min sleep %s, got %s", minDequeueSleep, got)
	}

	if got := dequeueWaitDuration(nowMs+10_000, nowMs); got != maxDequeueSleep {
		t.Fatalf("expected max sleep %s, got %s", maxDequeueSleep, got)
	}
}

func TestParseProxyPopResult(t *testing.T) {
	found, err := parseProxyPopResult([]interface{}{int64(1), "member", "payload", int64(1234), "proxy_queue:2"})
	if err != nil {
		t.Fatalf("unexpected parse error for found result: %v", err)
	}
	if !found.Found || found.Member != "member" || found.ProxyJSON != "payload" || found.ScoreMs != 1234 || found.QueueKey != "proxy_queue:2" {
		t.Fatalf("unexpected found parse result: %#v", found)
	}

	empty, err := parseProxyPopResult([]interface{}{int64(0), "", "", int64(5555), int64(-1)})
	if err != nil {
		t.Fatalf("unexpected parse error for empty result: %v", err)
	}
	if empty.Found || empty.NextReadyMs != 5555 {
		t.Fatalf("unexpected empty parse result: %#v", empty)
	}
}

func TestMigrateDequeuedProxyMember_RekeysAndWritesCurrentPayload(t *testing.T) {
	configureProxyQueueEncryption(t)

	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run failed: %v", err)
	}
	defer redisServer.Close()

	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	defer client.Close()

	queue := NewRedisProxyQueue(client, nil)
	ctx := context.Background()
	oldMember := "legacy-route-hash"
	oldPayload := `{"ID":12,"IP":"192.0.2.10","Port":8080,"Username":"CaseUser","Password":"CaseSecret","Hash":"bGVnYWN5LXJvdXRlLWhhc2g=","UserIDs":[5]}`
	if err := client.Set(ctx, proxyKeyPrefix+oldMember, oldPayload, 0).Err(); err != nil {
		t.Fatalf("seed legacy payload: %v", err)
	}
	if err := client.ZAdd(ctx, legacyQueueKey, redis.Z{Score: 1000, Member: oldMember}).Err(); err != nil {
		t.Fatalf("seed legacy queue member: %v", err)
	}
	if err := queue.refreshQueueHeads(); err != nil {
		t.Fatalf("refresh queue heads: %v", err)
	}

	popContext, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	proxy, _, err := queue.GetNextProxyContext(popContext)
	if err != nil {
		t.Fatalf("pop and migrate legacy proxy: %v", err)
	}
	newMember := string(proxy.Hash)
	if proxy.Username != "CaseUser" || proxy.Password != "CaseSecret" {
		t.Fatalf("migrated credentials = %q:%q", proxy.Username, proxy.Password)
	}

	if client.Exists(ctx, proxyKeyPrefix+oldMember).Val() != 0 {
		t.Fatal("legacy proxy payload key still exists")
	}
	if _, err := client.ZScore(ctx, legacyQueueKey, oldMember).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("legacy sorted-set member still exists: %v", err)
	}
	newPayload, err := client.Get(ctx, proxyKeyPrefix+newMember).Result()
	if err != nil {
		t.Fatalf("load migrated payload: %v", err)
	}
	if !strings.Contains(newPayload, `"Username":"CaseUser"`) || !strings.Contains(newPayload, `"Password":"CaseSecret"`) {
		t.Fatalf("migrated payload does not contain plaintext credentials: %s", newPayload)
	}
	if _, err := client.ZScore(ctx, queue.queueKeyForMember(newMember), newMember).Result(); err != nil {
		t.Fatalf("new sorted-set member missing: %v", err)
	}
}

func TestNewQueuedProxy_DefaultStoresPlaintextCredentialsWorkspaceIDsAndHash(t *testing.T) {
	configureProxyQueueEncryption(t)

	proxy := domain.Proxy{
		ID:       12,
		IP:       "192.0.2.10",
		Port:     8080,
		Username: "u",
		Password: "p",
		Hash:     []byte("hash"),
		Workspaces: []domain.Workspace{
			{ID: 5, Timeout: 1000, Retries: 2},
			{ID: 9, Timeout: 2500, Retries: 5},
			{ID: 5, Timeout: 9999, Retries: 9},
		},
	}

	queued, err := newQueuedProxy(proxy)
	if err != nil {
		t.Fatalf("new queued proxy: %v", err)
	}
	if len(queued.WorkspaceIDs) != 2 || queued.WorkspaceIDs[0] != 5 || queued.WorkspaceIDs[1] != 9 {
		t.Fatalf("unexpected queued workspace IDs: %#v", queued.WorkspaceIDs)
	}
	if len(queued.Users) != 0 {
		t.Fatalf("expected no legacy user payload, got %#v", queued.Users)
	}
	if queued.Version != queuedProxyVersion {
		t.Fatalf("payload version = %d, want %d", queued.Version, queuedProxyVersion)
	}
	if !bytes.Equal(queued.Hash, proxy.Hash) {
		t.Fatalf("queued hash = %q, want %q", queued.Hash, proxy.Hash)
	}

	raw, err := json.Marshal(queued)
	if err != nil {
		t.Fatalf("marshal queued proxy: %v", err)
	}
	payload := string(raw)
	if !strings.Contains(payload, "\"WorkspaceIDs\":[5,9]") {
		t.Fatalf("expected compact WorkspaceIDs payload, got %s", payload)
	}
	if strings.Contains(payload, "\"Users\"") {
		t.Fatalf("expected Users field to be omitted in new payload, got %s", payload)
	}
	if !strings.Contains(payload, "\"Username\":\"u\"") || !strings.Contains(payload, "\"Password\":\"p\"") {
		t.Fatalf("queued payload does not contain plaintext credentials: %s", payload)
	}
	if queued.UsernameEncrypted != "" || queued.PasswordEncrypted != "" {
		t.Fatal("default queue payload unexpectedly encrypted credentials")
	}
}

func TestAddToQueue_SkipsRouteWithoutActiveWorkspace(t *testing.T) {
	configureProxyQueueEncryption(t)

	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run failed: %v", err)
	}
	defer redisServer.Close()

	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	defer client.Close()

	queue := NewRedisProxyQueue(client, nil)
	pausedOnly := domain.Proxy{
		ID:   31,
		IP:   "192.0.2.31",
		Port: 8031,
		Hash: []byte("paused-only-route"),
	}
	active := domain.Proxy{
		ID:         32,
		IP:         "192.0.2.32",
		Port:       8032,
		Hash:       []byte("active-route"),
		Workspaces: []domain.Workspace{{ID: 7}},
	}

	if err := queue.AddToQueue([]domain.Proxy{pausedOnly, active}); err != nil {
		t.Fatalf("add routes to queue: %v", err)
	}

	ctx := context.Background()
	if client.Exists(ctx, proxyKeyPrefix+string(pausedOnly.Hash)).Val() != 0 {
		t.Fatal("paused-only route payload was written")
	}
	if client.Exists(ctx, proxyKeyPrefix+string(active.Hash)).Val() != 1 {
		t.Fatal("active route payload was not written")
	}
}

func TestNewQueuedProxy_OptionalEncryptionStoresCiphertextOnce(t *testing.T) {
	configureProxyQueueEncryption(t)
	t.Setenv(envEncryptQueueCredentials, "true")

	proxy := domain.Proxy{
		ID:       12,
		IP:       "192.0.2.10",
		Port:     8080,
		Username: "u",
		Password: "p",
		Hash:     []byte("hash"),
	}
	queued, err := newQueuedProxy(proxy)
	if err != nil {
		t.Fatalf("new queued proxy: %v", err)
	}
	if queued.Username != "" || queued.Password != "" {
		t.Fatal("encrypted queue payload retained plaintext credentials")
	}
	if !security.IsProxySecretEncrypted(queued.UsernameEncrypted) || !security.IsProxySecretEncrypted(queued.PasswordEncrypted) {
		t.Fatal("optional queue encryption did not encrypt credentials")
	}
	if !bytes.Equal(queued.Hash, proxy.Hash) {
		t.Fatal("optional encryption payload did not retain the route hash")
	}
}

func TestQueuedProxyToDomainProxy_CurrentPlaintextPayloadReusesHashWithoutEncryptionKey(t *testing.T) {
	t.Setenv(envEncryptQueueCredentials, "false")
	t.Setenv("PROXY_ENCRYPTION_KEY", "")
	security.ResetProxyCipherForTests()
	t.Cleanup(security.ResetProxyCipherForTests)

	payload := queuedProxy{
		Version:      queuedProxyVersion,
		ID:           7,
		IP:           "gateway.provider.example",
		Port:         8080,
		Username:     "user",
		Password:     "pass",
		Hash:         []byte("already-calculated-route-hash"),
		WorkspaceIDs: []uint{4},
	}
	proxy, err := payload.toDomainProxy()
	if err != nil {
		t.Fatalf("decode current plaintext payload: %v", err)
	}
	if !bytes.Equal(proxy.Hash, payload.Hash) {
		t.Fatalf("decoded hash = %q, want stored hash %q", proxy.Hash, payload.Hash)
	}
	if proxy.Username != "user" || proxy.Password != "pass" {
		t.Fatalf("decoded credentials = %q:%q", proxy.Username, proxy.Password)
	}
	if proxy.GetHost() != "gateway.provider.example" {
		t.Fatalf("decoded route host = %q", proxy.GetHost())
	}
	if payload.needsRewrite() {
		t.Fatal("current plaintext payload unexpectedly requires a rewrite")
	}
}

func TestGetNextProxy_RewritesEncryptedV1PayloadOnceWithoutRekeying(t *testing.T) {
	configureProxyQueueEncryption(t)

	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run failed: %v", err)
	}
	defer redisServer.Close()

	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	defer client.Close()

	proxy := domain.Proxy{
		ID:         27,
		IP:         "203.0.113.27",
		Port:       1080,
		Username:   "legacy-user",
		Password:   "legacy-pass",
		Workspaces: []domain.Workspace{{ID: 3}},
	}
	if err := proxy.GenerateHash(); err != nil {
		t.Fatalf("generate route hash: %v", err)
	}
	usernameEncrypted, err := security.EncryptProxySecret(proxy.Username)
	if err != nil {
		t.Fatalf("encrypt username: %v", err)
	}
	passwordEncrypted, err := security.EncryptProxySecret(proxy.Password)
	if err != nil {
		t.Fatalf("encrypt password: %v", err)
	}

	legacyPayload, err := json.Marshal(queuedProxy{
		Version:           1,
		ID:                proxy.ID,
		IP:                proxy.IP,
		Port:              proxy.Port,
		UsernameEncrypted: usernameEncrypted,
		PasswordEncrypted: passwordEncrypted,
		UserIDs:           []uint{3},
	})
	if err != nil {
		t.Fatalf("marshal encrypted v1 payload: %v", err)
	}

	queue := NewRedisProxyQueue(client, nil)
	ctx := context.Background()
	member := string(proxy.Hash)
	if err := client.Set(ctx, proxyKeyPrefix+member, legacyPayload, 0).Err(); err != nil {
		t.Fatalf("seed encrypted payload: %v", err)
	}
	queueKey := queue.queueKeyForMember(member)
	if err := client.ZAdd(ctx, queueKey, redis.Z{Score: 1000, Member: member}).Err(); err != nil {
		t.Fatalf("seed queue member: %v", err)
	}
	if err := queue.refreshQueueHeads(); err != nil {
		t.Fatalf("refresh queue heads: %v", err)
	}

	popContext, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	got, _, err := queue.GetNextProxyContext(popContext)
	if err != nil {
		t.Fatalf("pop encrypted v1 payload: %v", err)
	}
	if got.Username != proxy.Username || got.Password != proxy.Password {
		t.Fatalf("decoded credentials = %q:%q", got.Username, got.Password)
	}
	if !bytes.Equal(got.Hash, proxy.Hash) {
		t.Fatalf("decoded hash = %q, want %q", got.Hash, proxy.Hash)
	}

	rewrittenJSON, err := client.Get(ctx, proxyKeyPrefix+member).Bytes()
	if err != nil {
		t.Fatalf("load rewritten payload: %v", err)
	}
	var rewritten queuedProxy
	if err := json.Unmarshal(rewrittenJSON, &rewritten); err != nil {
		t.Fatalf("decode rewritten payload: %v", err)
	}
	if rewritten.Version != queuedProxyVersion {
		t.Fatalf("rewritten version = %d, want %d", rewritten.Version, queuedProxyVersion)
	}
	if rewritten.Username != proxy.Username || rewritten.Password != proxy.Password {
		t.Fatalf("rewritten plaintext credentials = %q:%q", rewritten.Username, rewritten.Password)
	}
	if rewritten.UsernameEncrypted != "" || rewritten.PasswordEncrypted != "" {
		t.Fatal("rewritten default payload retained encrypted credentials")
	}
	if !bytes.Equal(rewritten.Hash, proxy.Hash) {
		t.Fatalf("rewritten hash = %q, want %q", rewritten.Hash, proxy.Hash)
	}
}

func TestRequeueProxy_OnlyPersistsPayloadWhenRequested(t *testing.T) {
	configureProxyQueueEncryption(t)

	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run failed: %v", err)
	}
	defer redisServer.Close()

	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	defer client.Close()

	queue := NewRedisProxyQueue(client, nil)
	ctx := context.Background()
	proxy := domain.Proxy{
		ID:         42,
		IP:         "198.51.100.42",
		Port:       8080,
		Username:   "queue-user",
		Password:   "queue-pass",
		Hash:       []byte("precomputed-route-hash"),
		Workspaces: []domain.Workspace{{ID: 7}},
	}
	proxyKey := proxyKeyPrefix + string(proxy.Hash)
	const originalPayload = `{"sentinel":"must remain unchanged"}`
	if err := client.Set(ctx, proxyKey, originalPayload, 0).Err(); err != nil {
		t.Fatalf("seed proxy payload: %v", err)
	}

	// The route is due again exactly when the caller says.
	nextCheck := time.Now().Add(37 * time.Minute)
	if err := queue.RequeueProxy(proxy, nextCheck); err != nil {
		t.Fatalf("schedule-only requeue: %v", err)
	}
	unchanged, err := client.Get(ctx, proxyKey).Result()
	if err != nil {
		t.Fatalf("load schedule-only payload: %v", err)
	}
	if unchanged != originalPayload {
		t.Fatalf("schedule-only requeue changed payload to %s", unchanged)
	}
	if score, err := client.ZScore(ctx, queue.queueKeyForMember(string(proxy.Hash)), string(proxy.Hash)).Result(); err != nil || score != float64(nextCheck.UnixMilli()) {
		t.Fatalf("schedule-only requeue left score %f, want %d: %v", score, nextCheck.UnixMilli(), err)
	}

	proxy.Workspaces = append(proxy.Workspaces, domain.Workspace{ID: 9})
	if err := queue.RequeueProxyWithPayload(proxy, nextCheck); err != nil {
		t.Fatalf("payload-persisting requeue: %v", err)
	}
	rewrittenJSON, err := client.Get(ctx, proxyKey).Bytes()
	if err != nil {
		t.Fatalf("load persisted payload: %v", err)
	}
	var rewritten queuedProxy
	if err := json.Unmarshal(rewrittenJSON, &rewritten); err != nil {
		t.Fatalf("decode persisted payload: %v", err)
	}
	if rewritten.Version != queuedProxyVersion || len(rewritten.WorkspaceIDs) != 2 {
		t.Fatalf("unexpected persisted payload: %#v", rewritten)
	}
}

func TestQueuedProxyToDomainProxy_HandlesLegacyUsersAndUserIDs(t *testing.T) {
	configureProxyQueueEncryption(t)

	fromUserIDs := queuedProxy{
		ID:      1,
		IP:      "198.51.100.2",
		Port:    9000,
		Hash:    []byte("h"),
		UserIDs: []uint{8, 4, 8},
	}
	got, err := fromUserIDs.toDomainProxy()
	if err != nil {
		t.Fatalf("decode UserIDs payload: %v", err)
	}
	if len(got.Workspaces) != 2 || got.Workspaces[0].ID != 8 || got.Workspaces[1].ID != 4 {
		t.Fatalf("unexpected workspaces from UserIDs payload: %#v", got.Workspaces)
	}
	if got.Workspaces[0].Timeout != 0 || got.Workspaces[1].Retries != 0 {
		t.Fatalf("expected compact payload to not include checker settings, got %#v", got.Workspaces)
	}

	fromLegacy := queuedProxy{
		ID:   2,
		IP:   "203.0.113.5",
		Port: 1080,
		Hash: []byte("legacy"),
		Users: []queuedProxyUser{
			{ID: 11},
			{ID: 7},
		},
	}
	gotLegacy, err := fromLegacy.toDomainProxy()
	if err != nil {
		t.Fatalf("decode legacy payload: %v", err)
	}
	if len(gotLegacy.Workspaces) != 2 || gotLegacy.Workspaces[0].ID != 11 || gotLegacy.Workspaces[1].ID != 7 {
		t.Fatalf("unexpected workspaces from legacy payload: %#v", gotLegacy.Workspaces)
	}
}

func configureProxyQueueEncryption(t *testing.T) {
	t.Helper()
	t.Setenv(envEncryptQueueCredentials, "false")
	t.Setenv("PROXY_ENCRYPTION_KEY", "proxy-queue-test-encryption-key")
	security.ResetProxyCipherForTests()
	t.Cleanup(security.ResetProxyCipherForTests)
}

func TestRequeueAll_ReschedulesQueuedMembersAcrossInterval(t *testing.T) {
	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run failed: %v", err)
	}
	defer redisServer.Close()

	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	defer client.Close()

	queue := NewRedisProxyQueue(client, nil)
	ctx := context.Background()

	members := []string{"member-a", "member-b", "member-c"}
	now := time.Now()
	for index, member := range members {
		score := float64(now.Add(-time.Duration(index+1) * time.Hour).UnixMilli())
		if err := client.ZAdd(ctx, legacyQueueKey, redis.Z{
			Score:  score,
			Member: member,
		}).Err(); err != nil {
			t.Fatalf("seed queue member %s: %v", member, err)
		}
	}

	// The fastest workspace cadence is below the burst guard, so requeue-all
	// spreads members over the guard's window.
	useUniformPace(t, queue, time.Minute)

	before := time.Now().UnixMilli()
	count, err := queue.RequeueAll()
	if err != nil {
		t.Fatalf("RequeueAll failed: %v", err)
	}
	after := time.Now().UnixMilli()

	if count != int64(len(members)) {
		t.Fatalf("requeued count = %d, want %d", count, len(members))
	}

	scoredMembers, err := client.ZRangeWithScores(ctx, legacyQueueKey, 0, -1).Result()
	if err != nil {
		t.Fatalf("read rescheduled queue: %v", err)
	}
	if len(scoredMembers) != len(members) {
		t.Fatalf("rescheduled member count = %d, want %d", len(scoredMembers), len(members))
	}

	if scoredMembers[0].Score < float64(before) || scoredMembers[0].Score > float64(after) {
		t.Fatalf("first member score = %f, expected within [%d, %d]", scoredMembers[0].Score, before, after)
	}
	if scoredMembers[len(scoredMembers)-1].Score > float64(after+requeueAllMinimumWindow.Milliseconds()) {
		t.Fatalf("last member score = %f, expected to stay within the configured interval", scoredMembers[len(scoredMembers)-1].Score)
	}

	headEntries, err := client.ZRangeWithScores(ctx, proxyQueueHeadKey, 0, -1).Result()
	if err != nil {
		t.Fatalf("read queue heads: %v", err)
	}
	if len(headEntries) == 0 {
		t.Fatal("expected queue heads to be refreshed")
	}
	if headEntries[0].Member != legacyQueueKey {
		t.Fatalf("queue head member = %v, want %q", headEntries[0].Member, legacyQueueKey)
	}
}

// useUniformPace gives queue a Pacer that publishes one cadence for every
// workspace.
func useUniformPace(t testing.TB, queue *RedisProxyQueue, interval time.Duration) {
	t.Helper()
	pace := checkpace.NewPacer()
	pace.Publish(checkpace.Uniform(interval, interval))
	queue.pace = pace
}

func TestRemoveFromQueue_BulkMultiShardAndMixedLease(t *testing.T) {
	redisServer, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run failed: %v", err)
	}
	defer redisServer.Close()

	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	defer client.Close()

	queue := NewRedisProxyQueue(client, nil)
	ctx := context.Background()

	// Exceed one 2,000-proxy flush batch so multiple variadic UNLINK/ZREM
	// pipelines execute across all shards and the legacy queue key.
	const total = 2500
	proxies := make([]domain.Proxy, total)
	pipe := client.Pipeline()
	for i := range proxies {
		hash := []byte(fmt.Sprintf("bulk-remove-hash-%05d", i))
		proxies[i] = domain.Proxy{Hash: hash}
		member := string(hash)
		pipe.Set(ctx, proxyKeyPrefix+member, "payload", 0)
		pipe.ZAdd(ctx, queue.queueKeyForMember(member), redis.Z{Score: 1000, Member: member})
		pipe.ZAdd(ctx, legacyQueueKey, redis.Z{Score: 1000, Member: member})
	}
	// Seed one leased proxy to verify flushing unleased batches before leased
	// removal preserves exact lease-checked behavior.
	leasedHash := []byte("bulk-remove-leased-hash")
	leasedMember := string(leasedHash)
	leasedQueueKey := queue.queueKeyForMember(leasedMember)
	leasedScore := int64(2000)
	pipe.Set(ctx, proxyKeyPrefix+leasedMember, "leased-payload", 0)
	pipe.ZAdd(ctx, leasedQueueKey, redis.Z{Score: float64(leasedScore) + leaseScoreMarker, Member: leasedMember})
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("seed redis: %v", err)
	}

	mixed := append(proxies, domain.Proxy{
		Hash: leasedHash,
		QueueLease: &domain.ProxyQueueLease{
			ScoreMS:  leasedScore,
			QueueKey: leasedQueueKey,
			Payload:  "leased-payload",
		},
	})
	if err := queue.RemoveFromQueue(mixed); err != nil {
		t.Fatalf("RemoveFromQueue failed: %v", err)
	}

	for _, key := range append([]string{legacyQueueKey}, queue.queueShardKeys...) {
		count, err := client.ZCard(ctx, key).Result()
		if err != nil {
			t.Fatalf("ZCard(%s): %v", key, err)
		}
		if count != 0 {
			t.Fatalf("queue %s still has %d members", key, count)
		}
	}
	if keys := redisServer.Keys(); len(keys) != 0 {
		t.Fatalf("expected all payload and queue keys removed, remaining=%d", len(keys))
	}

	// Verify stale lease after an unleased prefix still returns ErrProxyLeaseLost.
	stale := []domain.Proxy{
		{Hash: []byte("unleased-before-stale")},
		{
			Hash: leasedHash,
			QueueLease: &domain.ProxyQueueLease{
				ScoreMS:  leasedScore,
				QueueKey: leasedQueueKey,
				Payload:  "leased-payload",
			},
		},
	}
	if err := queue.RemoveFromQueue(stale); !errors.Is(err, ErrProxyLeaseLost) {
		t.Fatalf("expected ErrProxyLeaseLost, got %v", err)
	}
}

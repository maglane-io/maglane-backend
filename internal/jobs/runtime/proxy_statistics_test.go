package runtime

import (
	"encoding/json"
	"testing"
	"time"

	"maglane/internal/domain"

	"github.com/redis/go-redis/v9"
)

func setupMemoryStatisticQueue(t *testing.T, blockMS string) {
	t.Helper()
	originalQueue := proxyStatisticQueue
	originalLastLog := proxyStatisticLastBackpressureLog.Load()
	originalDropped := proxyStatisticDroppedCount.Load()
	originalReady := proxyStatisticStreamReady.Load()
	originalCfg := proxyStatisticStreamCfg
	originalClient := proxyStatisticStreamClient
	t.Cleanup(func() {
		proxyStatisticQueue = originalQueue
		proxyStatisticLastBackpressureLog.Store(originalLastLog)
		proxyStatisticDroppedCount.Store(originalDropped)
		proxyStatisticStreamReady.Store(originalReady)
		proxyStatisticStreamCfg = originalCfg
		proxyStatisticStreamClient = originalClient
	})

	t.Setenv(envProxyStatisticsRedisStreamEnabled, "false")
	t.Setenv(envProxyStatisticsProducerBlockMS, blockMS)
	proxyStatisticStreamReady.Store(false)
	proxyStatisticStreamCfg = proxyStatisticStreamConfig{}
	proxyStatisticStreamClient = nil
	proxyStatisticQueue = make(chan domain.ProxyStatistic, 1)
	proxyStatisticLastBackpressureLog.Store(time.Now().Unix())
	proxyStatisticDroppedCount.Store(0)
}

func TestAddProxyStatistic_DropsWhenQueueStaysFullPastBlockTimeout(t *testing.T) {
	setupMemoryStatisticQueue(t, "20")
	proxyStatisticQueue <- domain.ProxyStatistic{ProxyID: 1}

	done := make(chan struct{})
	go func() {
		AddProxyStatistic(domain.ProxyStatistic{ProxyID: 2})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("AddProxyStatistic did not return after bounded block timeout")
	}

	if got := len(proxyStatisticQueue); got != 1 {
		t.Fatalf("queue length = %d, want 1 (new stat should be dropped)", got)
	}
	first := <-proxyStatisticQueue
	if first.ProxyID != 1 {
		t.Fatalf("unexpected retained queue entry ProxyID = %d, want %d", first.ProxyID, 1)
	}
	if got := proxyStatisticDroppedCount.Load(); got != 1 {
		t.Fatalf("dropped count = %d, want 1", got)
	}
}

func TestAddProxyStatistic_EnqueuesWhenCapacityAvailable(t *testing.T) {
	setupMemoryStatisticQueue(t, "50")

	AddProxyStatistic(domain.ProxyStatistic{ProxyID: 42})

	if got := len(proxyStatisticQueue); got != 1 {
		t.Fatalf("queue length = %d, want 1", got)
	}
	if got := proxyStatisticDroppedCount.Load(); got != 0 {
		t.Fatalf("dropped count = %d, want 0", got)
	}
}

func TestAddProxyStatisticForWorkspacesCarriesWorkspaceAttribution(t *testing.T) {
	originalQueue := proxyStatisticQueue
	originalReady := proxyStatisticStreamReady.Load()
	originalCfg := proxyStatisticStreamCfg
	originalClient := proxyStatisticStreamClient
	t.Cleanup(func() {
		proxyStatisticQueue = originalQueue
		proxyStatisticStreamReady.Store(originalReady)
		proxyStatisticStreamCfg = originalCfg
		proxyStatisticStreamClient = originalClient
	})

	proxyStatisticStreamReady.Store(false)
	proxyStatisticStreamCfg = proxyStatisticStreamConfig{}
	proxyStatisticStreamClient = nil
	proxyStatisticQueue = make(chan domain.ProxyStatistic, 1)

	AddProxyStatisticForWorkspaces(domain.ProxyStatistic{ProxyID: 77}, []uint{4, 9})
	queued := <-proxyStatisticQueue
	if len(queued.WorkspaceIDs) != 2 || queued.WorkspaceIDs[0] != 4 || queued.WorkspaceIDs[1] != 9 {
		t.Fatalf("workspace attribution = %#v, want [4 9]", queued.WorkspaceIDs)
	}
}

func TestAddProxyStatistic_EnqueuesWhenQueueFreedBeforeTimeout(t *testing.T) {
	setupMemoryStatisticQueue(t, "300")
	proxyStatisticQueue <- domain.ProxyStatistic{ProxyID: 1}

	done := make(chan struct{})
	go func() {
		AddProxyStatistic(domain.ProxyStatistic{ProxyID: 2})
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("expected AddProxyStatistic to wait while queue is full")
	case <-time.After(30 * time.Millisecond):
	}

	first := <-proxyStatisticQueue
	if first.ProxyID != 1 {
		t.Fatalf("unexpected first queue entry ProxyID = %d, want %d", first.ProxyID, 1)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("AddProxyStatistic did not enqueue after capacity became available")
	}

	second := <-proxyStatisticQueue
	if second.ProxyID != 2 {
		t.Fatalf("unexpected second queue entry ProxyID = %d, want %d", second.ProxyID, 2)
	}
	if got := proxyStatisticDroppedCount.Load(); got != 0 {
		t.Fatalf("dropped count = %d, want 0", got)
	}
}

func TestResolveStatisticsOverloadPolicy_PrefersWorkspaceOverride(t *testing.T) {
	proxyStatisticStreamCfg = proxyStatisticStreamConfig{
		overloadPolicy: statisticsOverloadPolicyDropNew,
		workspaceOverloadPolicies: map[uint]string{
			5: statisticsOverloadPolicyBlock,
		},
	}

	if got := resolveStatisticsOverloadPolicy([]uint{1, 2}); got != statisticsOverloadPolicyDropNew {
		t.Fatalf("policy = %q, want %q", got, statisticsOverloadPolicyDropNew)
	}
	if got := resolveStatisticsOverloadPolicy([]uint{5}); got != statisticsOverloadPolicyBlock {
		t.Fatalf("policy = %q, want %q", got, statisticsOverloadPolicyBlock)
	}
}

func TestResolveStatisticsIngestWorkers_Default(t *testing.T) {
	t.Setenv(envProxyStatisticsIngestWorkers, "")

	if got := resolveStatisticsIngestWorkers(); got != defaultStatisticsIngestWorkers {
		t.Fatalf("workers = %d, want %d", got, defaultStatisticsIngestWorkers)
	}
}

func TestResolveStatisticsIngestWorkers_ClampsToRange(t *testing.T) {
	t.Setenv(envProxyStatisticsIngestWorkers, "0")
	if got := resolveStatisticsIngestWorkers(); got != 1 {
		t.Fatalf("workers = %d, want 1", got)
	}

	t.Setenv(envProxyStatisticsIngestWorkers, "999")
	if got := resolveStatisticsIngestWorkers(); got != maxStatisticsIngestWorkers {
		t.Fatalf("workers = %d, want %d", got, maxStatisticsIngestWorkers)
	}
}

func TestResolveProxyStatisticStreamConfig_DefaultsAndValidation(t *testing.T) {
	t.Setenv(envProxyStatisticsRedisStreamEnabled, "")
	t.Setenv("PROXY_STATISTICS_REDIS_STREAM_KEY", "")
	t.Setenv("PROXY_STATISTICS_REDIS_STREAM_GROUP", "")
	t.Setenv(envProxyStatisticsRedisStreamMaxLen, "0")
	t.Setenv(envProxyStatisticsRedisStreamOverloadPolicy, "invalid")
	t.Setenv(envProxyStatisticsWorkspaceOverloadPolicies, "1=drop_new,2=block,bad=drop_new")

	cfg := resolveProxyStatisticStreamConfig()
	if !cfg.enabled {
		t.Fatal("expected stream ingest enabled by default")
	}
	if cfg.streamKey != "maglane:proxy_statistics:stream" {
		t.Fatalf("stream key = %q, want %q", cfg.streamKey, "maglane:proxy_statistics:stream")
	}
	if cfg.groupName != "maglane:proxy_statistics:consumers" {
		t.Fatalf("group = %q, want %q", cfg.groupName, "maglane:proxy_statistics:consumers")
	}
	if cfg.maxLen != defaultProxyStatisticsRedisStreamMaxLen {
		t.Fatalf("max len = %d, want %d", cfg.maxLen, defaultProxyStatisticsRedisStreamMaxLen)
	}
	if cfg.overloadPolicy != defaultProxyStatisticsStreamOverloadPolicy {
		t.Fatalf("overload policy = %q, want %q", cfg.overloadPolicy, defaultProxyStatisticsStreamOverloadPolicy)
	}
	if len(cfg.workspaceOverloadPolicies) != 2 {
		t.Fatalf("workspace policies = %#v, want 2 entries", cfg.workspaceOverloadPolicies)
	}
	if cfg.workspaceOverloadPolicies[1] != statisticsOverloadPolicyDropNew {
		t.Fatalf("workspace 1 policy = %q, want %q", cfg.workspaceOverloadPolicies[1], statisticsOverloadPolicyDropNew)
	}
	if cfg.workspaceOverloadPolicies[2] != statisticsOverloadPolicyBlock {
		t.Fatalf("workspace 2 policy = %q, want %q", cfg.workspaceOverloadPolicies[2], statisticsOverloadPolicyBlock)
	}
}

func TestDecodeProxyStatisticStreamMessage(t *testing.T) {
	input := domain.ProxyStatistic{
		ProxyID:      77,
		ProtocolID:   1,
		JudgeID:      3,
		Alive:        true,
		ResponseTime: 123,
		Attempt:      1,
		CreatedAt:    time.Now().UTC(),
	}
	payload, err := json.Marshal(input)
	if err != nil {
		t.Fatalf("marshal input: %v", err)
	}

	msg := redis.XMessage{
		ID: "1-0",
		Values: map[string]any{
			"stat": string(payload),
		},
	}

	decoded, err := decodeProxyStatisticStreamMessage(msg)
	if err != nil {
		t.Fatalf("decode message: %v", err)
	}
	if decoded.ProxyID != input.ProxyID || decoded.ProtocolID != input.ProtocolID || decoded.JudgeID != input.JudgeID {
		t.Fatalf("decoded stat mismatch: %#v vs %#v", decoded, input)
	}
}

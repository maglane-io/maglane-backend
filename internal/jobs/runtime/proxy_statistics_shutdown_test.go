package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maglane/internal/domain"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

type cancelStatisticsAckHook struct {
	once   sync.Once
	cancel context.CancelFunc
}

func (h *cancelStatisticsAckHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *cancelStatisticsAckHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *cancelStatisticsAckHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if isStatisticAckCommand(cmd) {
			h.once.Do(h.cancel)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		return next(ctx, cmd)
	}
}

func startRecoveryWorker(t *testing.T, ctx context.Context, cancel context.CancelFunc) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		runProxyStatisticsStreamWorker(ctx, "worker")
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("statistics worker did not stop")
		}
	})
	return done
}

func TestStatisticsCancellationDuringAckLeavesReplayableEvents(t *testing.T) {
	for _, count := range []int{1, 37, statisticsBatchThreshold + 1} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			if count > statisticsBatchThreshold && (os.Getenv("MAGLANE_TEST_POSTGRES_DSN") == "" || os.Getenv("MAGLANE_TEST_REDIS_URL") == "") {
				t.Skip("multi-page recovery requires disposable PostgreSQL and Redis")
			}
			db, client, cfg := statisticsRecoveryFixture(t)
			if err := db.AutoMigrate(&domain.WorkspaceUsagePeriod{}); err != nil {
				t.Fatal(err)
			}
			// Attributed to one workspace, so usage witnesses exactly-once
			// accounting alongside history and the replay ledger.
			seedPendingStatistic(t, client, cfg, count, domain.ProxyStatistic{ProxyID: 1, ProtocolID: 1, JudgeID: 1, Alive: true, CreatedAt: time.Now().UTC(),
				WorkspaceIDs: []uint{1}, CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: 1, ConfigKey: "current", Alive: true}}})
			ctx, cancel := context.WithCancel(context.Background())
			client.AddHook(&cancelStatisticsAckHook{cancel: cancel})
			done := startRecoveryWorker(t, ctx, cancel)
			select {
			case <-ctx.Done():
			case <-time.After(15 * time.Second):
				t.Fatal("fixture did not reach acknowledgement")
			}
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("worker retried acknowledgements after cancellation")
			}
			var rows int64
			if err := db.Model(&domain.ProxyStatistic{}).Count(&rows).Error; err != nil || rows != int64(min(count, statisticsBatchThreshold)) {
				t.Fatalf("first batch did not commit before interrupted acknowledgement: rows=%d error=%v", rows, err)
			}
			pending, err := client.XPending(context.Background(), cfg.streamKey, cfg.groupName).Result()
			if err != nil || pending.Count != int64(count) {
				t.Fatalf("unacknowledged events lost: %+v error=%v", pending, err)
			}

			// Replay both the committed page and any uncommitted tail with the
			// same consumer. Each event must count exactly once after recovery.
			recoverSharedStatistics(t, client, cfg)
			if err := db.Model(&domain.ProxyStatistic{}).Count(&rows).Error; err != nil || rows != int64(count) {
				t.Fatalf("replay duplicated or lost history: rows=%d error=%v", rows, err)
			}
			if err := db.Model(&domain.ProxyStatisticEvent{}).Count(&rows).Error; err != nil || rows != int64(count) {
				t.Fatalf("event ledger count=%d error=%v", rows, err)
			}
			var usage []domain.WorkspaceUsagePeriod
			if err := db.Find(&usage).Error; err != nil || len(usage) != 1 || usage[0].WorkspaceID != 1 || usage[0].CheckAttempts != uint64(count) {
				t.Fatalf("replay double-counted or lost usage attribution: usage=%+v error=%v", usage, err)
			}
		})
	}
}

func TestCancelledStatisticsFlushDoesNotAcknowledgeUncommittedEvents(t *testing.T) {
	db, client, cfg := statisticsRecoveryFixture(t)
	seedPendingStatistics(t, client, cfg, 1)
	messages, err := client.XRange(context.Background(), cfg.streamKey, "-", "+").Result()
	if err != nil || len(messages) != 1 {
		t.Fatalf("pending fixture messages=%v error=%v", messages, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	buffer := []domain.ProxyStatistic{{ProxyID: 1, ProtocolID: 1, Alive: true, CreatedAt: time.Now(), EventID: messages[0].ID, EventStream: cfg.streamKey}}
	ids := []string{messages[0].ID}
	if flushStreamStatisticsBuffer(ctx, &buffer, &ids, client, cfg) {
		t.Fatal("cancelled persistence succeeded")
	}
	if len(buffer) != 1 || len(ids) != 1 {
		t.Fatal("cancelled persistence discarded the pending batch")
	}
	var rows int64
	if err := db.Model(&domain.ProxyStatistic{}).Count(&rows).Error; err != nil || rows != 0 {
		t.Fatalf("cancelled persistence wrote history: rows=%d error=%v", rows, err)
	}
	pending, err := client.XPending(context.Background(), cfg.streamKey, cfg.groupName).Result()
	if err != nil || pending.Count != 1 {
		t.Fatalf("uncommitted event was acknowledged: %+v error=%v", pending, err)
	}
}

func TestStatisticsMemoryWorkerRetainsFailedFinalBatchUntilRecovery(t *testing.T) {
	db, _, _ := statisticsRecoveryFixture(t)
	const count = 37
	oldQueue := proxyStatisticQueue
	proxyStatisticQueue = make(chan domain.ProxyStatistic, count)
	t.Cleanup(func() { proxyStatisticQueue = oldQueue })
	for i := 0; i < count; i++ {
		proxyStatisticQueue <- domain.ProxyStatistic{ProxyID: 1}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	defer cancel()
	var fail atomic.Bool
	fail.Store(true)
	failed := make(chan struct{}, 8)
	if err := db.Callback().Query().Before("gorm:query").Register("cancel_statistics_query", func(tx *gorm.DB) {
		cancel()
		if fail.Load() {
			tx.AddError(errors.New("database unavailable"))
			select {
			case failed <- struct{}{}:
			default:
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); runProxyStatisticsWorker(ctx) }()
	t.Cleanup(func() {
		fail.Store(false)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			// This worker intentionally ignores cancellation while retaining
			// volatile work. Continuing cleanup would replace its global DB
			// and queue beneath it, contaminating unrelated tests.
			panic("memory drain still active after repairing its test database")
		}
	})
	for i := 0; i < 2; i++ {
		select {
		case <-failed:
		case <-done:
			t.Fatal("memory worker reported a complete drain while results remained")
		case <-time.After(2 * time.Second):
			t.Fatal("memory worker did not make its final attempt")
		}
	}
	// Both short and longer outer waits must observe this incomplete worker.
	// There is no independent worker drain deadline that can claim success.
	for _, budget := range []time.Duration{20 * time.Millisecond, 50 * time.Millisecond} {
		outer, stop := context.WithTimeout(context.Background(), budget)
		select {
		case <-done:
			stop()
			t.Fatal("outer shutdown would report success with volatile work pending")
		case <-outer.Done():
			stop()
		}
	}
	fail.Store(false)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("memory worker did not drain after recovery")
	}
	var rows int64
	if err := db.Model(&domain.ProxyStatistic{}).Count(&rows).Error; err != nil || rows != count {
		t.Fatalf("final drain rows=%d error=%v", rows, err)
	}
}

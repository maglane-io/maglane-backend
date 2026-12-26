package checker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/checkerconfig"
	"maglane/internal/checkpace"
	"maglane/internal/database"
	"maglane/internal/domain"
	proxyqueue "maglane/internal/jobs/queue/proxy"
	"maglane/internal/platform/pg"
	"maglane/internal/platform/schema"
	"maglane/internal/readmodel"
	testdb "maglane/internal/testkit/db"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type perfSQLCounter struct {
	logger.Interface
	count atomic.Int64
}

func (c *perfSQLCounter) Trace(context.Context, time.Time, func() (string, int64), error) {
	c.count.Add(1)
}

func TestFailureActionCheckerThroughputPostgres(t *testing.T) {
	if os.Getenv("MAGLANE_TEST_FAILURE_ACTION_PERF") != "1" {
		t.Skip("set MAGLANE_TEST_FAILURE_ACTION_PERF=1 to run failure-action throughput benchmark")
	}
	redisURL := os.Getenv("MAGLANE_TEST_QUEUE_REDIS_URL")
	if redisURL == "" {
		t.Skip("MAGLANE_TEST_QUEUE_REDIS_URL is not set")
	}
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })

	const (
		totalRoutes  = 10000
		checkedCount = 1000
		deadCount    = 500
		workers      = 32
		checkDelay   = 25 * time.Millisecond
	)

	for _, mode := range []string{"disabled", domain.FailureActionPause, domain.FailureActionDelete} {
		t.Run("mixed_50pct_failing_"+mode, func(t *testing.T) {
			if err := client.FlushDB(context.Background()).Err(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.FlushDB(context.Background()).Err() })

			db := testdb.OpenPostgres(t)
			if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsureReadModelSchema(db); err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.Protocol{ID: 1, Name: "http"}).Error; err != nil {
				t.Fatal(err)
			}
			prevDB := pg.DB
			pg.DB = db
			t.Cleanup(func() { pg.DB = prevDB })

			autoRemove := mode != "disabled"
			action := domain.FailureActionPause
			if mode == domain.FailureActionDelete {
				action = domain.FailureActionDelete
			}
			ws := domain.Workspace{
				Name:                       "Perf " + mode,
				HTTPProtocol:               true,
				Timeout:                    1000,
				Retries:                    0,
				AutoRemoveFailingProxies:   autoRemove,
				AutoRemoveFailureThreshold: 3,
				FailureAction:              action,
			}
			if err := db.Create(&ws).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceSubscription{
				WorkspaceID: ws.ID,
				OverageMode: domain.WorkspaceOverageUnlimited,
			}).Error; err != nil {
				t.Fatal(err)
			}
			judge := domain.Judge{FullString: "http://judge.example.test/check"}
			if err := db.Create(&judge).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceJudge{WorkspaceID: ws.ID, JudgeID: judge.ID, Regex: "ok"}).Error; err != nil {
				t.Fatal(err)
			}
			site := domain.ScrapeSite{URL: "https://perf-source.example.test/proxies"}
			if err := db.Create(&site).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: ws.ID, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
				t.Fatal(err)
			}

			tag := domain.ProxyTag{WorkspaceID: ws.ID, Name: "Tagged"}
			if err := db.Create(&tag).Error; err != nil {
				t.Fatal(err)
			}
			timeout := uint16(1500)
			cfg := ws.DefaultCheckerSettings()
			cfg.Rules = []dto.TagCheckerRule{{TagID: tag.ID, Mode: "replace", Protocols: []string{"http"}, Timeout: &timeout}}
			ws.CheckerConfig = cfg
			if err := db.Model(&ws).Select("CheckerConfig").Updates(&ws).Error; err != nil {
				t.Fatal(err)
			}

			input := make([]domain.Proxy, totalRoutes)
			for i := range input {
				input[i] = domain.Proxy{IP: fmt.Sprintf("10.20.%d.%d", i>>8, i&255), Port: 8080}
			}
			proxies, err := database.InsertAndGetProxiesWithWorkspace(input, ws.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := database.AssociateProxiesToScrapeSite(site.ID, proxies); err != nil {
				t.Fatal(err)
			}
			// Give 25% of checked proxies a checker tag rule override.
			assignments := make([]domain.ProxyTagAssignment, 0, checkedCount/4)
			for i := 0; i < checkedCount; i += 4 {
				assignments = append(assignments, domain.ProxyTagAssignment{WorkspaceID: ws.ID, ProxyID: proxies[i].ID, ProxyTagID: tag.ID})
			}
			if err := db.CreateInBatches(&assignments, 1000).Error; err != nil {
				t.Fatal(err)
			}
			// Mark first deadCount proxies at threshold-1 so the next failure triggers action.
			deadIDs := make([]uint64, deadCount)
			deadSet := make(map[uint64]bool, deadCount)
			for i := 0; i < deadCount; i++ {
				deadIDs[i] = proxies[i].ID
				deadSet[proxies[i].ID] = true
			}
			if err := db.Model(&domain.ManagedProxy{}).
				Where("workspace_id = ? AND proxy_id IN ?", ws.ID, deadIDs).
				Update("consecutive_failures", 2).Error; err != nil {
				t.Fatal(err)
			}
			var perfCfg domain.CheckerConfig
			perfCfg = domain.CheckerConfig{WorkspaceID: ws.ID, ConfigKey: "k"}
			if err := db.Create(&perfCfg).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec(`INSERT INTO proxy_latest_statistics (workspace_id, config_id, proxy_id, protocol_id, alive, statistic_id, checked_at)
SELECT ?, ?, id, 1, id > ?, id, CURRENT_TIMESTAMP FROM proxies`, ws.ID, perfCfg.ID, deadIDs[len(deadIDs)-1]).Error; err != nil {
				t.Fatal(err)
			}
			snapshot, err := database.LoadCheckerWorkspace(context.Background(), ws.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := testdb.AnalyzeSchema(db); err != nil {
				t.Fatal(err)
			}
			if err := readmodel.RefreshWorkspaceScrapeSourceStats(db, ""); err != nil {
				t.Fatal(err)
			}

			origQueue := proxyqueue.PublicProxyQueue
			origLookup := lookupCheckerWorkspace
			origCheck := checkProxyWithRetries
			origEnqueue := enqueueProxyStatistic
			t.Cleanup(func() {
				proxyqueue.PublicProxyQueue = origQueue
				lookupCheckerWorkspace = origLookup
				checkProxyWithRetries = origCheck
				enqueueProxyStatistic = origEnqueue
			})

			pace := checkpace.NewPacer()
			pace.Publish(checkpace.Compute(time.Now(), []checkpace.Allowance{{
				WorkspaceID:            ws.ID,
				UnlimitedChecks:        true,
				RequestedCheckInterval: time.Hour,
			}}))
			q := proxyqueue.NewRedisProxyQueue(client, pace)
			proxyqueue.PublicProxyQueue = *q
			lookupCheckerWorkspace = func(id uint) (*checkerconfig.Workspace, bool) {
				if id == ws.ID {
					return snapshot, true
				}
				return nil, true
			}

			var checked atomic.Int64
			doneAll := make(chan struct{})
			var once sync.Once
			checkProxyWithRetries = func(proxy domain.Proxy, _ *domain.Judge, _, _ string, _ uint16, _ uint8, _ *requestMeter) (string, error, int64, uint8) {
				time.Sleep(checkDelay)
				if checked.Add(1) >= checkedCount {
					once.Do(func() { close(doneAll) })
				}
				if deadSet[proxy.ID] {
					return "", errors.New("connection refused"), 25, 0
				}
				return "ok", nil, 25, 0
			}
			enqueueProxyStatistic = func(domain.ProxyStatistic, []uint) {}

			if err := q.AddToQueueNow(proxies[:checkedCount]); err != nil {
				t.Fatal(err)
			}

			sqlCounter := &perfSQLCounter{Interface: db.Logger}
			pg.DB = db.Session(&gorm.Session{Logger: sqlCounter})

			rt := NewRuntime(pace)
			batcherCtx, batcherCancel := context.WithCancel(context.Background())
			batcherDone := make(chan struct{})
			go func() {
				defer close(batcherDone)
				rt.RunBatchers(batcherCtx)
			}()
			workerCtx, workerCancel := context.WithCancel(context.Background())
			var workerWG sync.WaitGroup
			started := time.Now()
			for range workers {
				workerWG.Add(1)
				go func() {
					defer workerWG.Done()
					rt.work(workerCtx)
				}()
			}

			select {
			case <-doneAll:
			case <-time.After(120 * time.Second):
				workerCancel()
				workerWG.Wait()
				batcherCancel()
				<-batcherDone
				t.Fatalf("timed out after checking %d/%d", checked.Load(), checkedCount)
			}
			// Wait a moment for in-flight post-check processing to finish, then stop workers cleanly.
			workerCancel()
			workerWG.Wait()
			elapsed := time.Since(started)
			batcherCancel()
			<-batcherDone

			rate := float64(checked.Load()) / elapsed.Seconds()
			t.Logf("MODE=%s checked=%d elapsed=%s rate=%.1f checks/s sql_stmts=%d",
				mode, checked.Load(), elapsed.Round(time.Millisecond), rate, sqlCounter.count.Load())
		})
	}

	// Scenario B: Multi-workspace burst (200 workspaces x 5 shared routes = 1,000 threshold hits).
	for _, action := range []string{domain.FailureActionPause, domain.FailureActionDelete} {
		t.Run("multi_workspace_burst_"+action, func(t *testing.T) {
			db := testdb.OpenPostgres(t)
			if err := schema.EnsureCheckerSettingsSchema(db); err != nil {
				t.Fatal(err)
			}
			if err := schema.EnsureReadModelSchema(db); err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.Protocol{ID: 1, Name: "http"}).Error; err != nil {
				t.Fatal(err)
			}
			prevDB := pg.DB
			pg.DB = db
			t.Cleanup(func() { pg.DB = prevDB })

			const wsCount = 100
			const routeCount = 10
			workspaces := make([]domain.Workspace, wsCount)
			for i := range workspaces {
				workspaces[i] = domain.Workspace{
					Name:                       "WS " + strconv.Itoa(i),
					AutoRemoveFailingProxies:   true,
					AutoRemoveFailureThreshold: 3,
					FailureAction:              action,
				}
			}
			if err := db.Create(&workspaces).Error; err != nil {
				t.Fatal(err)
			}
			site := domain.ScrapeSite{URL: "https://shared.example.test/list"}
			if err := db.Create(&site).Error; err != nil {
				t.Fatal(err)
			}
			proxies := make([]domain.Proxy, routeCount)
			for i := range proxies {
				proxies[i] = domain.Proxy{IP: fmt.Sprintf("10.30.0.%d", i+1), Port: 8080}
				if err := proxies[i].GenerateHash(); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Create(&proxies).Error; err != nil {
				t.Fatal(err)
			}
			for _, p := range proxies {
				if err := db.Create(&domain.ProxyScrapeSite{ProxyID: p.ID, ScrapeSiteID: site.ID}).Error; err != nil {
					t.Fatal(err)
				}
			}
			periodStart := time.Date(time.Now().UTC().Year(), time.Now().UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
			periodEnd := periodStart.AddDate(0, 1, 0)
			for _, w := range workspaces {
				if err := db.Create(&domain.WorkspaceScrapeSite{WorkspaceID: w.ID, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
					t.Fatal(err)
				}
				if err := db.Create(&domain.WorkspaceUsagePeriod{WorkspaceID: w.ID, PeriodStart: periodStart, PeriodEnd: periodEnd, ActiveRoutes: routeCount, PeakActiveRoutes: routeCount}).Error; err != nil {
					t.Fatal(err)
				}
				for _, p := range proxies {
					if err := db.Create(&domain.ManagedProxy{WorkspaceID: w.ID, ProxyID: p.ID, ConsecutiveFailures: 2}).Error; err != nil {
						t.Fatal(err)
					}
					if err := db.Create(&domain.WorkspaceProxyFilterIndex{WorkspaceID: w.ID, ProxyID: p.ID, Host: p.IP, Port: p.Port, State: domain.ManagedProxyStateActive}).Error; err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := readmodel.RefreshWorkspaceScrapeSourceStats(db, ""); err != nil {
				t.Fatal(err)
			}
			if err := testdb.AnalyzeSchema(db); err != nil {
				t.Fatal(err)
			}

			sqlCounter := &perfSQLCounter{Interface: db.Logger}
			pg.DB = db.Session(&gorm.Session{Logger: sqlCounter})

			rt := startTestRuntime(t)
			events := make([]failureEvent, wsCount)
			for i, w := range workspaces {
				events[i] = failureEvent{
					WorkspaceID:       w.ID,
					Success:           false,
					AutoRemove:        true,
					FailureThreshold:  3,
					FailureAction:     action,
					HasEligibleChecks: true,
				}
			}

			started := time.Now()
			var wg sync.WaitGroup
			errs := make(chan error, routeCount)
			for _, p := range proxies {
				wg.Add(1)
				go func(proxyID uint64) {
					defer wg.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
					defer cancel()
					removed, orphaned, err := rt.processFailureEvents(ctx, proxyID, events)
					if err != nil {
						errs <- fmt.Errorf("proxy %d: %w", proxyID, err)
						return
					}
					if len(removed) != wsCount || len(orphaned) != 1 {
						errs <- fmt.Errorf("proxy %d: removed=%d orphaned=%d", proxyID, len(removed), len(orphaned))
					}
				}(p.ID)
			}
			wg.Wait()
			elapsed := time.Since(started)
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			t.Logf("MULTI_WS action=%s pairs=%d elapsed=%s sql_stmts=%d", action, wsCount*routeCount, elapsed.Round(time.Millisecond), sqlCounter.count.Load())
		})
	}
}

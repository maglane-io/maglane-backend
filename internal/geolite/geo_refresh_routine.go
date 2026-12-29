package geolite

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"maglane/internal/config"
	"maglane/internal/support"

	"github.com/charmbracelet/log"
)

const (
	proxyGeoRefreshLockKey        = "maglane:leader:proxy_geo_refresh"
	proxyGeoRefreshFallbackTicker = 24 * time.Hour
)

// proxyGeoRefreshRequests holds the reason for at most one pending extra pass.
var proxyGeoRefreshRequests = make(chan string, 1)

func StartProxyGeoRefreshRoutine(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	var intervalValue atomic.Value
	initialInterval := config.GetProxyGeoRefreshInterval()
	if initialInterval <= 0 {
		initialInterval = proxyGeoRefreshFallbackTicker
	}
	intervalValue.Store(initialInterval)

	updateSignal := make(chan struct{}, 1)
	updates := config.ProxyGeoRefreshIntervalUpdates()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case newInterval := <-updates:
				if newInterval <= 0 {
					newInterval = proxyGeoRefreshFallbackTicker
				}
				intervalValue.Store(newInterval)
				select {
				case updateSignal <- struct{}{}:
				default:
				}
			}
		}
	}()

	err := support.RunWithLeader(ctx, proxyGeoRefreshLockKey, support.DefaultLeadershipTTL, func(leaderCtx context.Context) {
		runProxyGeoRefreshLoop(leaderCtx, &intervalValue, updateSignal)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("Proxy geo refresh routine stopped", "error", err)
	}
}

func runProxyGeoRefreshLoop(ctx context.Context, intervalValue *atomic.Value, updateSignal <-chan struct{}) {
	currentInterval := intervalValue.Load().(time.Duration)
	if currentInterval <= 0 {
		currentInterval = proxyGeoRefreshFallbackTicker
	}

	ticker := time.NewTicker(currentInterval)
	defer ticker.Stop()

	// The first pass as leader covers a request from before the election.
	select {
	case <-proxyGeoRefreshRequests:
	default:
	}
	refreshOnce(ctx, "startup")

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refreshOnce(ctx, "scheduled")
		case reason := <-proxyGeoRefreshRequests:
			refreshOnce(ctx, reason)
		case <-updateSignal:
			newInterval := intervalValue.Load().(time.Duration)
			if newInterval <= 0 {
				newInterval = proxyGeoRefreshFallbackTicker
			}
			if newInterval == currentInterval {
				continue
			}
			drainTicker(ticker)
			currentInterval = newInterval
			ticker.Reset(currentInterval)
		}
	}
}

// requestProxyGeoRefresh asks for a pass outside the schedule because this
// process loaded new GeoLite databases. The refresh routine holds its lease
// between passes, so only its loop may run one: the leader serves the request,
// and every other instance leaves the pass to the leader, which requests its
// own when it loads the same databases from Redis.
func requestProxyGeoRefresh(reason string) {
	select {
	case proxyGeoRefreshRequests <- reason:
	default:
		// The pass that is already pending will read the same databases.
	}
}

func drainTicker(ticker *time.Ticker) {
	for {
		select {
		case <-ticker.C:
		default:
			return
		}
	}
}

func refreshOnce(ctx context.Context, reason string) {
	start := time.Now()

	scanned, updated, err := RunProxyGeoRefreshPass(ctx, 0)
	if err != nil {
		switch {
		case errors.Is(err, ErrProxyGeoRefreshDatabaseNotInitialized):
			log.Warn("Proxy geo refresh skipped: database not initialized", "reason", reason)
		case errors.Is(err, ErrProxyGeoRefreshGeoLiteUnavailable):
			log.Warn("Proxy geo refresh skipped: GeoLite databases unavailable", "reason", reason)
		case errors.Is(err, context.Canceled):
			log.Info("Proxy geo refresh canceled", "reason", reason, "duration", time.Since(start))
		default:
			log.Error("Proxy geo refresh failed", "reason", reason, "error", err)
		}
		return
	}

	log.Info("Proxy geo refresh completed", "reason", reason, "scanned", scanned, "updated", updated, "duration", time.Since(start))
}

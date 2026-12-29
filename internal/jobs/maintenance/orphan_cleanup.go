package maintenance

import (
	"context"
	"errors"
	"time"

	"github.com/charmbracelet/log"

	"maglane/internal/database"
	"maglane/internal/scrapestore"
	"maglane/internal/support"
)

const (
	envCleanupInterval        = "PROXY_ORPHAN_CLEAN_INTERVAL"
	envCleanupIntervalMinutes = "PROXY_ORPHAN_CLEAN_INTERVAL_MINUTES"
	envCleanupMaxRunDuration  = "PROXY_ORPHAN_CLEAN_MAX_RUN_DURATION"
	envCleanupRetryInterval   = "PROXY_ORPHAN_CLEAN_RETRY_INTERVAL"

	defaultCleanupMinutes = 60
	defaultCleanupBudget  = 45 * time.Second
	defaultCleanupRetry   = time.Minute
	orphanCleanupLockKey  = "maglane:leader:orphan_cleanup"
)

// CleanupStep is a deletion another package owns that each orphan cleanup
// pass runs after its own deletions.
type CleanupStep struct {
	Name string
	Run  func(context.Context) (int64, error)
}

// StartOrphanCleanupRoutine runs the orphan cleanup passes, and the extra
// steps after each pass, on the leader instance until ctx ends.
func StartOrphanCleanupRoutine(ctx context.Context, extra ...CleanupStep) {
	err := support.RunWithLeader(ctx, orphanCleanupLockKey, support.DefaultLeadershipTTL, func(leaderCtx context.Context) {
		runOrphanCleanupLoop(leaderCtx, extra)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("Orphan cleanup routine stopped", "error", err)
	}
}

func runOrphanCleanupLoop(ctx context.Context, extra []CleanupStep) {
	interval := cleanupInterval(envCleanupInterval, envCleanupIntervalMinutes, defaultCleanupMinutes)
	retry := resolveCleanupDuration(envCleanupRetryInterval, defaultCleanupRetry)
	// An orphan-proxy pass can span runs. Its cursor lasts while this instance
	// leads; a new leader starts a new pass.
	var proxyCursor *database.OrphanProxyCleanupCursor
	runOrphanCleanupPasses(ctx, interval, retry, func(ctx context.Context) error {
		return runOrphanCleanup(ctx, extra, &proxyCursor)
	})
}

func runOrphanCleanupPasses(ctx context.Context, interval, retry time.Duration, run func(context.Context) error) {
	for {
		if ctx.Err() != nil {
			return
		}
		delay := interval
		if err := run(ctx); err != nil {
			delay = min(interval, retry)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func cleanupInterval(key, minutesKey string, defaultMinutes int) time.Duration {
	if raw := support.GetEnv(key, ""); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			return parsed
		}
		log.Warn("Invalid "+key+" value, falling back to minutes env", "value", raw)
	}
	minutes := support.GetEnvInt(minutesKey, defaultMinutes)
	if minutes <= 0 {
		minutes = defaultMinutes
	}
	return time.Duration(minutes) * time.Minute
}

func resolveCleanupDuration(env string, fallback time.Duration) time.Duration {
	raw := support.GetEnv(env, fallback.String())
	if duration, err := time.ParseDuration(raw); err == nil && duration > 0 {
		return duration
	}
	log.Warn("Invalid orphan cleanup duration; using default", "env", env, "value", raw, "default", fallback)
	return fallback
}

func runOrphanCleanup(ctx context.Context, extra []CleanupStep, proxyCursor **database.OrphanProxyCleanupCursor) error {
	start := time.Now()
	budget := resolveCleanupDuration(envCleanupMaxRunDuration, defaultCleanupBudget)
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var failures []error

	var proxyRemoved, sourceLinkRemoved, siteRemoved int64

	// Half the budget, so the later steps still run when a pass is long.
	proxyRemoved, err := deleteOrphanProxyPages(ctx, budget/2, proxyCursor, database.DeleteOrphanProxiesPage)
	if err != nil {
		log.Error("Failed to cleanup orphan proxies", "error", err)
		failures = append(failures, err)
	}

	if removed, err := database.DeleteOrphanProxyScrapeSiteRelations(ctx); err != nil {
		log.Error("Failed to cleanup orphan proxy scrape-source links", "error", err)
		failures = append(failures, err)
	} else {
		sourceLinkRemoved = removed
		if err := database.ValidateProxyScrapeSiteCascadeConstraints(ctx); err != nil {
			log.Error("Failed to validate proxy scrape-source cascade constraints", "error", err)
			failures = append(failures, err)
		}
	}

	if removed, err := scrapestore.DeleteOrphanScrapeSites(ctx); err != nil {
		log.Error("Failed to cleanup orphan scrape sites", "error", err)
		failures = append(failures, err)
	} else {
		siteRemoved = removed
	}

	for _, step := range extra {
		removed, err := step.Run(ctx)
		if err != nil {
			log.Error("Failed to run cleanup step", "step", step.Name, "error", err)
			failures = append(failures, err)
		} else if removed > 0 {
			log.Info("Cleanup step completed", "step", step.Name, "removed", removed)
		}
	}

	err = errors.Join(failures...)
	support.RecordMaintenanceRun("orphan_cleanup", err)
	if proxyRemoved == 0 && sourceLinkRemoved == 0 && siteRemoved == 0 {
		return err
	}

	log.Info(
		"Orphan cleanup completed",
		"proxies_removed", proxyRemoved,
		"proxy_scrape_source_links_removed", sourceLinkRemoved,
		"scrape_sites_removed", siteRemoved,
		"duration", time.Since(start),
	)
	return err
}

type orphanProxyPageFunc func(context.Context, *database.OrphanProxyCleanupCursor, int) (database.OrphanProxyCleanupPage, error)

// deleteOrphanProxyPages advances the orphan-proxy pass until it ends or the
// phase budget is spent. The cursor keeps the last committed page, so the next
// run resumes there, and the count covers every committed page even when a
// later page fails.
func deleteOrphanProxyPages(ctx context.Context, budget time.Duration, cursor **database.OrphanProxyCleanupCursor, deletePage orphanProxyPageFunc) (int64, error) {
	phaseCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	var removed int64
	for {
		page, err := deletePage(phaseCtx, *cursor, 0)
		if err != nil {
			if ctx.Err() == nil && phaseCtx.Err() != nil {
				// The phase budget ran out mid-page; resume on the next run.
				return removed, nil
			}
			return removed, err
		}
		removed += page.Deleted
		*cursor = page.Next
		if page.Next == nil || phaseCtx.Err() != nil {
			return removed, nil
		}
	}
}

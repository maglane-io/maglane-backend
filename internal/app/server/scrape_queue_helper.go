package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"maglane/internal/database"
	"maglane/internal/domain"
	sitequeue "maglane/internal/jobs/queue/sites"
	"maglane/internal/scrapestore"
)

var updateScrapeSourceSubscriptionSettings = scrapestore.UpdateScrapeSourceSettings

var enqueueScrapeSites = func(sites []domain.ScrapeSite) error {
	return sitequeue.PublicScrapeSiteQueue.AddToQueue(sites)
}
var forceScrapeSite = func(site domain.ScrapeSite) error {
	return sitequeue.PublicScrapeSiteQueue.ForceScrapeSite(site)
}
var getScrapeSchedule = func(ctx context.Context, url, mode string) (time.Time, string, error) {
	return sitequeue.PublicScrapeSiteQueue.GetScrapeSchedule(ctx, url, mode)
}
var getScrapeSourceDetailForUser = database.GetScrapeSiteDetail

var deleteScrapeSiteRelations = scrapestore.DeleteScrapeSiteRelation
var removeScrapeSitesFromQueue = func(sites []domain.ScrapeSite) error {
	return sitequeue.PublicScrapeSiteQueue.RemoveFromQueue(sites)
}
var deleteOrphanScrapeSites = scrapestore.DeleteOrphanScrapeSites

func enqueueScrapeSitesOrRollback(userID uint, sites []domain.ScrapeSite) error {
	if len(sites) == 0 {
		return nil
	}

	if err := enqueueScrapeSites(sites); err != nil {
		if rollbackErr := rollbackScrapeSiteEnqueue(userID, sites); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
		return err
	}

	return nil
}

func rollbackScrapeSiteEnqueue(userID uint, sites []domain.ScrapeSite) error {
	siteIDs := scrapeSiteIDsToIntSlice(sites)
	if len(siteIDs) == 0 {
		return nil
	}

	_, orphanedSites, rollbackErr := deleteScrapeSiteRelations(userID, siteIDs)
	if rollbackErr != nil {
		return fmt.Errorf("rollback scrape-site relations failed: %w", rollbackErr)
	}

	if len(orphanedSites) == 0 {
		return nil
	}

	var cleanupErr error
	if err := removeScrapeSitesFromQueue(orphanedSites); err != nil {
		cleanupErr = errors.Join(cleanupErr, fmt.Errorf("rollback scrape-site queue cleanup failed: %w", err))
	}
	if _, err := deleteOrphanScrapeSites(context.Background()); err != nil {
		cleanupErr = errors.Join(cleanupErr, fmt.Errorf("rollback orphan scrape-site cleanup failed: %w", err))
	}
	return cleanupErr
}

func scrapeSiteIDsToIntSlice(sites []domain.ScrapeSite) []int {
	ids := make([]int, 0, len(sites))
	seen := make(map[uint64]struct{}, len(sites))
	for _, site := range sites {
		if site.ID == 0 {
			continue
		}
		if _, exists := seen[site.ID]; exists {
			continue
		}
		seen[site.ID] = struct{}{}
		ids = append(ids, int(site.ID))
	}
	return ids
}

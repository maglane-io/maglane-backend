package scraper

import (
	"context"
	"testing"
	"time"

	"maglane/internal/domain"
	sitequeue "maglane/internal/jobs/queue/sites"
	"maglane/internal/platform/pg"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

func usePublicScrapeQueue(t *testing.T) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	previous := sitequeue.PublicScrapeSiteQueue
	sitequeue.PublicScrapeSiteQueue = *sitequeue.NewRedisScrapeSiteQueue(client, nil)
	t.Cleanup(func() {
		sitequeue.PublicScrapeSiteQueue = previous
		client.Close()
	})
	return client
}

func claimPublicScrapeSite(t *testing.T) sitequeue.ScrapeSiteJob {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	job, err := sitequeue.PublicScrapeSiteQueue.GetNextScrapeSiteContext(ctx)
	if err != nil {
		t.Fatalf("claim scrape source: %v", err)
	}
	return job
}

func TestWorkerKeepsASourceResubscribedAfterItsLookup(t *testing.T) {
	d := scrapeScheduleFixture(t)
	usePublicScrapeQueue(t)
	site := domain.ScrapeSite{ID: 1, URL: "https://example.com/list"}
	publish := func() {
		if err := sitequeue.PublicScrapeSiteQueue.AddToQueue([]domain.ScrapeSite{site}); err != nil {
			t.Error(err)
		}
	}
	publish()
	job := claimPublicScrapeSite(t)

	// A workspace subscribes to the same scrape site and publishes it right
	// after the worker read that nobody subscribes to it.
	resubscribed := false
	const callback = "test:resubscribe"
	if err := pg.DB.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
		if resubscribed {
			return
		}
		resubscribed = true
		if err := pg.DB.Create(&domain.WorkspaceScrapeSite{WorkspaceID: 1, ScrapeSiteID: site.ID, FetchMode: domain.ScrapeFetchHTTP}).Error; err != nil {
			t.Error(err)
		}
		publish()
	}); err != nil {
		t.Fatal(err)
	}
	d.processScrapeSiteJob(context.Background(), job)
	if !resubscribed {
		t.Fatal("the worker did not look up subscriptions")
	}

	if again := claimPublicScrapeSite(t); again.Site.ID != site.ID || len(again.Schedule.Modes) != 0 {
		t.Fatalf("claimed %+v, want the resubscribed source without earlier progress", again)
	}
}

func TestWorkerRemovesASourceWithoutSubscribers(t *testing.T) {
	d := scrapeScheduleFixture(t)
	client := usePublicScrapeQueue(t)
	if err := sitequeue.PublicScrapeSiteQueue.AddToQueue([]domain.ScrapeSite{{ID: 1, URL: "https://example.com/list"}}); err != nil {
		t.Fatal(err)
	}
	d.processScrapeSiteJob(context.Background(), claimPublicScrapeSite(t))
	if count, err := sitequeue.PublicScrapeSiteQueue.GetScrapeSiteCount(); err != nil || count != 0 {
		t.Fatalf("queued sources = %d (err %v), want 0", count, err)
	}
	keys, err := client.Keys(context.Background(), "scrapesite*:https://example.com/list").Result()
	if err != nil || len(keys) != 0 {
		t.Fatalf("runtime keys left behind: %v (err %v)", keys, err)
	}
}

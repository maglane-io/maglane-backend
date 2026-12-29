package scrapestore

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"maglane/internal/domain"
)

func managedByOf(t *testing.T, db *gorm.DB, workspaceID uint, siteID uint64) (string, bool) {
	t.Helper()
	var sub domain.WorkspaceScrapeSite
	err := db.Where("workspace_id = ? AND scrape_site_id = ?", workspaceID, siteID).Take(&sub).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	return sub.ManagedBy, true
}

func TestManagedSourcesLeaveManualSubscriptionsAndShareTheTransaction(t *testing.T) {
	db, manualSite, _, _ := setupScrapeSourceTags(t)
	const manager = domain.ScrapeSourceManagedBySearXNG

	var hookSites []domain.ScrapeSite
	saved, err := SaveManagedScrapingSources(context.Background(), 1, []string{manualSite.URL, "https://managed.test/proxies"}, domain.ScrapeFetchHTTP, nil, manager,
		func(_ *gorm.DB, sites []domain.ScrapeSite) error {
			hookSites = sites
			return nil
		})
	if err != nil || len(saved) != 1 || len(hookSites) != 1 || hookSites[0].ID != saved[0].ID {
		t.Fatalf("managed save: saved=%v hook=%v err=%v", saved, hookSites, err)
	}
	managedSite := saved[0]
	if got, ok := managedByOf(t, db, 1, managedSite.ID); !ok || got != manager {
		t.Fatalf("new subscription managed_by = %q (exists %v), want %q", got, ok, manager)
	}
	if got, ok := managedByOf(t, db, 1, manualSite.ID); !ok || got != "" {
		t.Fatalf("existing manual subscription managed_by = %q (exists %v), want it untouched", got, ok)
	}

	boom := errors.New("provenance write failed")
	if _, err := SaveManagedScrapingSources(context.Background(), 1, []string{"https://rolled-back.test/proxies"}, domain.ScrapeFetchHTTP, nil, manager,
		func(*gorm.DB, []domain.ScrapeSite) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("hook error = %v, want %v", err, boom)
	}
	var rolledBack int64
	if err := db.Model(&domain.ScrapeSite{}).Where("url = ?", "https://rolled-back.test/proxies").Count(&rolledBack).Error; err != nil || rolledBack != 0 {
		t.Fatalf("failed hook kept the scrape site: count=%d err=%v", rolledBack, err)
	}

	if _, err := DeleteManagedScrapeSiteRelations(context.Background(), 1, []uint64{managedSite.ID}, manager,
		func(*gorm.DB, []uint64) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("delete hook error = %v, want %v", err, boom)
	}
	if _, ok := managedByOf(t, db, 1, managedSite.ID); !ok {
		t.Fatal("failed delete hook still removed the managed subscription")
	}

	var deleted []uint64
	orphans, err := DeleteManagedScrapeSiteRelations(context.Background(), 1, []uint64{manualSite.ID, managedSite.ID}, manager,
		func(_ *gorm.DB, ids []uint64) error {
			deleted = slices.Clone(ids)
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(deleted, []uint64{managedSite.ID}) {
		t.Fatalf("deleted = %v, want only the managed site %d", deleted, managedSite.ID)
	}
	if _, ok := managedByOf(t, db, 1, manualSite.ID); !ok {
		t.Fatal("managed delete removed a manual subscription")
	}
	if len(orphans) != 1 || orphans[0].ID != managedSite.ID {
		t.Fatalf("orphans = %v, want the managed site %d", orphans, managedSite.ID)
	}
}

func TestManagedSourcesRollBackWhenCanceledInTheTransaction(t *testing.T) {
	db, _, _, _ := setupScrapeSourceTags(t)
	const url = "https://canceled.test/proxies"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := SaveManagedScrapingSources(ctx, 1, []string{url}, domain.ScrapeFetchHTTP, nil, domain.ScrapeSourceManagedBySearXNG,
		func(*gorm.DB, []domain.ScrapeSite) error {
			cancel()
			return nil
		})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled save error = %v, want context.Canceled", err)
	}
	var sites, subscriptions int64
	if err := db.Model(&domain.ScrapeSite{}).Where("url = ?", url).Count(&sites).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&domain.WorkspaceScrapeSite{}).Where("managed_by <> ''").Count(&subscriptions).Error; err != nil {
		t.Fatal(err)
	}
	if sites != 0 || subscriptions != 0 {
		t.Fatalf("canceled save kept %d sites and %d subscriptions", sites, subscriptions)
	}
}

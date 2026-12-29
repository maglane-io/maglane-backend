package database

import (
	"context"
	"testing"

	"maglane/internal/domain"
)

func TestDeleteOrphanProxyScrapeSiteRelations(t *testing.T) {
	db := setupProxyAccessStorage(t)
	if err := db.AutoMigrate(&domain.ScrapeSite{}, &domain.ProxyScrapeSite{}); err != nil {
		t.Fatalf("migrate schema: %v", err)
	}

	proxy := domain.Proxy{ID: 1, Port: 8080, Country: "N/A", EstimatedType: "N/A"}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatalf("create proxy: %v", err)
	}
	source := domain.ScrapeSite{ID: 10, URL: "https://example.com/proxies"}
	if err := db.Create(&source).Error; err != nil {
		t.Fatalf("create source: %v", err)
	}
	links := []domain.ProxyScrapeSite{
		{ProxyID: 1, ScrapeSiteID: 10},
		{ProxyID: 2, ScrapeSiteID: 10},
		{ProxyID: 1, ScrapeSiteID: 11},
	}
	if err := db.Create(&links).Error; err != nil {
		t.Fatalf("create source links: %v", err)
	}

	removed, err := DeleteOrphanProxyScrapeSiteRelations(context.Background())
	if err != nil {
		t.Fatalf("delete orphan source links: %v", err)
	}
	if removed != 2 {
		t.Fatalf("removed links = %d, want 2", removed)
	}

	var remaining []domain.ProxyScrapeSite
	if err := db.Find(&remaining).Error; err != nil {
		t.Fatalf("load remaining source links: %v", err)
	}
	if len(remaining) != 1 || remaining[0].ProxyID != 1 || remaining[0].ScrapeSiteID != 10 {
		t.Fatalf("remaining links = %#v, want proxy 1/source 10 only", remaining)
	}
}

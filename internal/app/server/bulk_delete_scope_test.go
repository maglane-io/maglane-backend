package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"
	workspaces "maglane/internal/workspace"
)

// A bulk delete with a missing or misspelled scope must not fall back to
// deleting everything in the workspace.
func TestBulkDeletesRequireAnExplicitScope(t *testing.T) {
	for _, target := range []struct {
		name    string
		handler http.HandlerFunc
		idsKey  string
		model   any
	}{
		{"proxies", deleteProxies, "proxies", &domain.ManagedProxy{}},
		{"scrape sources", deleteScrapingSources, "scrapeSources", &domain.WorkspaceScrapeSite{}},
	} {
		for _, test := range []struct {
			name, body string
			status     int
			remaining  int64
		}{
			{"null", `null`, http.StatusBadRequest, 2},
			{"empty object", `{}`, http.StatusBadRequest, 2},
			{"missing scope", `{"IDS":[1]}`, http.StatusBadRequest, 2},
			{"misspelled scope", `{"IDS":[1],"scope":"selectd"}`, http.StatusBadRequest, 2},
			{"wrong case", `{"IDS":[1],"scope":"Selected"}`, http.StatusBadRequest, 2},
			{"nothing selected", `{"IDS":[],"scope":"selected"}`, http.StatusBadRequest, 2},
			{"selected", `{"IDS":[1],"scope":"selected"}`, http.StatusOK, 1},
			{"ID array", `[1]`, http.StatusOK, 1},
			{"all", `{"IDS":[],"scope":"all"}`, http.StatusOK, 0},
		} {
			t.Run(target.name+"/"+test.name, func(t *testing.T) {
				seedBulkDeleteScope(t)
				body := strings.ReplaceAll(test.body, "IDS", target.idsKey)
				request := httptest.NewRequest(http.MethodDelete, "/", strings.NewReader(body))
				request = request.WithContext(context.WithValue(request.Context(), workspaceContextKey{}, workspaces.WorkspaceAccess{WorkspaceID: 1}))
				response := httptest.NewRecorder()
				target.handler(response, request)

				var remaining int64
				if err := pg.DB.Model(target.model).Where("workspace_id = ?", 1).Count(&remaining).Error; err != nil {
					t.Fatal(err)
				}
				if response.Code != test.status || remaining != test.remaining {
					t.Fatalf("status=%d remaining=%d, want %d and %d; body=%s", response.Code, remaining, test.status, test.remaining, response.Body)
				}
			})
		}
	}
}

// seedBulkDeleteScope gives two workspaces the same two proxies and sources, so
// deleting them from the first leaves no orphan to remove from the Redis queues.
func seedBulkDeleteScope(t *testing.T) {
	t.Helper()
	db := testdb.OpenSQLite(t)
	original := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = original })

	create := func(value any) {
		t.Helper()
		if err := db.Create(value).Error; err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 2; id++ {
		create(&domain.Proxy{ID: id, IP: "198.51.100.1", Port: uint16(8000 + id), Country: "N/A", EstimatedType: "N/A"})
		create(&domain.ScrapeSite{ID: id, URL: "https://example.test/" + string(rune('a'+id))})
	}
	for workspaceID := uint(1); workspaceID <= 2; workspaceID++ {
		create(&domain.Workspace{ID: workspaceID, Name: "W"})
		for id := uint64(1); id <= 2; id++ {
			create(&domain.ManagedProxy{WorkspaceID: workspaceID, ProxyID: id})
			create(&domain.WorkspaceScrapeSite{WorkspaceID: workspaceID, ScrapeSiteID: id})
			create(&domain.WorkspaceScrapeSourceStat{WorkspaceID: workspaceID, ScrapeSiteID: id})
		}
	}
}

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/rotatortraffic"
	testdb "maglane/internal/testkit/db"
	workspaces "maglane/internal/workspace"
)

func TestGetRotatorTraffic(t *testing.T) {
	db := testdb.OpenSQLite(t)
	if err := db.Create(&domain.Protocol{ID: 1, Name: "http"}).Error; err != nil {
		t.Fatal(err)
	}
	for id := range uint(2) {
		if err := db.Create(&domain.Workspace{ID: id + 1, Name: "W"}).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Omit("Protocol", "ListenProtocol").Create(&domain.RotatingProxy{ID: uint64(id + 1), WorkspaceID: id + 1, Name: "R", InstanceID: "i", ProtocolID: 1, ListenProtocolID: 1, ListenPort: uint16(20000 + id)}).Error; err != nil {
			t.Fatal(err)
		}
	}
	store := rotatortraffic.NewStore(db)
	recorder := rotatortraffic.NewRecorder(store)
	recorder.Begin(1, 1, rotatortraffic.HTTP).Answered(http.StatusNotFound)
	recorder.Begin(2, 2, rotatortraffic.Tunnel).Finish(rotatortraffic.NoProxy)
	if err := recorder.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}

	get := func(routes rotatorTrafficRoutes, workspaceID uint, query string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodGet, "/rotatingProxies/traffic"+query, nil)
		if workspaceID != 0 {
			request = request.WithContext(context.WithValue(request.Context(), workspaceContextKey{}, workspaces.WorkspaceAccess{WorkspaceID: workspaceID}))
		}
		response := httptest.NewRecorder()
		routes.get(response, request)
		return response
	}
	routes := rotatorTrafficRoutes{store: store}
	for query, status := range map[string]int{"": 200, "?hours=24": 200, "?hours=168": 200, "?hours=48": 400, "?hours=x": 400, "?hours=0": 400} {
		if got := get(routes, 1, query).Code; got != status {
			t.Errorf("%q: status %d, want %d", query, got, status)
		}
	}
	if got := get(routes, 0, "").Code; got != http.StatusUnauthorized {
		t.Errorf("without a workspace: status %d", got)
	}
	if got := get(rotatorTrafficRoutes{}, 1, "").Code; got != http.StatusServiceUnavailable {
		t.Errorf("without a store: status %d", got)
	}

	// The names the frontend reads.
	var body struct {
		From, To, RecentFrom time.Time
		StepSeconds          int
		MonthBytes           *int64
		Series               []struct{ Succeeded, Failed int }
		Rotators             []struct {
			ID            uint64
			Range, Recent struct {
				HTTP, Tunnel *struct{ Succeeded, HTTP4xx, NoProxy, Le100 *int }
			}
		}
	}
	if err := json.Unmarshal(get(routes, 1, "?hours=168").Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.StepSeconds != 6*3600 || body.MonthBytes == nil || len(body.Series) != 1 || body.Series[0].Succeeded != 1 || body.From.IsZero() || body.RecentFrom.IsZero() {
		t.Fatalf("body = %+v", body)
	}
	if len(body.Rotators) != 1 || body.Rotators[0].ID != 1 || body.Rotators[0].Range.Tunnel != nil || *body.Rotators[0].Recent.HTTP.HTTP4xx != 1 || *body.Rotators[0].Range.HTTP.Le100 != 1 {
		t.Fatalf("rotators = %+v", body.Rotators)
	}
}

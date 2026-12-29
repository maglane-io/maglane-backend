package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"maglane/internal/auth"
	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/searxng"
)

func setupSearXNGServerTest(t *testing.T) (adminWS domain.Workspace, userWS domain.Workspace, svc *searxng.Service) {
	t.Helper()
	setupUserRegistrationTestDB(t)
	t.Chdir(t.TempDir())
	t.Setenv("JWT_SECRET", "searxng-route-test-secret")
	t.Setenv("AUTH_REVOCATION_FAIL_OPEN", "true")

	if err := pg.DB.AutoMigrate(
		&domain.Workspace{},
		&domain.WorkspaceMembership{},
		&domain.WorkspaceInvitation{},
		&domain.ProxyTag{},
		&domain.ScrapeSite{},
		&domain.WorkspaceScrapeSite{},
		&domain.WorkspaceScrapeSourceStat{},
		&domain.SearXNGState{},
		&domain.SearXNGDiscoveredSource{},
	); err != nil {
		t.Fatal(err)
	}

	adminUser := domain.User{Email: "admin@searxng.test", Password: "pw", Role: "admin"}
	regularUser := domain.User{Email: "user@searxng.test", Password: "pw", Role: "user"}
	if err := pg.DB.Create(&adminUser).Error; err != nil {
		t.Fatal(err)
	}
	if err := pg.DB.Create(&regularUser).Error; err != nil {
		t.Fatal(err)
	}

	adminWS = domain.Workspace{Name: "Admin Discovery"}
	userWS = domain.Workspace{Name: "User Workspace"}
	if err := pg.DB.Create(&adminWS).Error; err != nil {
		t.Fatal(err)
	}
	if err := pg.DB.Create(&userWS).Error; err != nil {
		t.Fatal(err)
	}
	if err := pg.DB.Create(&domain.WorkspaceMembership{WorkspaceID: adminWS.ID, UserID: adminUser.ID, Role: domain.WorkspaceRoleOwner}).Error; err != nil {
		t.Fatal(err)
	}
	if err := pg.DB.Create(&domain.WorkspaceMembership{WorkspaceID: userWS.ID, UserID: regularUser.ID, Role: domain.WorkspaceRoleOwner}).Error; err != nil {
		t.Fatal(err)
	}

	original := config.GetConfig()
	t.Cleanup(func() {
		_ = config.SetConfig(original)
	})

	svc = searxng.NewService(pg.DB, searxng.ServiceOptions{
		RunWithLock: func(ctx context.Context, _ string, _ time.Duration, run func(context.Context) error) error {
			return run(ctx)
		},
	})
	return adminWS, userWS, svc
}

func TestSearXNGRoutes_RequireAdminRole(t *testing.T) {
	adminWS, _, svc := setupSearXNGServerTest(t)
	mux := http.NewServeMux()
	registerSearXNGRoutes(mux, svc)
	handler := http.StripPrefix("/api", mux)

	endpoints := []struct {
		method  string
		path    string
		adminOK int
	}{
		{http.MethodGet, "/api/plugins/searxng/status", http.StatusOK},
		{http.MethodGet, "/api/plugins/searxng/workspaces", http.StatusOK},
		{http.MethodPost, "/api/plugins/searxng/run", http.StatusBadRequest}, // disabled by default
	}

	for _, ep := range endpoints {
		for _, role := range []string{"", "user", "admin"} {
			req := httptest.NewRequest(ep.method, ep.path, nil)
			if role != "" {
				token, err := auth.GenerateJWT(1, role)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+token)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			want := map[string]int{"": http.StatusUnauthorized, "user": http.StatusForbidden, "admin": ep.adminOK}[role]
			if rec.Code != want {
				t.Fatalf("%s %s role=%q: got %d, want %d (%s)", ep.method, ep.path, role, rec.Code, want, rec.Body.String())
			}

			if role == "admin" && ep.path == "/api/plugins/searxng/workspaces" {
				var list []searxng.EligibleWorkspace
				if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
					t.Fatal(err)
				}
				if len(list) != 1 || list[0].ID != adminWS.ID {
					t.Fatalf("eligible workspaces = %+v, want [%d]", list, adminWS.ID)
				}
			}
		}
	}
}

func TestSaveSettings_ValidatesSearXNGPolicyAndAdminOnlyWorkspace(t *testing.T) {
	adminWS, userWS, _ := setupSearXNGServerTest(t)
	original := config.GetConfig()

	validSearXNG := config.SearXNGPluginConfig{
		Enabled:             true,
		BaseURL:             "http://searxng:8080",
		TargetWorkspaceID:   adminWS.ID,
		Queries:             []string{"proxy list txt"},
		TimeRange:           "week",
		PagesPerQuery:       1,
		IntervalMinutes:     360,
		MaxActiveSources:    100,
		MaxNewSourcesPerRun: 20,
		PruneEmptyFailures:  3,
		PruneAfterHours:     48,
		CooldownHours:       168,
		RequestTimeoutMS:    15000,
		RespectRobots:       false,
	}

	// Non-admin workspace must be rejected with 400.
	badWS := original
	badWS.Plugins.SearXNG = validSearXNG
	badWS.Plugins.SearXNG.TargetWorkspaceID = userWS.ID
	body, _ := json.Marshal(badWS)
	req := httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("non-admin target workspace got %d, want 400: %s", rec.Code, rec.Body.String())
	}

	// Invalid policy (link-local metadata URL) must be rejected with 400.
	badURL := original
	badURL.Plugins.SearXNG = validSearXNG
	badURL.Plugins.SearXNG.BaseURL = "http://169.254.169.254"
	body, _ = json.Marshal(badURL)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("metadata SearXNG URL got %d, want 400: %s", rec.Code, rec.Body.String())
	}

	// Valid admin-only workspace configuration must succeed.
	good := original
	good.Plugins.SearXNG = validSearXNG
	body, _ = json.Marshal(good)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid SearXNG settings got %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if !config.GetConfig().Plugins.SearXNG.Enabled || config.GetConfig().Plugins.SearXNG.TargetWorkspaceID != adminWS.ID || config.GetConfig().Plugins.SearXNG.RespectRobots {
		t.Fatalf("saved SearXNG settings not applied: %+v", config.GetConfig().Plugins.SearXNG)
	}

	// Toggling respect_robots_txt back to true and setting a GitHub token must persist and trim cleanly.
	goodRobots := config.GetConfig()
	goodRobots.Plugins.SearXNG.RespectRobots = true
	goodRobots.Plugins.SearXNG.GitHubToken = "  github_pat_saved_token  "
	body, _ = json.Marshal(goodRobots)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusOK || !config.GetConfig().Plugins.SearXNG.RespectRobots || config.GetConfig().Plugins.SearXNG.GitHubToken != "github_pat_saved_token" {
		t.Fatalf("save SearXNG token/robots got %d, RespectRobots=%v, GitHubToken=%q: %s",
			rec.Code, config.GetConfig().Plugins.SearXNG.RespectRobots, config.GetConfig().Plugins.SearXNG.GitHubToken, rec.Body.String())
	}

	// Reject GitHub token containing control characters / newlines.
	badToken := config.GetConfig()
	badToken.Plugins.SearXNG.GitHubToken = "ghp_abc\r\nX-Injected: 1"
	body, _ = json.Marshal(badToken)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid GitHub token got %d, want 400: %s", rec.Code, rec.Body.String())
	}

	// Older clients omitting respect_robots_txt and github_token inside plugins.searxng keep the saved values.
	var withoutNewFields map[string]any
	body, _ = json.Marshal(config.GetConfig())
	if err := json.Unmarshal(body, &withoutNewFields); err != nil {
		t.Fatal(err)
	}
	delete(withoutNewFields["plugins"].(map[string]any)["searxng"].(map[string]any), "respect_robots_txt")
	delete(withoutNewFields["plugins"].(map[string]any)["searxng"].(map[string]any), "github_token")
	body, _ = json.Marshal(withoutNewFields)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusOK || !config.GetConfig().Plugins.SearXNG.RespectRobots || config.GetConfig().Plugins.SearXNG.GitHubToken != "github_pat_saved_token" {
		t.Fatalf("omitting respect_robots_txt/github_token overwrote saved values: code=%d RespectRobots=%v GitHubToken=%q",
			rec.Code, config.GetConfig().Plugins.SearXNG.RespectRobots, config.GetConfig().Plugins.SearXNG.GitHubToken)
	}

	// The current frontend omits plugins.searxng. Saving other settings must
	// keep the plugin configuration, even after the target workspace gained a
	// non-admin member, because the save does not touch the target.
	regular := domain.User{Email: "late-member@searxng.test", Password: "pw", Role: "user"}
	if err := pg.DB.Create(&regular).Error; err != nil {
		t.Fatal(err)
	}
	if err := pg.DB.Create(&domain.WorkspaceMembership{WorkspaceID: adminWS.ID, UserID: regular.ID, Role: domain.WorkspaceRoleViewer}).Error; err != nil {
		t.Fatal(err)
	}
	var legacy map[string]any
	body, _ = json.Marshal(config.GetConfig())
	if err := json.Unmarshal(body, &legacy); err != nil {
		t.Fatal(err)
	}
	delete(legacy["plugins"].(map[string]any), "searxng")
	body, _ = json.Marshal(legacy)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("settings save without plugins.searxng got %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if kept := config.GetConfig().Plugins.SearXNG; !kept.Enabled || kept.BaseURL != validSearXNG.BaseURL || kept.TargetWorkspaceID != adminWS.ID {
		t.Fatalf("settings save without plugins.searxng changed the plugin: %+v", kept)
	}

	// A blacklisted SearXNG endpoint is rejected like any other configured URL.
	blocked := config.GetConfig()
	blocked.WebsiteBlacklist = append(blocked.WebsiteBlacklist, "searxng")
	body, _ = json.Marshal(blocked)
	req = httptest.NewRequest(http.MethodPost, "/api/saveSettings", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	saveSettings(rec, req)
	if rec.Code != http.StatusBadRequest || !bytes.Contains(rec.Body.Bytes(), []byte("searxng_base_url")) {
		t.Fatalf("blacklisted SearXNG base URL got %d, want 400 naming searxng_base_url: %s", rec.Code, rec.Body.String())
	}
}

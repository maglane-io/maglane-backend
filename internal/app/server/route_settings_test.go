package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"

	gql "github.com/graphql-go/graphql"
	"gorm.io/gorm"

	"maglane/internal/api/dto"
	"maglane/internal/config"
	"maglane/internal/database"
	"maglane/internal/domain"
	gqlschema "maglane/internal/graphql"
	"maglane/internal/jobs/checker/judges"
	"maglane/internal/judgestore"
	"maglane/internal/platform/pg"
	"maglane/internal/workspace"
)

func setupSettingsAPITest(t *testing.T) (uint, uint) {
	t.Helper()
	setupUserRegistrationTestDB(t)
	t.Setenv("JWT_SECRET", "settings-api-test-secret")
	t.Setenv("AUTH_REVOCATION_FAIL_OPEN", "true")
	user, _ := createWorkspaceMiddlewareTestUser(t, "settings@example.test")
	workspace, err := workspace.CreateWorkspace(user.ID, "Shared settings", nil)
	if err != nil {
		t.Fatal(err)
	}
	if user.ID == workspace.ID {
		t.Fatal("test requires distinct account and workspace IDs")
	}
	t.Cleanup(func() { judges.SetWorkspaceJudges(workspace.ID, nil) })
	return user.ID, workspace.ID
}

// Both entry points use the real request decoding, permission checks, and
// persistence path; GraphQL also validates the input against its schema.
func submitSettings(t *testing.T, api string, userID, workspaceID uint, input map[string]any) error {
	t.Helper()
	if api == "GraphQL" {
		schema, err := gqlschema.NewSchema(nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := gqlschema.WithWorkspaceAccess(gqlschema.WithUserID(context.Background(), userID), workspaceID, domain.WorkspaceRoleOwner)
		result := gql.Do(gql.Params{
			Schema: schema, Context: ctx,
			RequestString:  `mutation Update($input: UpdateUserSettingsInput!) { updateUserSettings(input: $input) { timeout retries failureAction judges { url regex } scrapingSources } }`,
			VariableValues: map[string]interface{}{"input": input},
		})
		if len(result.Errors) > 0 {
			return fmt.Errorf("%v", result.Errors)
		}
		return nil
	}
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	request := workspaceMiddlewareTestRequest(t, userID, strconv.FormatUint(uint64(workspaceID), 10))
	request.Method = http.MethodPost
	request.Body = io.NopCloser(bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	withWorkspaceOperator(http.HandlerFunc(saveUserSettings)).ServeHTTP(recorder, request)
	if contentType := recorder.Result().Header.Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("settings response Content-Type = %q", contentType)
	}
	if recorder.Code != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", recorder.Code, recorder.Body.String())
	}
	return nil
}

func TestSettingsAPIsPersistAndPreserveFailureAction(t *testing.T) {
	for _, api := range []string{"REST", "GraphQL"} {
		t.Run(api, func(t *testing.T) {
			userID, workspaceID := setupSettingsAPITest(t)
			if actual := workspace.GetWorkspaceByID(workspaceID).FailureAction; actual != domain.FailureActionPause {
				t.Fatalf("default action = %q", actual)
			}
			name := "failureAction"
			if api == "REST" {
				name = "failure_action"
			}
			for _, action := range []string{domain.FailureActionDelete, domain.FailureActionPause} {
				if err := submitSettings(t, api, userID, workspaceID, map[string]any{name: action}); err != nil {
					t.Fatal(err)
				}
				if actual := workspace.GetWorkspaceByID(workspaceID).FailureAction; actual != action {
					t.Fatalf("action = %q, want %q", actual, action)
				}
				if err := submitSettings(t, api, userID, workspaceID, map[string]any{"timeout": 1234}); err != nil {
					t.Fatal(err)
				}
				if actual := workspace.GetWorkspaceByID(workspaceID).FailureAction; actual != action {
					t.Fatalf("omitted action reset %q to %q", action, actual)
				}
			}
			for _, invalid := range []string{"archive", "DELETE", "remove"} {
				before := workspace.GetWorkspaceByID(workspaceID)
				if err := submitSettings(t, api, userID, workspaceID, map[string]any{name: invalid, "timeout": 4321}); err == nil {
					t.Fatalf("accepted invalid action %q", invalid)
				}
				after := workspace.GetWorkspaceByID(workspaceID)
				if after.FailureAction != before.FailureAction || after.Timeout != before.Timeout {
					t.Fatal("invalid action partially saved settings")
				}
			}
		})
	}
}

func TestSettingsAPIsRefreshWorkspaceJudgeCache(t *testing.T) {
	for _, api := range []string{"REST", "GraphQL"} {
		t.Run(api, func(t *testing.T) {
			userID, workspaceID := setupSettingsAPITest(t)
			judges.AddWorkspaceJudge(workspaceID, &domain.Judge{ID: 999, FullString: "https://old.example.test"}, "old")
			input := map[string]any{"judges": []any{map[string]any{"url": "https://new.example.test", "regex": "new"}}}
			if err := submitSettings(t, api, userID, workspaceID, input); err != nil {
				t.Fatal(err)
			}
			stored := judgestore.GetWorkspaceJudges(workspaceID)
			cached, regex := judges.GetNextJudge(workspaceID, "https")
			if len(stored) != 1 || stored[0].Url != "https://new.example.test" || cached == nil || cached.FullString != stored[0].Url || regex != "new" {
				t.Fatalf("judge update not applied: database=%+v cache=%+v regex=%q", stored, cached, regex)
			}
			if err := submitSettings(t, api, userID, workspaceID, map[string]any{"judges": []any{}}); err != nil {
				t.Fatal(err)
			}
			if cached, _ := judges.GetNextJudge(workspaceID, "https"); cached != nil {
				t.Fatal("cleared judges remain in checker cache")
			}
		})
	}
}

func TestSettingsAPIsRejectInvalidNumbersWithoutSaving(t *testing.T) {
	for _, api := range []string{"REST", "GraphQL"} {
		t.Run(api, func(t *testing.T) {
			userID, workspaceID := setupSettingsAPITest(t)
			for _, field := range []struct {
				name string
				max  int
			}{{"timeout", 65535}, {"retries", 255}, {"autoRemoveFailureThreshold", 255}} {
				for _, value := range []int{-1, field.max + 1} {
					t.Run(fmt.Sprintf("%s=%d", field.name, value), func(t *testing.T) {
						name := field.name
						if api == "REST" && name == "autoRemoveFailureThreshold" {
							name = "auto_remove_failure_threshold"
						}
						before := workspace.GetWorkspaceByID(workspaceID)
						if err := submitSettings(t, api, userID, workspaceID, map[string]any{name: value}); err == nil {
							t.Fatal("invalid number accepted")
						}
						after := workspace.GetWorkspaceByID(workspaceID)
						if before.Timeout != after.Timeout || before.Retries != after.Retries || before.AutoRemoveFailureThreshold != after.AutoRemoveFailureThreshold {
							t.Fatal("rejected input changed persisted settings")
						}
					})
				}
			}
			thresholdName := "autoRemoveFailureThreshold"
			if api == "REST" {
				thresholdName = "auto_remove_failure_threshold"
			}
			for _, values := range [][3]int{{0, 0, 0}, {65535, 255, 255}} {
				if err := submitSettings(t, api, userID, workspaceID, map[string]any{"timeout": values[0], "retries": values[1], thresholdName: values[2]}); err != nil {
					t.Fatal(err)
				}
				actual := workspace.GetWorkspaceByID(workspaceID)
				if int(actual.Timeout) != values[0] || int(actual.Retries) != values[1] || int(actual.AutoRemoveFailureThreshold) != values[2] {
					t.Fatal("valid boundary did not persist")
				}
			}
		})
	}
}

func TestGraphQLRejectsUnsupportedScrapingSourcesInput(t *testing.T) {
	userID, workspaceID := setupSettingsAPITest(t)
	before := workspace.GetWorkspaceByID(workspaceID)
	err := submitSettings(t, "GraphQL", userID, workspaceID, map[string]any{"timeout": 123, "scrapingSources": []any{"https://source.example.test"}})
	if err == nil || !strings.Contains(err.Error(), "scrapingSources") {
		t.Fatalf("expected unsupported-field error, got %v", err)
	}
	if after := workspace.GetWorkspaceByID(workspaceID); after.Timeout != before.Timeout {
		t.Fatal("invalid mutation partially saved")
	}
}

func TestSettingsAPIsRejectBlockedJudges(t *testing.T) {
	withTempServerWorkingDir(t)
	original := config.GetConfig()
	t.Cleanup(func() {
		if err := config.SetConfig(original); err != nil {
			t.Error(err)
		}
	})
	updated := original
	updated.WebsiteBlacklist = []string{"blocked.example.test"}
	if err := config.SetConfig(updated); err != nil {
		t.Fatal(err)
	}
	for _, api := range []string{"REST", "GraphQL"} {
		t.Run(api, func(t *testing.T) {
			userID, workspaceID := setupSettingsAPITest(t)
			before := workspace.GetWorkspaceByID(workspaceID)
			err := submitSettings(t, api, userID, workspaceID, map[string]any{"timeout": 123, "judges": []any{map[string]any{"url": "https://blocked.example.test/judge", "regex": "blocked"}}})
			if err == nil || !strings.Contains(err.Error(), "blocked websites") {
				t.Fatalf("expected blocked-judge error, got %v", err)
			}
			if after := workspace.GetWorkspaceByID(workspaceID); after.Timeout != before.Timeout {
				t.Fatal("blocked judge input partially saved")
			}
		})
	}
}

func TestSettingsAPIsPersistCheckerProfilesAndPreserveOmittedFields(t *testing.T) {
	for _, api := range []string{"REST", "GraphQL"} {
		t.Run(api, func(t *testing.T) {
			userID, workspaceID := setupSettingsAPITest(t)
			if err := pg.DB.AutoMigrate(&domain.ProxyTag{}, &domain.ProxyTagAssignment{}); err != nil {
				t.Fatal(err)
			}
			tag, err := database.CreateProxyTag(workspaceID, "HTTP extra", "#22C55E")
			if err != nil {
				t.Fatal(err)
			}
			defaults := map[string]any{"protocols": []any{"socks5"}, "transport": "tcp", "timeout": 3000, "retries": 0}
			rule := map[string]any{"mode": "add", "protocols": []any{"http"}, "timeout": 1000, "retries": 0}
			var input map[string]any
			if api == "REST" {
				rule["tag_id"] = tag.ID
				input = map[string]any{"checker_settings": map[string]any{"defaults": defaults, "rules": []any{rule}}}
			} else {
				rule["tagId"] = fmt.Sprint(tag.ID)
				input = map[string]any{"checkerSettings": map[string]any{"defaults": defaults, "rules": []any{rule}}}
			}

			if err := submitSettings(t, api, userID, workspaceID, input); err != nil {
				t.Fatal(err)
			}
			before := workspace.GetWorkspaceByID(workspaceID)
			if before.CheckerConfig == nil || len(before.CheckerConfig.Rules) != 1 || before.CheckerConfig.Rules[0].Retries == nil {
				t.Fatal(before.CheckerConfig)
			}
			// Partial legacy settings saves keep all profile selections and overrides.
			if err := submitSettings(t, api, userID, workspaceID, map[string]any{}); err != nil {
				t.Fatal(err)
			}
			after := workspace.GetWorkspaceByID(workspaceID)
			encodedBefore, _ := json.Marshal(before.CheckerConfig)
			encodedAfter, _ := json.Marshal(after.CheckerConfig)
			if !bytes.Equal(encodedBefore, encodedAfter) {
				t.Fatal("omitted profiles changed", string(encodedAfter))
			}
		})
	}
}

// settingsRow is what a settings save may change.
type settingsRow struct {
	settings       dto.UserSettings
	revision, full uint64
	dirty          bool
	// The stored columns, which settings shows as the defaults when empty.
	proxyColumns, sourceProxyColumns, sourceColumns domain.StringList
}

func loadSettingsRow(t *testing.T, userID, workspaceID uint) settingsRow {
	t.Helper()
	stored := workspace.GetWorkspaceByID(workspaceID)
	preference := workspace.GetWorkspaceMemberPreference(workspaceID, userID)
	return settingsRow{
		settings: stored.ToUserSettings(judgestore.GetWorkspaceJudges(workspaceID), nil, preference),
		revision: stored.CheckerRevision, full: stored.CheckerFullRevision, dirty: stored.CheckerDirty,
		proxyColumns: preference.ProxyListColumns, sourceProxyColumns: preference.ScrapeSourceProxyColumns, sourceColumns: preference.ScrapeSourceListColumns,
	}
}

// saveBaseSettings gives a workspace values that differ from every zero value,
// with its checker state applied.
func saveBaseSettings(t *testing.T, userID, workspaceID uint) settingsRow {
	t.Helper()
	if err := submitSettings(t, "REST", userID, workspaceID, map[string]any{
		"http_protocol": true, "https_protocol": true, "socks4_protocol": true, "socks5_protocol": true,
		"timeout": 2000, "retries": 3, "UseHttpsForSocks": true, "transport_protocol": "tcp",
		"auto_remove_failing_proxies": true, "auto_remove_failure_threshold": 7, "failure_action": domain.FailureActionDelete,
		"judges":             []any{map[string]any{"url": "https://one.example.test", "regex": "1"}, map[string]any{"url": "https://two.example.test", "regex": "2"}},
		"proxy_list_columns": []any{"alive"}, "scrape_source_proxy_columns": []any{"alive"}, "scrape_source_list_columns": []any{"url"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.DB.Model(&domain.Workspace{}).Where("id = ?", workspaceID).Update("checker_dirty", false).Error; err != nil {
		t.Fatal(err)
	}
	return loadSettingsRow(t, userID, workspaceID)
}

// A save must have the effect of the fields it was given and no other, and the
// same effect through both APIs.
func TestSettingsAPIsSaveOnlyTheSuppliedField(t *testing.T) {
	checkerSettings := map[string]any{"defaults": map[string]any{"protocols": []any{"socks5"}, "transport": "tcp", "timeout": 3000, "retries": 1}, "rules": []any{}}
	for _, test := range []struct {
		rest, graphql string
		value         any
		// checker is whether the field belongs to the checker state, which
		// a save then invalidates.
		checker bool
		// unchanged marks a value that must not change anything.
		unchanged bool
	}{
		{rest: "checker_settings", graphql: "checkerSettings", value: checkerSettings, checker: true},
		{rest: "http_protocol", graphql: "httpProtocol", value: false, checker: true},
		{rest: "https_protocol", graphql: "httpsProtocol", value: false, checker: true},
		{rest: "socks4_protocol", graphql: "socks4Protocol", value: false, checker: true},
		{rest: "socks5_protocol", graphql: "socks5Protocol", value: false, checker: true},
		{rest: "timeout", graphql: "timeout", value: 1234, checker: true},
		{rest: "retries", graphql: "retries", value: 0, checker: true},
		{rest: "UseHttpsForSocks", graphql: "useHttpsForSocks", value: false, checker: true},
		{rest: "transport_protocol", graphql: "transportProtocol", value: "quic", checker: true},
		{rest: "auto_remove_failing_proxies", graphql: "autoRemoveFailingProxies", value: false, checker: true},
		{rest: "auto_remove_failure_threshold", graphql: "autoRemoveFailureThreshold", value: 0, checker: true},
		{rest: "failure_action", graphql: "failureAction", value: domain.FailureActionPause, checker: true},
		{rest: "judges", graphql: "judges", value: []any{map[string]any{"url": "https://two.example.test", "regex": "new"}}, checker: true},
		{rest: "judges", graphql: "judges", value: []any{}, checker: true},
		{rest: "proxy_list_columns", graphql: "proxyListColumns", value: []any{"ip"}},
		{rest: "proxy_list_columns", graphql: "proxyListColumns", value: []any{}},
		{rest: "scrape_source_proxy_columns", graphql: "scrapeSourceProxyColumns", value: []any{"ip"}},
		{rest: "scrape_source_proxy_columns", graphql: "scrapeSourceProxyColumns", value: []any{}},
		{rest: "scrape_source_list_columns", graphql: "scrapeSourceListColumns", value: []any{"health"}},
		{rest: "scrape_source_list_columns", graphql: "scrapeSourceListColumns", value: []any{}},
		{unchanged: true},
	} {
		saved := map[string]settingsRow{}
		for api, name := range map[string]string{"REST": test.rest, "GraphQL": test.graphql} {
			t.Run(fmt.Sprintf("%s %s=%v", api, name, test.value), func(t *testing.T) {
				userID, workspaceID := setupSettingsAPITest(t)
				before := saveBaseSettings(t, userID, workspaceID)
				input := map[string]any{}
				if !test.unchanged {
					input[name] = test.value
				}
				if err := submitSettings(t, api, userID, workspaceID, input); err != nil {
					t.Fatal(err)
				}
				after := loadSettingsRow(t, userID, workspaceID)
				if reflect.DeepEqual(before, after) != test.unchanged {
					t.Fatalf("before %+v, after %+v", before, after)
				}
				if after.dirty != test.checker || (after.revision != before.revision) != test.checker {
					t.Fatalf("checker state: dirty %v, revision %d to %d; want a change: %v", after.dirty, before.revision, after.revision, test.checker)
				}
				saved[api] = after
			})
		}
		if !reflect.DeepEqual(saved["REST"], saved["GraphQL"]) {
			t.Errorf("%s: REST saved %+v, GraphQL saved %+v", test.graphql, saved["REST"], saved["GraphQL"])
		}
	}
}

// GraphQL treats null like an omitted field, not like an empty list.
func TestGraphQLNullSettingsAreNotSupplied(t *testing.T) {
	userID, workspaceID := setupSettingsAPITest(t)
	before := saveBaseSettings(t, userID, workspaceID)
	input := map[string]any{}
	for _, name := range []string{
		"checkerSettings", "transportProtocol", "httpProtocol", "httpsProtocol", "socks4Protocol", "socks5Protocol", "timeout", "retries", "useHttpsForSocks",
		"autoRemoveFailingProxies", "autoRemoveFailureThreshold", "failureAction", "judges", "proxyListColumns", "scrapeSourceProxyColumns", "scrapeSourceListColumns",
	} {
		input[name] = nil
	}
	if err := submitSettings(t, "GraphQL", userID, workspaceID, input); err != nil {
		t.Fatal(err)
	}
	if after := loadSettingsRow(t, userID, workspaceID); !reflect.DeepEqual(before, after) {
		t.Fatalf("null values changed settings: before %+v, after %+v", before, after)
	}
}

// Another request may commit while a GraphQL save is on its way to the
// workspace lock. The save must not write that request's fields back.
func TestGraphQLSettingsSaveKeepsConcurrentEdits(t *testing.T) {
	userID, workspaceID := setupSettingsAPITest(t)
	saveBaseSettings(t, userID, workspaceID)
	edited := false
	const callback = "test:concurrent_edit"
	if err := pg.DB.Callback().Query().After("gorm:query").Register(callback, func(db *gorm.DB) {
		if _, reading := db.Statement.Dest.(*domain.Workspace); edited || !reading {
			return
		}
		edited = true
		other := db.Session(&gorm.Session{NewDB: true})
		if err := other.Model(&domain.Workspace{}).Where("id = ?", workspaceID).
			Updates(map[string]any{"retries": 9, "failure_action": domain.FailureActionPause}).Error; err != nil {
			t.Error(err)
		}
		if err := other.Where("workspace_id = ? AND regex = ?", workspaceID, "2").Delete(&domain.WorkspaceJudge{}).Error; err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := submitSettings(t, "GraphQL", userID, workspaceID, map[string]any{"timeout": 1234}); err != nil {
		t.Fatal(err)
	}
	if !edited {
		t.Fatal("the concurrent edit did not run")
	}
	if after := loadSettingsRow(t, userID, workspaceID).settings; after.Timeout != 1234 || after.Retries != 9 || after.FailureAction != domain.FailureActionPause || len(after.SimpleUserJudges) != 1 {
		t.Fatalf("the save undid a concurrent edit: %+v", after)
	}
}

func TestGraphQLSettingsSaveSurvivesAFailedJudgeRead(t *testing.T) {
	userID, workspaceID := setupSettingsAPITest(t)
	before := saveBaseSettings(t, userID, workspaceID)
	const callback = "test:judge_read"
	failed := false
	if err := pg.DB.Callback().Row().Before("gorm:row").Register(callback, func(db *gorm.DB) {
		if db.Statement.Table == "user_judges" {
			failed = true
			_ = db.AddError(errors.New("connection reset"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	err := submitSettings(t, "GraphQL", userID, workspaceID, map[string]any{"proxyListColumns": []any{"ip"}})
	if removeErr := pg.DB.Callback().Row().Remove(callback); removeErr != nil {
		t.Fatal(removeErr)
	}
	if err != nil || !failed {
		t.Fatalf("save error = %v, judge read failed = %v", err, failed)
	}
	if after := judgestore.GetWorkspaceJudges(workspaceID); !reflect.DeepEqual(after, before.settings.SimpleUserJudges) {
		t.Fatalf("a failed judge read changed the judges from %v to %v", before.settings.SimpleUserJudges, after)
	}
}

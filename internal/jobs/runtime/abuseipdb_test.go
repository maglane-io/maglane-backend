package runtime

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"maglane/internal/abuseipdb"
	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"
)

func TestAbuseIPDBKeepsStoredReputationWhenTheResponseIsUnusable(t *testing.T) {
	for name, body := range map[string]string{
		"empty response":    `{}`,
		"different address": `{"data":{"ipAddress":"192.0.2.81","abuseConfidenceScore":0}}`,
	} {
		t.Run(name, func(t *testing.T) {
			db := testdb.OpenSQLite(t)
			previous := pg.DB
			pg.DB = db
			t.Cleanup(func() { pg.DB = previous })

			withTempRuntimeWorkingDir(t)
			original := config.GetConfig()
			t.Cleanup(func() {
				if err := config.SetConfig(original); err != nil {
					t.Error(err)
				}
			})
			settings := original
			settings.Plugins.AbuseIPDB = config.AbuseIPDBPluginConfig{Enabled: true, APIKey: "test-key", MaxAgeInDays: 30}
			if err := config.SetConfig(settings); err != nil {
				t.Fatal(err)
			}

			proxy := domain.Proxy{Port: 8080}
			if err := proxy.SetIP("192.0.2.80"); err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&proxy).Error; err != nil {
				t.Fatal(err)
			}
			workspace := domain.Workspace{Name: "Reputation pool"}
			if err := db.Create(&workspace).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Create(&domain.UserProxy{WorkspaceID: workspace.ID, ProxyID: proxy.ID}).Error; err != nil {
				t.Fatal(err)
			}
			checkedAt := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Second)
			if err := abuseipdb.UpsertAbuseIPDBCheck(context.Background(), proxy.ID, abuseipdb.CheckResult{AbuseConfidenceScore: 87, TotalReports: 12}, checkedAt); err != nil {
				t.Fatal(err)
			}

			requests := 0
			client := abuseipdb.Client{HTTPClient: &http.Client{Transport: ipGeoTransport(func(req *http.Request) (*http.Response, error) {
				requests++
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
			})}}
			wait := runAbuseIPDBOnce(context.Background(), client)

			if requests != 1 {
				t.Fatalf("API requests = %d, want 1", requests)
			}
			var stored domain.AbuseIPDBCheck
			if err := db.Where("proxy_id = ?", proxy.ID).First(&stored).Error; err != nil {
				t.Fatal(err)
			}
			if stored.AbuseConfidenceScore != 87 || stored.TotalReports != 12 || !stored.CheckedAt.Equal(checkedAt) {
				t.Fatalf("stored check = score %d, reports %d, checked %s; want the previous observation", stored.AbuseConfidenceScore, stored.TotalReports, stored.CheckedAt)
			}
			if config.GetConfig().Plugins.AbuseIPDB.LastError == "" {
				t.Fatal("the failed check left no error for the administrator")
			}
			if wait != abuseIPDBNoWorkInterval {
				t.Fatalf("next check in %s, want the failure delay %s", wait, abuseIPDBNoWorkInterval)
			}
		})
	}
}

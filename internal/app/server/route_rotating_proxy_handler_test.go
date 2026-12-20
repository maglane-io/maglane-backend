package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"maglane/internal/api/dto"
	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/rotatingproxy"
	"maglane/internal/support"
	workspaces "maglane/internal/workspace"
)

func TestCreateRotatingProxyFixtureMode(t *testing.T) {
	for _, key := range []string{"APP_ENV", "ENVIRONMENT", "GO_ENV", "MAGLANE_ENV"} {
		t.Setenv(key, "development")
	}
	for _, test := range []struct {
		name                 string
		fixtures             string
		protocol             string
		transport            string
		disableDefaultChecks bool
	}{
		{name: "default starts HTTP listener", protocol: "http", transport: "tcp"},
		{name: "no Default checks still starts HTTP listener", protocol: "http", transport: "tcp", disableDefaultChecks: true},
		{name: "fixture HTTP", fixtures: "true", protocol: "http", transport: "tcp"},
		{name: "fixture SOCKS", fixtures: "true", protocol: "socks5", transport: "tcp"},
		{name: "fixture HTTP3", fixtures: "true", protocol: "http", transport: "http3"},
		{name: "fixture QUIC", fixtures: "true", protocol: "http", transport: "quic"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("DEVELOPMENT_FIXTURES", test.fixtures)
			redis := miniredis.RunT(t)
			t.Setenv("REDIS_URL", "redis://"+redis.Addr())
			_ = support.CloseRedisClient()
			t.Cleanup(func() { _ = support.CloseRedisClient() })
			setupUserRegistrationTestDB(t)
			if err := pg.DB.AutoMigrate(
				&domain.ManagedProxy{}, &domain.RotatingProxy{}, &domain.ProxyLatestStatistic{}, &domain.ProxyCheckerPlan{},
				&domain.AlertRule{}, &domain.AlertDestination{}, &domain.AlertIncident{}, &domain.AlertDelivery{},
			); err != nil {
				t.Fatal(err)
			}
			_, workspace := createWorkspaceMiddlewareTestUser(t, "rotator@example.test")
			if err := pg.DB.Model(&workspace).Update("http_protocol", true).Error; err != nil {
				t.Fatal(err)
			}
			if test.disableDefaultChecks {
				if err := pg.DB.Model(&workspace).Updates(map[string]any{
					"http_protocol": false, "http_s_protocol": false,
					"socks4_protocol": false, "socks5_protocol": false,
				}).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err := pg.DB.Create(&[]domain.Protocol{{Name: "http"}, {Name: "socks5"}}).Error; err != nil {
				t.Fatal(err)
			}

			previous := rotatingproxy.GlobalManager
			rotatingproxy.GlobalManager = rotatingproxy.NewManager()
			t.Cleanup(func() {
				rotatingproxy.GlobalManager.StopAll()
				rotatingproxy.GlobalManager = previous
			})
			body, err := json.Marshal(dto.RotatingProxyCreateRequest{
				Name: "Development rotator", InstanceID: support.GetInstanceID(),
				Protocol: "http", ListenProtocol: test.protocol, ListenTransportProtocol: test.transport,
			})
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/rotating-proxies", bytes.NewReader(body))
			request = request.WithContext(context.WithValue(request.Context(), workspaceContextKey{}, workspaces.WorkspaceAccess{WorkspaceID: workspace.ID}))
			response := httptest.NewRecorder()
			createRotatingProxy(response, request)
			if response.Code != http.StatusCreated {
				t.Fatalf("create: status %d, body %s", response.Code, response.Body.String())
			}
			var created dto.RotatingProxy
			if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}
			if _, err := database.GetRotatingProxyByID(created.ID); err != nil {
				t.Fatalf("rotator configuration was not retained: %v", err)
			}
			address := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(created.ListenPort)))
			if test.fixtures == "" {
				connection, err := net.DialTimeout("tcp", address, time.Second)
				if err != nil {
					t.Fatalf("default mode did not start listener: %v", err)
				}
				_ = connection.Close()
				return
			}

			// Reconciliation must leave API-created fixture rotators offline too.
			rotatingproxy.GlobalManager.Reconcile()
			listener, err := net.Listen("tcp", address)
			if err != nil {
				t.Fatalf("fixture rotator opened a TCP listener: %v", err)
			}
			defer listener.Close()
			packet, err := net.ListenPacket("udp", address)
			if err != nil {
				t.Fatalf("fixture rotator opened a UDP listener: %v", err)
			}
			defer packet.Close()
		})
	}
}

func TestFormatRotatingProxyListenAddress(t *testing.T) {
	testCases := map[string]string{
		"127.0.0.1":     "127.0.0.1:19000",
		"2001:db8::1":   "[2001:db8::1]:19000",
		"[2001:db8::1]": "[2001:db8::1]:19000",
		"":              "19000",
	}

	for host, expected := range testCases {
		if got := formatRotatingProxyListenAddress(host, 19000); got != expected {
			t.Errorf("formatRotatingProxyListenAddress(%q) = %q, want %q", host, got, expected)
		}
	}
}

func TestReplaceRotatorFilters(t *testing.T) {
	setupUserRegistrationTestDB(t)
	if err := pg.DB.AutoMigrate(&domain.RotatingProxy{}); err != nil {
		t.Fatal(err)
	}
	_, workspace := createWorkspaceMiddlewareTestUser(t, "pool-filters@example.test")
	if err := pg.DB.Create(&domain.Protocol{ID: 1, Name: "http"}).Error; err != nil {
		t.Fatal(err)
	}
	r := domain.RotatingProxy{WorkspaceID: workspace.ID, Name: "filtered", ProtocolID: 1, ListenPort: 9001}
	if err := pg.DB.Create(&r).Error; err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{}`, 400}, {`{"filters":null}`, 400}, {`{"filters":{"max_check_age_minutes":0}}`, 400},
		{`{"filters":{"locations":[{"country":"France","ctiy":"Paris"}]}}`, 400},
		{`{"filters":{"has_auth":false,"locations":[{"country":"France","city":"Paris"}]}}`, 204},
	} {
		request := httptest.NewRequest(http.MethodPut, "/", bytes.NewBufferString(tc.body))
		request.SetPathValue("id", strconv.FormatUint(r.ID, 10))
		request = request.WithContext(context.WithValue(request.Context(), workspaceContextKey{}, workspaces.WorkspaceAccess{WorkspaceID: workspace.ID}))
		response := httptest.NewRecorder()
		replaceRotatorFilters(response, request)
		if response.Code != tc.status {
			t.Fatalf("body %s: got %d %s", tc.body, response.Code, response.Body.String())
		}
	}
	saved, err := database.GetRotatingProxyByID(r.ID)
	if err != nil || saved.Filters.HasAuth == nil || *saved.Filters.HasAuth || len(saved.Filters.Locations) != 1 || saved.Filters.Locations[0].City != "paris" {
		t.Fatalf("filters missing after update: %+v %v", saved, err)
	}
}

package scraper

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/support"
)

func TestScraperRequestStrictPublicContext_BlocksPrivateEvenWithOverride(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "true")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("93.184.216.34:8080\n"))
	}))
	defer srv.Close()

	// Normal ScraperRequestContext allows loopback when override is enabled,
	// whereas strict public fetch for discovered sources must still reject it.
	if _, err := ScraperRequestContext(context.Background(), srv.URL, domain.ScrapeFetchHTTP, 5*time.Second); err != nil {
		t.Fatalf("normal scrape request failed with override: %v", err)
	}
	if _, err := ScraperRequestStrictPublicContext(context.Background(), srv.URL, domain.ScrapeFetchHTTP, 5*time.Second); err == nil {
		t.Fatal("strict public scrape request unexpectedly allowed loopback target with override enabled")
	}
}

func TestFilterPublicProxies_DropsReservedAddresses(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "true")
	parsed := support.ParseScrapedTextToIPv4Proxies(strings.Join([]string{
		"93.184.216.34:8080",
		"127.0.0.1:8080",
		"10.0.0.5:3128",
		"169.254.169.254:80",
		"192.168.1.10:1080",
		"172.16.0.4:8888",
		"100.64.0.1:8080",
		"168.63.129.16:80",
		"8.8.8.8:3128",
	}, "\n"))
	if len(parsed) != 9 {
		t.Fatalf("parsed %d proxies, want 9", len(parsed))
	}
	kept, skipped := filterPublicProxies(parsed)
	if skipped != 7 || len(kept) != 2 {
		t.Fatalf("kept=%d skipped=%d, want 2 kept and 7 skipped", len(kept), skipped)
	}
	for _, proxy := range kept {
		if ip := proxy.GetIp(); ip != "93.184.216.34" && ip != "8.8.8.8" {
			t.Fatalf("kept non-public proxy %s", ip)
		}
	}
}

func TestStrictPublicRobotsAndBrowserEgress_BlockPrivateEvenWithOverride(t *testing.T) {
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "true")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("User-agent: *\nAllow: /\n"))
	}))
	defer srv.Close()

	if _, err := CheckRobotsAllowanceStrictPublicContext(context.Background(), srv.URL+"/proxies.txt", 2*time.Second); err == nil {
		t.Fatal("CheckRobotsAllowanceStrictPublic unexpectedly allowed loopback target with override enabled")
	}

	var rejected error
	proxy, err := startBrowserEgressProxyWithPolicy(context.Background(), func(err error) { rejected = err }, true)
	if err != nil {
		t.Fatalf("start strict browser egress proxy: %v", err)
	}
	defer proxy.close()

	proxyURL, err := url.Parse(proxy.address)
	if err != nil {
		t.Fatalf("parse proxy address: %v", err)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	resp, err := client.Get(srv.URL + "/proxies.txt")
	if err != nil {
		t.Fatalf("proxy request error: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("strict browser egress status = %d, want 403", resp.StatusCode)
	}
	if rejected == nil {
		t.Fatal("expected strict browser egress proxy to record rejection")
	}
}

func TestRobotsGuard_PolicyKeyedCacheRedirectBlacklistAndBodyLimit(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ALLOW_PRIVATE_NETWORK_EGRESS", "true")

	// 1. Policy-keyed cache: warm relaxed cache for loopback, then verify
	// strict check still rejects (and never reuses the relaxed entry).
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("User-agent: *\nAllow: /\n"))
	}))
	defer okSrv.Close()

	res, err := CheckRobotsAllowance(okSrv.URL+"/proxies.txt", 2*time.Second)
	if err != nil || !res.Allowed {
		t.Fatalf("relaxed robots check failed: res=%+v err=%v", res, err)
	}
	if _, err := CheckRobotsAllowanceStrictPublicContext(context.Background(), okSrv.URL+"/proxies.txt", 2*time.Second); err == nil {
		t.Fatal("strict robots check unexpectedly passed after relaxed cache warm")
	}
	parsedOK, _ := url.Parse(okSrv.URL)
	if robotsCacheKey(parsedOK, false) == robotsCacheKey(parsedOK, true) {
		t.Fatal("robots cache key must differ between relaxed and strict policies")
	}

	// 2. Oversized robots.txt (> 512 KiB) must enforce Disallow directives in
	// its bounded prefix (RFC 9309 §2.5) rather than discarding them and
	// falling through to a page fetch.
	hugeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("User-agent: *\nDisallow: /\n" + strings.Repeat("# padding-comment-line\n", 30000))) // > 512 KiB
	}))
	defer hugeSrv.Close()

	hugeRes, err := CheckRobotsAllowance(hugeSrv.URL+"/proxies.txt", 2*time.Second)
	if err != nil {
		t.Fatalf("oversized robots.txt prefix parse failed: %v", err)
	}
	if !hugeRes.RobotsFound || hugeRes.Allowed {
		t.Fatalf("oversized robots.txt bypassed Disallow: res=%+v, want RobotsFound=true Allowed=false", hugeRes)
	}

	// 2b. Lease context cancellation must abort an in-flight robots.txt fetch immediately.
	hangStarted := make(chan struct{})
	releaseHang := make(chan struct{})
	hangSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-hangStarted:
		default:
			close(hangStarted)
		}
		select {
		case <-r.Context().Done():
		case <-releaseHang:
		}
	}))
	defer func() {
		close(releaseHang)
		hangSrv.Close()
	}()
	cancelCtx, cancelRobots := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancelRobots()
	if _, err := CheckRobotsAllowanceContext(cancelCtx, hangSrv.URL+"/proxies.txt", 5*time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("robots check with short lease ctx err = %v, want DeadlineExceeded", err)
	}

	// 3. Redirect to a website-blacklisted host must be blocked.
	origCfg := config.GetConfig()
	t.Cleanup(func() { _ = config.SetConfig(origCfg) })
	blockedCfg := origCfg
	blockedCfg.WebsiteBlacklist = []string{"blocked-redirect.example"}
	if err := config.SetConfig(blockedCfg); err != nil {
		t.Fatalf("set config blacklist: %v", err)
	}

	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://blocked-redirect.example/robots.txt", http.StatusFound)
	}))
	defer redirectSrv.Close()

	if _, err := CheckRobotsAllowance(redirectSrv.URL+"/proxies.txt", 2*time.Second); err == nil || !strings.Contains(err.Error(), "blacklist") {
		t.Fatalf("robots redirect to blacklisted host err = %v, want blacklist error", err)
	}
}

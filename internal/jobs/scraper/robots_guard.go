package scraper

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maglane/internal/config"
	"maglane/internal/support"
	"net/http"
	"net/url"
	"time"

	"github.com/temoto/robotstxt"
)

type robotsCacheEntry struct {
	data *robotstxt.RobotsData
}

const (
	robotsCacheTTL         = time.Hour
	maxRobotsResponseBytes = 512 << 10 // 512 KiB per RFC 9309
)

var robotsCache = support.NewExpiryCache[string, robotsCacheEntry](2_000)

type RobotsCheckResult struct {
	Allowed     bool
	RobotsFound bool
}

func CheckRobotsAllowance(targetURL string, timeout time.Duration) (RobotsCheckResult, error) {
	return checkRobotsAllowance(context.Background(), targetURL, timeout, false)
}

func CheckRobotsAllowanceContext(ctx context.Context, targetURL string, timeout time.Duration) (RobotsCheckResult, error) {
	return checkRobotsAllowance(ctx, targetURL, timeout, false)
}

func CheckRobotsAllowanceStrictPublicContext(ctx context.Context, targetURL string, timeout time.Duration) (RobotsCheckResult, error) {
	return checkRobotsAllowance(ctx, targetURL, timeout, true)
}

func checkRobotsAllowance(ctx context.Context, targetURL string, timeout time.Duration, strictPublic bool) (RobotsCheckResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RobotsCheckResult{Allowed: true}, err
	}
	if config.IsWebsiteBlocked(targetURL) {
		return RobotsCheckResult{Allowed: false}, fmt.Errorf("website is blocked: %s", targetURL)
	}

	validationCtx, cancel := context.WithTimeout(ctx, effectiveRobotsTimeout(timeout))
	defer cancel()
	if strictPublic {
		if _, err := support.ValidatePublicOutboundHTTPURLContext(validationCtx, targetURL); err != nil {
			return RobotsCheckResult{Allowed: false}, fmt.Errorf("unsafe robots target: %w", err)
		}
	} else {
		if _, err := support.ValidateOutboundHTTPURLContext(validationCtx, targetURL); err != nil {
			return RobotsCheckResult{Allowed: false}, fmt.Errorf("unsafe robots target: %w", err)
		}
	}

	parsed, err := url.Parse(targetURL)
	if err != nil {
		return RobotsCheckResult{Allowed: true}, fmt.Errorf("parse robots target: %w", err)
	}
	if parsed.Host == "" {
		return RobotsCheckResult{Allowed: true}, fmt.Errorf("parse robots target: missing host in %q", targetURL)
	}

	robotsTimeout := effectiveRobotsTimeout(timeout)

	entry, fetchErr := loadRobotsEntry(ctx, parsed, robotsTimeout, strictPublic)
	if fetchErr != nil {
		return RobotsCheckResult{Allowed: true}, fetchErr
	}
	if entry.data == nil {
		return RobotsCheckResult{Allowed: true, RobotsFound: false}, nil
	}

	group := entry.data.FindGroup(scraperUserAgent)
	if group == nil {
		group = entry.data.FindGroup("*")
	}
	if group == nil {
		return RobotsCheckResult{Allowed: true, RobotsFound: true}, nil
	}

	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}

	return RobotsCheckResult{
		Allowed:     group.Test(path),
		RobotsFound: true,
	}, nil
}

func loadRobotsEntry(ctx context.Context, parsed *url.URL, timeout time.Duration, strictPublic bool) (robotsCacheEntry, error) {
	key := robotsCacheKey(parsed, strictPublic)

	if entry, ok := getCachedRobotsEntry(key); ok {
		return entry, nil
	}

	entry, err := fetchRobotsEntry(ctx, parsed, timeout, strictPublic)
	if err != nil {
		return entry, err
	}

	robotsCache.Set(key, entry, time.Now().Add(robotsCacheTTL))

	return entry, nil
}

func getCachedRobotsEntry(key string) (robotsCacheEntry, bool) {
	return robotsCache.Get(key, time.Now())
}

func PruneRobotsCache(now time.Time) { robotsCache.Prune(now) }

func fetchRobotsEntry(ctx context.Context, parsed *url.URL, timeout time.Duration, strictPublic bool) (robotsCacheEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	robotsURL := robotsURLFor(parsed)

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, robotsURL, nil)
	if err != nil {
		return robotsCacheEntry{}, err
	}
	req.Header.Set("User-Agent", scraperUserAgent)

	client := support.NewRestrictedOutboundHTTPClient(timeout)
	if strictPublic {
		client = support.NewStrictPublicOutboundHTTPClient(timeout)
	}
	client.CheckRedirect = func(redirectReq *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("too many robots.txt redirects")
		}
		target := redirectReq.URL.String()
		if config.IsWebsiteBlocked(target) {
			return fmt.Errorf("robots.txt redirect blocked by website blacklist: %s", target)
		}
		if strictPublic {
			_, err := support.ValidatePublicOutboundHTTPURLContext(redirectReq.Context(), target)
			return err
		}
		_, err := support.ValidateOutboundHTTPURLContext(redirectReq.Context(), target)
		return err
	}

	resp, err := client.Do(req)
	if err != nil {
		return robotsCacheEntry{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= http.StatusBadRequest {
		return robotsCacheEntry{}, nil
	}

	// Per RFC 9309 §2.5, enforce the 512 KiB parsing ceiling by evaluating the
	// bounded prefix rather than discarding directives on overflow.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRobotsResponseBytes+1))
	if err != nil {
		return robotsCacheEntry{}, err
	}
	if len(body) > maxRobotsResponseBytes {
		body = body[:maxRobotsResponseBytes]
		if lastNL := bytes.LastIndexByte(body, '\n'); lastNL >= 0 {
			body = body[:lastNL]
		}
	}

	data, err := robotstxt.FromStatusAndBytes(resp.StatusCode, body)
	if err != nil {
		return robotsCacheEntry{}, err
	}

	return robotsCacheEntry{data: data}, nil
}

func robotsCacheKey(parsed *url.URL, strictPublic bool) string {
	scheme := parsed.Scheme
	if scheme == "" {
		scheme = "https"
	}
	policy := "relaxed"
	if strictPublic {
		policy = "strict"
	}
	return fmt.Sprintf("%s:%s://%s", policy, scheme, parsed.Host)
}

func robotsURLFor(parsed *url.URL) string {
	scheme := parsed.Scheme
	if scheme == "" {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s/robots.txt", scheme, parsed.Host)
}

func effectiveRobotsTimeout(timeout time.Duration) time.Duration {
	robotsTimeout := timeout
	if robotsTimeout <= 0 {
		robotsTimeout = 10 * time.Second
	}
	return robotsTimeout
}

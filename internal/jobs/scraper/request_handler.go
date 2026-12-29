package scraper

import (
	"context"
	"errors"
	"fmt"
	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/support"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-rod/rod/lib/proto"
	"github.com/go-rod/stealth"
)

const (
	scraperUserAgent               = "maglane-scraper/1.0"
	envScraperFallbackMaxBodyBytes = "SCRAPER_FALLBACK_MAX_RESPONSE_BODY_BYTES"
	envScraperCapturedMaxBodyBytes = "SCRAPER_CAPTURED_MAX_RESPONSE_BODY_BYTES"
	defaultScraperFallbackMaxBody  = 8 << 20
	defaultScraperCapturedMaxBody  = 8 << 20
)

func effectiveScrapeTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 30 * time.Second
	}
	return timeout
}

func ScraperRequestContext(parent context.Context, url, mode string, timeout time.Duration) (string, error) {
	return scraperRequestContext(parent, url, mode, timeout, false)
}

// ScraperRequestStrictPublicContext fetches a source using a strict public-only
// outbound guard across initial resolution, dial time, and redirects, ignoring
// ALLOW_PRIVATE_NETWORK_EGRESS. Auto-discovered sources always use this path.
func ScraperRequestStrictPublicContext(parent context.Context, url, mode string, timeout time.Duration) (string, error) {
	return scraperRequestContext(parent, url, mode, timeout, true)
}

func scraperRequestContext(parent context.Context, url, mode string, timeout time.Duration, strictPublic bool) (string, error) {
	ctx, cancel := context.WithTimeout(parent, effectiveScrapeTimeout(timeout))
	defer cancel()
	if !domain.ValidScrapeFetchMode(mode) {
		return "", fmt.Errorf("invalid scrape fetch mode %q", mode)
	}
	if config.IsWebsiteBlocked(url) {
		return "", fmt.Errorf("scrape blocked by website blacklist: %s", url)
	}
	if mode == domain.ScrapeFetchHTTP {
		return fetchDirectContext(ctx, url, strictPublic)
	}
	if strictPublic {
		if _, err := support.ValidatePublicOutboundHTTPURLContext(ctx, url); err != nil {
			return "", err
		}
	} else {
		if _, err := support.ValidateOutboundHTTPURLContext(ctx, url); err != nil {
			return "", err
		}
	}
	return fetchBrowserWithPolicy(ctx, url, sharedBrowser(), strictPublic)
}

func fetchBrowserWithPolicy(ctx context.Context, url string, manager *browserManager, strictPublic bool) (html string, err error) {
	// Rod event setup can panic on a disconnected DevTools socket.
	defer func() {
		if recovered := recover(); recovered != nil {
			html = ""
			err = fmt.Errorf("%w: %v", errBrowserUnavailable, recovered)
		} else if isConnClosed(err) {
			err = fmt.Errorf("%w: %v", errBrowserUnavailable, err)
		}
	}()
	instance, release, err := manager.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	var guardMu sync.Mutex
	var guardErr error
	reject := func(e error) {
		guardMu.Lock()
		if guardErr == nil {
			guardErr = e
		}
		guardMu.Unlock()
	}
	// Apply scrape rejections after browser cleanup, so only DevTools errors
	// from browser operations can invalidate the shared instance.
	defer func() {
		guardMu.Lock()
		defer guardMu.Unlock()
		if guardErr != nil {
			html = ""
			err = guardErr
		}
	}()
	egress, err := startBrowserEgressProxyWithPolicy(ctx, reject, strictPublic)
	if err != nil {
		return "", fmt.Errorf("%w: start browser egress proxy: %v", errBrowserUnavailable, err)
	}
	defer egress.close()
	session := instance.browser.Context(ctx)
	created, err := (proto.TargetCreateBrowserContext{
		ProxyServer: egress.address, ProxyBypassList: "<-loopback>",
	}).Call(session)
	if err != nil {
		manager.invalidate(instance)
		return "", fmt.Errorf("%w: create browser context: %v", errBrowserUnavailable, err)
	}
	session.BrowserContextID = created.BrowserContextID
	// Dispose the complete context with a fresh, bounded deadline, even when the
	// navigation deadline expired. No page recycling or shared cookie state.
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), browserCleanupTimeout)
		defer cancel()
		if closeErr := session.Context(cleanupCtx).Close(); closeErr != nil {
			manager.invalidate(instance)
		}
		if isConnClosed(err) {
			manager.invalidate(instance)
		}
	}()
	page, err := stealth.Page(session)
	if err != nil {
		return "", fmt.Errorf("%w: create page: %v", errBrowserUnavailable, err)
	}
	if err := (proto.BrowserSetDownloadBehavior{Behavior: proto.BrowserSetDownloadBehaviorBehaviorDeny, BrowserContextID: session.BrowserContextID}).Call(session); err != nil {
		return "", fmt.Errorf("%w: disable downloads: %v", errBrowserUnavailable, err)
	}
	if err := (proto.FetchEnable{Patterns: []*proto.FetchRequestPattern{{URLPattern: "http://*"}, {URLPattern: "https://*"}}}).Call(page); err != nil {
		return "", fmt.Errorf("%w: enable request guard: %v", errBrowserUnavailable, err)
	}

	eventCtx, cancelEvents := context.WithCancel(ctx)
	waitEvents := page.Context(eventCtx).EachEvent(
		func(e *proto.FetchRequestPaused) {
			if e == nil || e.Request == nil {
				return
			}
			requestErr := error(nil)
			if config.IsWebsiteBlocked(e.Request.URL) {
				requestErr = fmt.Errorf("browser request blocked by website blacklist")
			} else if strictPublic {
				_, requestErr = support.ValidatePublicOutboundHTTPLiteral(e.Request.URL)
			} else {
				// The egress proxy validates DNS results when it connects. Keep
				// DNS failures local to a resource instead of rejecting the page.
				_, requestErr = support.ValidateOutboundHTTPLiteral(e.Request.URL)
			}
			if requestErr != nil {
				reject(requestErr)
				_ = (proto.FetchFailRequest{RequestID: e.RequestID, ErrorReason: proto.NetworkErrorReasonAccessDenied}).Call(page)
				_ = page.StopLoading()
				return
			}
			if e := (proto.FetchContinueRequest{RequestID: e.RequestID}).Call(page); e != nil {
				reject(e)
			}
		},
		func(e *proto.NetworkResponseReceived) {
			if e.FrameID != page.FrameID || e.Type != proto.NetworkResourceTypeDocument {
				return
			}
			if e.Response.Status >= 400 {
				var retryAfter string
				for name, value := range e.Response.Headers {
					if strings.EqualFold(name, "Retry-After") {
						retryAfter = value.Str()
						break
					}
				}
				reject(&scrapeHTTPStatusError{code: e.Response.Status, retryAfter: parseScrapeRetryAfter(retryAfter, time.Now())})
			}
		},
	)
	eventsDone := make(chan struct{})
	go func() { defer close(eventsDone); waitEvents() }()
	// Keep interception running through load, scripts and DOM extraction. Stopping
	// on the first response leaves later browser requests paused indefinitely.
	defer func() {
		cancelEvents()
		<-eventsDone
	}()
	waitIdle := page.WaitRequestIdle(300*time.Millisecond, nil, nil, nil)
	if err := page.Navigate(url); err != nil {
		return "", err
	}
	if err := page.WaitLoad(); err != nil {
		return "", err
	}
	waitIdle()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	html, err = page.HTML()
	if err == nil && int64(len(html)) > scraperCapturedMaxResponseBodyBytes() {
		return "", fmt.Errorf("rendered HTML exceeds response body limit")
	}
	return html, err
}

var directHTTPClient = func() *http.Client {
	client := support.NewRestrictedOutboundHTTPClient(0)
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("too many redirects")
		}
		if config.IsWebsiteBlocked(req.URL.String()) {
			return fmt.Errorf("redirect blocked by website blacklist")
		}
		_, err := support.ValidateOutboundHTTPURLContext(req.Context(), req.URL.String())
		return err
	}
	return client
}()

type scrapeHTTPStatusError struct {
	code       int
	retryAfter time.Time
}

func (e *scrapeHTTPStatusError) Error() string {
	message := fmt.Sprintf("source returned HTTP %d", e.code)
	if !e.retryAfter.IsZero() {
		message += "; provider requested no retry before " + e.retryAfter.UTC().Format(time.RFC3339)
	}
	return message
}

// Local browser failures leave the fetch pending. Upstream errors, including
// timeouts and HTTP 429/5xx, complete an attempt and use the normal interval.
func isScrapeDeferred(err error) bool {
	return errors.Is(err, errBrowserBusy) || errors.Is(err, errBrowserUnavailable)
}

func parseScrapeRetryAfter(raw string, now time.Time) time.Time {
	raw = strings.TrimSpace(raw)
	if seconds, err := strconv.ParseUint(raw, 10, 64); err == nil {
		// Reject values that cannot be represented as a Go duration.
		if seconds > uint64(math.MaxInt64/int64(time.Second)) {
			return time.Time{}
		}
		return now.Add(time.Duration(seconds) * time.Second)
	}
	if deadline, err := http.ParseTime(raw); err == nil && deadline.After(now) {
		return deadline
	}
	return time.Time{}
}

func fetchDirectContext(ctx context.Context, url string, strictPublic bool) (string, error) {
	if config.IsWebsiteBlocked(url) {
		return "", fmt.Errorf("scrape blocked by website blacklist: %s", url)
	}
	var (
		validatedURL interface{ String() string }
		err          error
		client       *http.Client
	)
	if strictPublic {
		validatedURL, err = support.ValidatePublicOutboundHTTPURLContext(ctx, url)
		if err != nil {
			return "", fmt.Errorf("unsafe HTTP target: %w", err)
		}
		strictClient := support.NewStrictPublicOutboundHTTPClient(0)
		strictClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("too many redirects")
			}
			if config.IsWebsiteBlocked(req.URL.String()) {
				return fmt.Errorf("redirect blocked by website blacklist")
			}
			_, err := support.ValidatePublicOutboundHTTPURLContext(req.Context(), req.URL.String())
			return err
		}
		defer strictClient.CloseIdleConnections()
		client = strictClient
	} else {
		validatedURL, err = support.ValidateOutboundHTTPURLContext(ctx, url)
		if err != nil {
			return "", fmt.Errorf("unsafe HTTP target: %w", err)
		}
		client = directHTTPClient
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, validatedURL.String(), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", scraperUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return "", &scrapeHTTPStatusError{code: resp.StatusCode, retryAfter: parseScrapeRetryAfter(resp.Header.Get("Retry-After"), time.Now())}
	}
	body, err := support.ReadAllWithLimit(resp.Body, scraperFallbackMaxResponseBodyBytes())
	if err != nil {
		return "", err
	}
	return string(body), nil
}

func scraperFallbackMaxResponseBodyBytes() int64 {
	limit := support.GetEnvInt(envScraperFallbackMaxBodyBytes, defaultScraperFallbackMaxBody)
	if limit <= 0 {
		limit = defaultScraperFallbackMaxBody
	}
	return int64(limit)
}

func scraperCapturedMaxResponseBodyBytes() int64 {
	limit := support.GetEnvInt(envScraperCapturedMaxBodyBytes, defaultScraperCapturedMaxBody)
	if limit <= 0 {
		limit = defaultScraperCapturedMaxBody
	}
	return int64(limit)
}

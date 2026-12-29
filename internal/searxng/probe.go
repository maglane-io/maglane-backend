package searxng

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/charmbracelet/log"
	"github.com/temoto/robotstxt"

	"maglane/internal/config"
	"maglane/internal/support"
)

const (
	probeUserAgent          = "maglane-scraper/1.0"
	defaultProbeTimeout     = 10 * time.Second
	maxProbeTimeout         = 15 * time.Second
	maxProbeBodyBytes       = 512 << 10 // 512 KiB prefix is enough for raw lists and HTML tables
	minProbeUniquePublicIPs = 3
	maxProbeRobotsBytes     = 512 << 10
	probeRobotsCacheTTL     = time.Hour
	probeRobotsCacheMax     = 512
)

var (
	errProbeWebsiteBlocked = errors.New("searxng: probe target blocked by website blacklist")
	probeIPPortRe          = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\s*:\s*\d{1,5}\b`)
)

// ProbeRequest describes a candidate URL to verify before subscribing it.
type ProbeRequest struct {
	URL           string
	Timeout       time.Duration
	RespectRobots bool
}

// ProbeResult describes whether a candidate URL actually serves valid public
// proxies that Maglane's scraper can extract.
type ProbeResult struct {
	Accepted     bool
	UniqueIPs    int
	RejectReason string
	Transient    bool
}

type CandidateProber interface {
	Probe(ctx context.Context, req ProbeRequest) ProbeResult
}

type HTTPProberOptions struct {
	HTTPClient         *http.Client
	CheckRobots        func(ctx context.Context, targetURL string, timeout time.Duration) (allowed bool, robotsFound bool, err error)
	MinUniquePublicIPs int
	MaxBodyBytes       int64
}

type probeRobotsEntry struct {
	data *robotstxt.RobotsData
}

// HTTPProber fetches a candidate URL over strict-public HTTP (ignoring
// ALLOW_PRIVATE_NETWORK_EGRESS), enforces the website blacklist and optional
// robots.txt check, and verifies that Maglane's proxy parser extracts enough
// distinct public IPv4 proxies before the URL is subscribed.
type HTTPProber struct {
	httpClient   *http.Client
	validateURL  func(ctx context.Context, raw string) error
	checkRobots  func(ctx context.Context, targetURL string, timeout time.Duration) (allowed bool, robotsFound bool, err error)
	minUniqueIPs int
	maxBodyBytes int64
	robotsCache  *support.ExpiryCache[string, probeRobotsEntry]
}

func NewHTTPProber(opts ...HTTPProberOptions) *HTTPProber {
	var opt HTTPProberOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	minIPs := opt.MinUniquePublicIPs
	if minIPs <= 0 {
		minIPs = minProbeUniquePublicIPs
	}
	maxBytes := opt.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = maxProbeBodyBytes
	}
	var cache *support.ExpiryCache[string, probeRobotsEntry]
	if opt.CheckRobots == nil {
		cache = support.NewExpiryCache[string, probeRobotsEntry](probeRobotsCacheMax)
	}
	return &HTTPProber{
		httpClient:   opt.HTTPClient,
		validateURL:  strictPublicValidateURL,
		checkRobots:  opt.CheckRobots,
		minUniqueIPs: minIPs,
		maxBodyBytes: maxBytes,
		robotsCache:  cache,
	}
}

func (p *HTTPProber) Probe(ctx context.Context, probeReq ProbeRequest) ProbeResult {
	if p == nil {
		return ProbeResult{Accepted: true}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return ProbeResult{RejectReason: "probe_canceled", Transient: true}
	}
	rawURL := probeReq.URL
	if config.IsWebsiteBlocked(rawURL) {
		return ProbeResult{RejectReason: "probe_website_blocked"}
	}

	effTimeout := probeReq.Timeout
	if effTimeout <= 0 {
		effTimeout = defaultProbeTimeout
	}
	if effTimeout > maxProbeTimeout {
		effTimeout = maxProbeTimeout
	}

	probeCtx, cancel := context.WithTimeout(ctx, effTimeout)
	defer cancel()

	if p.validateURL != nil {
		if err := p.validateURL(probeCtx, rawURL); err != nil {
			if ctx.Err() != nil {
				return ProbeResult{RejectReason: "probe_canceled", Transient: true}
			}
			if errors.Is(err, support.ErrUnsafeOutboundTarget) {
				return ProbeResult{RejectReason: "probe_unsafe_target"}
			}
			return ProbeResult{RejectReason: "probe_network_error", Transient: true}
		}
	}

	if probeReq.RespectRobots {
		allowed, robotsFound, robotsErr := p.checkRobotsAllowance(probeCtx, rawURL, effTimeout)
		if robotsErr != nil {
			if ctx.Err() != nil {
				return ProbeResult{RejectReason: "probe_canceled", Transient: true}
			}
			if errors.Is(robotsErr, support.ErrUnsafeOutboundTarget) {
				return ProbeResult{RejectReason: "probe_unsafe_target"}
			}
			if errors.Is(robotsErr, errProbeWebsiteBlocked) {
				return ProbeResult{RejectReason: "probe_website_blocked"}
			}
			log.Debug("SearXNG probe robots.txt check failed; continuing", "url", rawURL, "error", robotsErr)
		} else if robotsFound && !allowed {
			return ProbeResult{RejectReason: "probe_robots_blocked"}
		}
	}

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return ProbeResult{RejectReason: "probe_invalid_url"}
	}
	req.Header.Set("User-Agent", probeUserAgent)
	req.Header.Set("Accept", "text/plain, text/html;q=0.9, application/json;q=0.8, */*;q=0.5")

	resp, err := p.client().Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ProbeResult{RejectReason: "probe_canceled", Transient: true}
		}
		if errors.Is(err, errProbeWebsiteBlocked) {
			return ProbeResult{RejectReason: "probe_website_blocked"}
		}
		if errors.Is(err, support.ErrUnsafeOutboundTarget) {
			return ProbeResult{RejectReason: "probe_unsafe_target"}
		}
		return ProbeResult{RejectReason: "probe_network_error", Transient: true}
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests {
		return ProbeResult{RejectReason: "probe_rate_limited", Transient: true}
	}
	if resp.StatusCode >= 500 {
		return ProbeResult{RejectReason: fmt.Sprintf("probe_http_%d", resp.StatusCode), Transient: true}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ProbeResult{RejectReason: fmt.Sprintf("probe_http_%d", resp.StatusCode)}
	}

	if isDisallowedProbeContentType(resp.Header.Get("Content-Type")) {
		return ProbeResult{RejectReason: "probe_disallowed_content_type"}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxBodyBytes))
	if err != nil {
		if ctx.Err() != nil {
			return ProbeResult{RejectReason: "probe_canceled", Transient: true}
		}
		return ProbeResult{RejectReason: "probe_network_error", Transient: true}
	}
	if len(body) == 0 {
		return ProbeResult{RejectReason: "probe_no_proxies"}
	}
	if bytes.IndexByte(body[:min(len(body), 512)], 0) >= 0 {
		return ProbeResult{RejectReason: "probe_binary_body"}
	}

	uniqueIPs := countPublicProxyIPs(string(body), p.minUniqueIPs)
	if uniqueIPs < p.minUniqueIPs {
		return ProbeResult{
			Accepted:     false,
			UniqueIPs:    uniqueIPs,
			RejectReason: "probe_no_proxies",
		}
	}
	return ProbeResult{
		Accepted:  true,
		UniqueIPs: uniqueIPs,
	}
}

func (p *HTTPProber) client() *http.Client {
	if p.httpClient != nil {
		return p.httpClient
	}
	c := support.NewStrictPublicOutboundHTTPClient(0)
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("too many redirects")
		}
		target := req.URL.String()
		if config.IsWebsiteBlocked(target) {
			return errProbeWebsiteBlocked
		}
		_, err := support.ValidatePublicOutboundHTTPURLContext(req.Context(), target)
		return err
	}
	return c
}

func (p *HTTPProber) checkRobotsAllowance(ctx context.Context, targetURL string, timeout time.Duration) (allowed bool, robotsFound bool, err error) {
	if p.checkRobots != nil {
		return p.checkRobots(ctx, targetURL, timeout)
	}
	parsed, err := url.Parse(targetURL)
	if err != nil || parsed.Host == "" {
		return true, false, err
	}
	scheme := parsed.Scheme
	if scheme == "" {
		scheme = "https"
	}
	cacheKey := fmt.Sprintf("strict:%s://%s", scheme, parsed.Host)
	now := time.Now()
	var entry probeRobotsEntry
	if p.robotsCache != nil {
		if cached, ok := p.robotsCache.Get(cacheKey, now); ok {
			entry = cached
			return evalProbeRobots(entry.data, parsed), entry.data != nil, nil
		}
	}

	robotsURL := fmt.Sprintf("%s://%s/robots.txt", scheme, parsed.Host)
	if config.IsWebsiteBlocked(robotsURL) {
		return false, false, errProbeWebsiteBlocked
	}
	if p.validateURL != nil {
		if err := p.validateURL(ctx, robotsURL); err != nil {
			return false, false, err
		}
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, robotsURL, nil)
	if err != nil {
		return true, false, err
	}
	req.Header.Set("User-Agent", probeUserAgent)

	resp, err := p.client().Do(req)
	if err != nil {
		return true, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusBadRequest {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxProbeRobotsBytes+1))
		if readErr != nil {
			return true, false, readErr
		}
		if len(body) > maxProbeRobotsBytes {
			body = body[:maxProbeRobotsBytes]
			if lastNL := bytes.LastIndexByte(body, '\n'); lastNL >= 0 {
				body = body[:lastNL]
			}
		}
		data, parseErr := robotstxt.FromStatusAndBytes(resp.StatusCode, body)
		if parseErr != nil {
			return true, false, parseErr
		}
		entry = probeRobotsEntry{data: data}
	}

	if p.robotsCache != nil {
		p.robotsCache.Set(cacheKey, entry, now.Add(probeRobotsCacheTTL))
	}
	if entry.data == nil {
		return true, false, nil
	}
	return evalProbeRobots(entry.data, parsed), true, nil
}

func evalProbeRobots(data *robotstxt.RobotsData, parsed *url.URL) bool {
	if data == nil {
		return true
	}
	group := data.FindGroup(probeUserAgent)
	if group == nil {
		group = data.FindGroup("*")
	}
	if group == nil {
		return true
	}
	reqPath := parsed.EscapedPath()
	if reqPath == "" {
		reqPath = "/"
	}
	return group.Test(reqPath)
}

func isDisallowedProbeContentType(rawHeader string) bool {
	rawHeader = strings.TrimSpace(rawHeader)
	if rawHeader == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(rawHeader)
	if err != nil {
		mediaType = strings.ToLower(strings.TrimSpace(strings.Split(rawHeader, ";")[0]))
	} else {
		mediaType = strings.ToLower(mediaType)
	}
	switch {
	case strings.HasPrefix(mediaType, "image/"),
		strings.HasPrefix(mediaType, "video/"),
		strings.HasPrefix(mediaType, "audio/"),
		strings.HasPrefix(mediaType, "font/"):
		return true
	case mediaType == "application/pdf",
		mediaType == "application/zip",
		mediaType == "application/gzip",
		mediaType == "application/x-gzip",
		mediaType == "application/x-tar",
		mediaType == "application/x-7z-compressed",
		mediaType == "application/x-rar-compressed",
		mediaType == "application/wasm",
		mediaType == "application/msword",
		strings.HasPrefix(mediaType, "application/vnd.openxmlformats-"):
		return true
	default:
		return false
	}
}

// countPublicProxyIPs extracts IPv4 proxies using the same parser and
// public-only IP filter as Maglane's scraper. It fast-paths literal ip:port
// lists so large raw files confirm in microseconds without HTML DOM parsing,
// and falls back to support.GetProxiesOfHTML for HTML tables and split tokens.
func countPublicProxyIPs(rawBody string, targetUniqueIPs int) int {
	if targetUniqueIPs <= 0 {
		targetUniqueIPs = minProbeUniquePublicIPs
	}

	seenIPs := make(map[string]struct{}, targetUniqueIPs)
	add := func(text string) {
		for _, proxy := range support.ParseScrapedTextToIPv4Proxies(text) {
			ip := proxy.GetIp()
			if support.ValidatePublicOutboundIPLiteral(ip) == nil {
				seenIPs[ip] = struct{}{}
			}
		}
	}

	// Fast path: scan literal ip:port matches and stop once we reach targetUniqueIPs.
	remaining := rawBody
	for len(remaining) > 0 {
		loc := probeIPPortRe.FindStringIndex(remaining)
		if loc == nil {
			break
		}
		candidate := strings.Join(strings.Fields(remaining[loc[0]:loc[1]]), "")
		remaining = remaining[loc[1]:]
		add(candidate)
		if len(seenIPs) >= targetUniqueIPs {
			return len(seenIPs)
		}
	}

	// Fallback: full HTML-aware extraction (tables, &colon;, consecutive tokens).
	extracted := support.GetProxiesOfHTML(rawBody)
	if len(extracted) > 0 {
		add(strings.Join(extracted, "\n"))
	}
	return len(seenIPs)
}

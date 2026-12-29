package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	DefaultSearXNGTimeRange           = ""
	DefaultSearXNGPagesPerQuery       = 2
	DefaultSearXNGIntervalMinutes     = 360
	DefaultSearXNGMaxActiveSources    = 100
	DefaultSearXNGMaxNewSourcesPerRun = 20
	DefaultSearXNGPruneEmptyFailures  = 3
	DefaultSearXNGPruneAfterHours     = 48
	DefaultSearXNGCooldownHours       = 168
	DefaultSearXNGRequestTimeoutMS    = 15000
	DefaultSearXNGRespectRobots       = true

	minSearXNGIntervalMinutes   = 15
	maxSearXNGIntervalMinutes   = 10080
	maxSearXNGPagesPerQuery     = 5
	maxSearXNGActiveSources     = 1000
	maxSearXNGNewSourcesPerRun  = 200
	maxSearXNGPruneFailures     = 50
	maxSearXNGPruneAfterHours   = 720
	maxSearXNGCooldownHours     = 2160
	minSearXNGRequestTimeoutMS  = 1000
	maxSearXNGRequestTimeoutMS  = 60000
	maxSearXNGQueries           = 20
	maxSearXNGQueryLength       = 256
	maxSearXNGEngines           = 20
	maxSearXNGEngineLength      = 64
	maxSearXNGAutoTags          = 20
	maxSearXNGGitHubTokenLength = 512
)

type SearXNGPluginConfig struct {
	Enabled             bool     `json:"enabled"`
	BaseURL             string   `json:"base_url"`
	TargetWorkspaceID   uint     `json:"target_workspace_id"`
	Queries             []string `json:"queries"`
	Engines             []string `json:"engines"`
	TimeRange           string   `json:"time_range"`
	PagesPerQuery       uint32   `json:"pages_per_query"`
	IntervalMinutes     uint32   `json:"interval_minutes"`
	MaxActiveSources    uint32   `json:"max_active_sources"`
	MaxNewSourcesPerRun uint32   `json:"max_new_sources_per_run"`
	PruneEmptyFailures  uint32   `json:"prune_empty_failures"`
	PruneAfterHours     uint32   `json:"prune_after_hours"`
	CooldownHours       uint32   `json:"cooldown_hours"`
	AutoTagIDs          []uint64 `json:"auto_tag_ids"`
	RequestTimeoutMS    uint32   `json:"request_timeout_ms"`
	RespectRobots       bool     `json:"respect_robots_txt"`
	GitHubToken         string   `json:"github_token"`
}

func DefaultSearXNGQueries() []string {
	return []string{
		`site:raw.githubusercontent.com "http.txt" OR "socks5.txt" OR "socks4.txt" proxy`,
		`site:github.com "proxy list" "http.txt" OR "socks5.txt"`,
		`site:github.com inurl:/blob/ "proxies.txt" OR "http.txt" OR "socks5.txt" proxy`,
		`site:gist.github.com "proxy" "http" OR "socks5"`,
		`site:gitlab.com "proxy" "http.txt" OR "socks5.txt" OR "proxies.txt"`,
	}
}

// Clone returns a copy that shares no slices with c.
func (c SearXNGPluginConfig) Clone() SearXNGPluginConfig {
	c.Queries = slices.Clone(c.Queries)
	c.Engines = slices.Clone(c.Engines)
	c.AutoTagIDs = slices.Clone(c.AutoTagIDs)
	return c
}

func (c SearXNGPluginConfig) Active() bool {
	return c.Enabled && strings.TrimSpace(c.BaseURL) != "" && c.TargetWorkspaceID > 0
}

func (c SearXNGPluginConfig) Validate() error {
	baseURL := strings.TrimSpace(c.BaseURL)
	if baseURL != "" {
		if err := ValidateSearXNGBaseURL(baseURL); err != nil {
			return err
		}
	}
	if c.Enabled {
		if baseURL == "" {
			return errors.New("SearXNG requires a base URL when enabled")
		}
		if c.TargetWorkspaceID == 0 {
			return errors.New("SearXNG requires a target admin workspace when enabled")
		}
	}

	timeRange := strings.ToLower(strings.TrimSpace(c.TimeRange))
	switch timeRange {
	case "", "day", "week", "month", "year":
	default:
		return errors.New("SearXNG time range must be empty, day, week, month, or year")
	}

	if c.PagesPerQuery > maxSearXNGPagesPerQuery || (c.Enabled && c.PagesPerQuery == 0) {
		return fmt.Errorf("SearXNG pages per query must be between 1 and %d", maxSearXNGPagesPerQuery)
	}

	if c.IntervalMinutes > maxSearXNGIntervalMinutes || ((c.Enabled || c.IntervalMinutes > 0) && c.IntervalMinutes < minSearXNGIntervalMinutes) {
		return fmt.Errorf("SearXNG interval must be between %d and %d minutes", minSearXNGIntervalMinutes, maxSearXNGIntervalMinutes)
	}

	if c.MaxActiveSources > maxSearXNGActiveSources || (c.Enabled && c.MaxActiveSources == 0) {
		return fmt.Errorf("SearXNG max active sources must be between 1 and %d", maxSearXNGActiveSources)
	}

	if c.MaxNewSourcesPerRun > maxSearXNGNewSourcesPerRun || (c.Enabled && c.MaxNewSourcesPerRun == 0) {
		return fmt.Errorf("SearXNG max new sources per run must be between 1 and %d", maxSearXNGNewSourcesPerRun)
	}

	if c.PruneEmptyFailures > maxSearXNGPruneFailures || (c.Enabled && c.PruneEmptyFailures == 0) {
		return fmt.Errorf("SearXNG prune empty failures threshold must be between 1 and %d", maxSearXNGPruneFailures)
	}

	if c.PruneAfterHours > maxSearXNGPruneAfterHours || (c.Enabled && c.PruneAfterHours == 0) {
		return fmt.Errorf("SearXNG prune after hours must be between 1 and %d", maxSearXNGPruneAfterHours)
	}

	if c.CooldownHours > maxSearXNGCooldownHours || (c.Enabled && c.CooldownHours == 0) {
		return fmt.Errorf("SearXNG cooldown hours must be between 1 and %d", maxSearXNGCooldownHours)
	}

	if c.RequestTimeoutMS > maxSearXNGRequestTimeoutMS || ((c.Enabled || c.RequestTimeoutMS > 0) && c.RequestTimeoutMS < minSearXNGRequestTimeoutMS) {
		return fmt.Errorf("SearXNG request timeout must be between %d and %d ms", minSearXNGRequestTimeoutMS, maxSearXNGRequestTimeoutMS)
	}

	if len(c.Queries) > maxSearXNGQueries {
		return fmt.Errorf("SearXNG allows at most %d search queries", maxSearXNGQueries)
	}
	nonEmptyQueries := 0
	for _, query := range c.Queries {
		trimmed := strings.TrimSpace(query)
		if trimmed == "" {
			continue
		}
		if utf8.RuneCountInString(trimmed) > maxSearXNGQueryLength {
			return fmt.Errorf("SearXNG search queries must be at most %d characters", maxSearXNGQueryLength)
		}
		nonEmptyQueries++
	}
	if c.Enabled && nonEmptyQueries == 0 {
		return errors.New("SearXNG requires at least one search query when enabled")
	}

	if len(c.Engines) > maxSearXNGEngines {
		return fmt.Errorf("SearXNG allows at most %d engines", maxSearXNGEngines)
	}
	for _, engine := range c.Engines {
		trimmed := strings.TrimSpace(engine)
		if trimmed == "" {
			continue
		}
		if !isValidSearXNGEngineName(trimmed) {
			return fmt.Errorf("SearXNG engine %q contains invalid characters", trimmed)
		}
	}

	if len(c.AutoTagIDs) > maxSearXNGAutoTags {
		return fmt.Errorf("SearXNG allows at most %d automatic tags", maxSearXNGAutoTags)
	}
	for _, id := range c.AutoTagIDs {
		if id == 0 {
			return errors.New("SearXNG automatic tag IDs must be positive")
		}
	}

	githubToken := strings.TrimSpace(c.GitHubToken)
	if utf8.RuneCountInString(githubToken) > maxSearXNGGitHubTokenLength {
		return fmt.Errorf("SearXNG GitHub token must be at most %d characters", maxSearXNGGitHubTokenLength)
	}
	for _, r := range githubToken {
		if r <= 0x20 || r == 0x7f {
			return errors.New("SearXNG GitHub token must not contain whitespace or control characters")
		}
	}

	return nil
}

// ValidateSearXNGBaseURL verifies that an admin-configured SearXNG endpoint uses
// HTTP(S) without embedded credentials and does not point at link-local,
// metadata, unspecified, or multicast literal IP addresses. Loopback and RFC1918
// addresses are permitted so self-hosted Docker sidecars work without enabling
// global private egress for untrusted scrape targets.
func ValidateSearXNGBaseURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("SearXNG base URL is empty")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid SearXNG base URL: %w", err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return errors.New("SearXNG base URL must use http or https")
	}
	host := strings.TrimSpace(parsed.Hostname())
	if host == "" {
		return errors.New("SearXNG base URL must include a hostname")
	}
	if parsed.User != nil {
		return errors.New("SearXNG base URL must not contain user credentials")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("SearXNG base URL must not contain a query string or fragment")
	}
	if ip := net.ParseIP(host); ip != nil {
		if addr, ok := netip.AddrFromSlice(ip); ok {
			if addr.Is4In6() {
				addr = addr.Unmap()
			}
			if reason, blocked := BlockedSearXNGAddrReason(addr); blocked {
				return fmt.Errorf("SearXNG base URL targets disallowed address %s (%s)", addr.String(), reason)
			}
		}
	}
	return nil
}

// BlockedSearXNGAddrReason rejects addresses that are never valid self-hosted
// SearXNG endpoints, such as cloud metadata/link-local, unspecified, broadcast,
// and multicast addresses.
func BlockedSearXNGAddrReason(addr netip.Addr) (string, bool) {
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	switch {
	case addr.IsUnspecified():
		return "unspecified", true
	case addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast():
		return "link_local", true
	case isAWSIPv6MetadataAddr(addr):
		return "cloud_metadata", true
	case addr.IsMulticast():
		return "multicast", true
	case addr.Is4() && addr.As4()[0] == 0:
		return "unspecified_ipv4_range", true
	case addr.Is4() && addr.As4() == [4]byte{255, 255, 255, 255}:
		return "limited_broadcast", true
	default:
		return "", false
	}
}

// isAWSIPv6MetadataAddr reports the EC2 instance metadata endpoint over IPv6,
// fd00:ec2::254. It sits in the unique-local range, so the link-local check
// does not cover it.
func isAWSIPv6MetadataAddr(addr netip.Addr) bool {
	return addr == netip.AddrFrom16([16]byte{0xfd, 0x00, 0x0e, 0xc2, 14: 0x02, 15: 0x54})
}

func isValidSearXNGEngineName(name string) bool {
	if name == "" || len(name) > maxSearXNGEngineLength {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == ' ' || r == '-' || r == '_' || r == '.':
		default:
			return false
		}
	}
	return true
}

func normalizeSearXNG(c *SearXNGPluginConfig) {
	c.BaseURL = strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	c.TimeRange = strings.ToLower(strings.TrimSpace(c.TimeRange))
	c.GitHubToken = strings.TrimSpace(c.GitHubToken)
	if c.PagesPerQuery == 0 {
		c.PagesPerQuery = DefaultSearXNGPagesPerQuery
	}
	if c.IntervalMinutes == 0 {
		c.IntervalMinutes = DefaultSearXNGIntervalMinutes
	}
	if c.MaxActiveSources == 0 {
		c.MaxActiveSources = DefaultSearXNGMaxActiveSources
	}
	if c.MaxNewSourcesPerRun == 0 {
		c.MaxNewSourcesPerRun = DefaultSearXNGMaxNewSourcesPerRun
	}
	if c.PruneEmptyFailures == 0 {
		c.PruneEmptyFailures = DefaultSearXNGPruneEmptyFailures
	}
	if c.PruneAfterHours == 0 {
		c.PruneAfterHours = DefaultSearXNGPruneAfterHours
	}
	if c.CooldownHours == 0 {
		c.CooldownHours = DefaultSearXNGCooldownHours
	}
	if c.RequestTimeoutMS == 0 {
		c.RequestTimeoutMS = DefaultSearXNGRequestTimeoutMS
	}

	c.Queries = normalizeSearXNGStringList(c.Queries, false)
	if len(c.Queries) == 0 && !c.Enabled {
		c.Queries = DefaultSearXNGQueries()
	}
	c.Engines = normalizeSearXNGStringList(c.Engines, true)
	c.AutoTagIDs = normalizeSearXNGTagIDs(c.AutoTagIDs)
}

// applySearXNGLegacyDefaults restores boolean defaults that cannot be
// distinguished from the zero value when loading an older settings file or
// Redis snapshot that predates respect_robots_txt.
func applySearXNGLegacyDefaults(raw []byte, cfg *SearXNGPluginConfig) {
	if cfg == nil || len(raw) == 0 {
		return
	}
	var partial struct {
		Plugins struct {
			SearXNG *struct {
				RespectRobots *bool `json:"respect_robots_txt"`
			} `json:"searxng"`
		} `json:"plugins"`
	}
	if err := json.Unmarshal(raw, &partial); err != nil {
		return
	}
	if partial.Plugins.SearXNG == nil || partial.Plugins.SearXNG.RespectRobots == nil {
		cfg.RespectRobots = DefaultSearXNGRespectRobots
	}
}

func normalizeSearXNGStringList(values []string, lower bool) []string {
	if len(values) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if lower {
			trimmed = strings.ToLower(trimmed)
		}
		if _, exists := seen[trimmed]; exists {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func normalizeSearXNGTagIDs(values []uint64) []uint64 {
	if len(values) == 0 {
		return []uint64{}
	}
	seen := make(map[uint64]struct{}, len(values))
	out := make([]uint64, 0, len(values))
	for _, id := range values {
		if id == 0 {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

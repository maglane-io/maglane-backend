package config

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

// websiteBlocklistSet holds normalized hostnames that should never be contacted.
var websiteBlocklistSet atomic.Value

func init() {
	websiteBlocklistSet.Store(make(map[string]struct{}))
}

// NewWebsiteBlocklistSet builds a lookup set from the provided entries.
func NewWebsiteBlocklistSet(entries []string) map[string]struct{} {
	set := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if host := normalizeHostname(entry); host != "" {
			set[host] = struct{}{}
		}
	}
	return set
}

// updateWebsiteBlocklist refreshes the in-memory set from the persisted config.
func updateWebsiteBlocklist(entries []string) {
	websiteBlocklistSet.Store(NewWebsiteBlocklistSet(entries))
}

// IsWebsiteBlocked reports whether the given URL or hostname matches the configured blacklist.
func IsWebsiteBlocked(rawURL string) bool {
	return IsWebsiteBlockedForSet(rawURL, websiteBlocklistSet.Load().(map[string]struct{}))
}

// FindBlockedURLs returns the subset of urls whose host is present in the given blocklist set.
func FindBlockedURLs(urls []string, blockedSet map[string]struct{}) []string {
	if len(urls) == 0 || len(blockedSet) == 0 {
		return nil
	}

	var blocked []string
	for _, raw := range urls {
		if IsWebsiteBlockedForSet(raw, blockedSet) {
			blocked = append(blocked, raw)
		}
	}
	return blocked
}

// IsWebsiteBlockedForSet checks a URL or hostname against an explicit blocklist.
func IsWebsiteBlockedForSet(rawURL string, blockedSet map[string]struct{}) bool {
	if len(blockedSet) == 0 {
		return false
	}

	host := normalizeHostname(rawURL)
	if host == "" {
		return false
	}

	return isHostBlocked(host, blockedSet)
}

// NormalizeWebsiteBlacklist returns unique canonical hostnames in input order.
func NormalizeWebsiteBlacklist(entries []string) []string {
	unique := make(map[string]struct{}, len(entries))
	normalized := make([]string, 0, len(entries))

	for _, raw := range entries {
		host := normalizeHostname(raw)
		if host == "" {
			continue
		}
		if _, exists := unique[host]; exists {
			continue
		}
		unique[host] = struct{}{}
		normalized = append(normalized, host)
	}

	return normalized
}

// NormalizeCanonicalHost canonicalizes an IP literal (IPv4, IPv6, or
// IPv4-mapped IPv6 via netip.ParseAddr + Unmap + String) or a domain name
// (lowercased, without leading or trailing dots, and IDNA ToASCII for
// internationalized names) so website blocklists and outbound guards agree on
// every equivalent spelling. ASCII names skip IDNA so hostnames that DNS
// accepts but STD3 rules reject, such as labels with underscores, keep working.
func NormalizeCanonicalHost(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("host is empty")
	}
	if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
		trimmed = strings.TrimSpace(trimmed[1 : len(trimmed)-1])
		if trimmed == "" {
			return "", errors.New("host is empty")
		}
	}
	if addr, err := parseIPLiteral(trimmed); err == nil {
		if addr.Zone() != "" {
			return "", fmt.Errorf("zoned IP literal %q is not allowed", raw)
		}
		if addr.Is4In6() {
			addr = addr.Unmap()
		}
		return addr.String(), nil
	}
	host := strings.Trim(strings.ToLower(trimmed), ".")
	if host == "" {
		return "", fmt.Errorf("invalid hostname %q", raw)
	}
	if isASCII(host) {
		return host, nil
	}
	ascii, err := idna.Lookup.ToASCII(host)
	if err != nil || strings.TrimSpace(ascii) == "" {
		return "", fmt.Errorf("invalid hostname %q", raw)
	}
	return strings.ToLower(strings.Trim(ascii, ".")), nil
}

var errNotIPLiteral = errors.New("not an IP literal")

// parseIPLiteral parses value as an IP address. Names that cannot be one skip
// netip.ParseAddr, whose error allocates, because the checker runs blacklist
// lookups for judge hosts on every check.
func parseIPLiteral(value string) (netip.Addr, error) {
	if strings.IndexByte(value, ':') < 0 {
		for i := 0; i < len(value); i++ {
			if c := value[i]; c != '.' && (c < '0' || c > '9') {
				return netip.Addr{}, errNotIPLiteral
			}
		}
	}
	return netip.ParseAddr(value)
}

func isASCII(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func normalizeHostname(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}

	// Bare IP literals (especially unbracketed IPv6 like 2001:0db8::1) cannot be
	// parsed after prefixing "https://" without brackets, so normalize directly.
	if !strings.Contains(trimmed, "://") {
		candidate := strings.Trim(trimmed, "[]")
		if addr, err := parseIPLiteral(candidate); err == nil && addr.Zone() == "" {
			if addr.Is4In6() {
				addr = addr.Unmap()
			}
			return addr.String()
		}
		trimmed = "https://" + trimmed
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}

	canonical, err := NormalizeCanonicalHost(parsed.Hostname())
	if err != nil {
		return ""
	}
	return canonical
}

func isHostBlocked(host string, blockedSet map[string]struct{}) bool {
	if host == "" || len(blockedSet) == 0 {
		return false
	}

	if _, ok := blockedSet[host]; ok {
		return true
	}

	for blocked := range blockedSet {
		if blocked == "" {
			continue
		}
		if strings.HasSuffix(host, "."+blocked) {
			return true
		}
	}

	return false
}

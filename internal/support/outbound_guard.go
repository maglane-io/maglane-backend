package support

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"maglane/internal/config"
)

const (
	envAllowPrivateNetworkEgress = "ALLOW_PRIVATE_NETWORK_EGRESS"
)

var ErrUnsafeOutboundTarget = errors.New("unsafe outbound target")

type OutboundTargetError struct {
	Host   string
	IP     string
	Reason string
}

func (e *OutboundTargetError) Error() string {
	reason := strings.TrimSpace(e.Reason)
	if reason == "" {
		reason = "target is not allowed"
	}

	host := strings.TrimSpace(e.Host)
	ip := strings.TrimSpace(e.IP)

	switch {
	case host != "" && ip != "":
		return fmt.Sprintf("%s (%s): %s", host, ip, reason)
	case host != "":
		return fmt.Sprintf("%s: %s", host, reason)
	case ip != "":
		return fmt.Sprintf("%s: %s", ip, reason)
	default:
		return reason
	}
}

func (e *OutboundTargetError) Unwrap() error {
	return ErrUnsafeOutboundTarget
}

type disallowedPrefix struct {
	prefix netip.Prefix
	reason string
}

var disallowedOutboundPrefixes = []disallowedPrefix{
	{prefix: netip.MustParsePrefix("0.0.0.0/8"), reason: "unspecified_ipv4_range"},
	{prefix: netip.MustParsePrefix("10.0.0.0/8"), reason: "private_network"},
	{prefix: netip.MustParsePrefix("100.64.0.0/10"), reason: "carrier_grade_nat"},
	{prefix: netip.MustParsePrefix("168.63.129.16/32"), reason: "cloud_platform_service"},
	{prefix: netip.MustParsePrefix("127.0.0.0/8"), reason: "loopback"},
	{prefix: netip.MustParsePrefix("169.254.0.0/16"), reason: "link_local"},
	{prefix: netip.MustParsePrefix("172.16.0.0/12"), reason: "private_network"},
	{prefix: netip.MustParsePrefix("192.0.0.0/24"), reason: "ietf_protocol_assignments"},
	{prefix: netip.MustParsePrefix("192.0.2.0/24"), reason: "documentation_range"},
	{prefix: netip.MustParsePrefix("192.168.0.0/16"), reason: "private_network"},
	{prefix: netip.MustParsePrefix("198.18.0.0/15"), reason: "benchmarking_range"},
	{prefix: netip.MustParsePrefix("198.51.100.0/24"), reason: "documentation_range"},
	{prefix: netip.MustParsePrefix("203.0.113.0/24"), reason: "documentation_range"},
	{prefix: netip.MustParsePrefix("224.0.0.0/4"), reason: "multicast_or_reserved"},
	{prefix: netip.MustParsePrefix("240.0.0.0/4"), reason: "reserved_range"},
	{prefix: netip.MustParsePrefix("255.255.255.255/32"), reason: "limited_broadcast"},
	{prefix: netip.MustParsePrefix("::/128"), reason: "unspecified_ipv6"},
	{prefix: netip.MustParsePrefix("::1/128"), reason: "loopback"},
	{prefix: netip.MustParsePrefix("fc00::/7"), reason: "unique_local_address"},
	{prefix: netip.MustParsePrefix("fe80::/10"), reason: "link_local"},
	{prefix: netip.MustParsePrefix("fec0::/10"), reason: "site_local"},
	{prefix: netip.MustParsePrefix("ff00::/8"), reason: "multicast"},
	{prefix: netip.MustParsePrefix("2001:db8::/32"), reason: "documentation_range"},
}

type netIPResolver interface {
	LookupNetIP(ctx context.Context, network string, host string) ([]netip.Addr, error)
}

var outboundResolver netIPResolver = net.DefaultResolver

func PrivateNetworkEgressAllowed() bool {
	return GetEnvBool(envAllowPrivateNetworkEgress, false)
}

func ValidateOutboundHTTPURLContext(ctx context.Context, raw string) (*url.URL, error) {
	return validateOutboundHTTPURLContext(ctx, raw, PrivateNetworkEgressAllowed())
}

// ValidatePublicOutboundHTTPURLContext enforces public-only outbound URL
// validation regardless of ALLOW_PRIVATE_NETWORK_EGRESS.
func ValidatePublicOutboundHTTPURLContext(ctx context.Context, raw string) (*url.URL, error) {
	return validateOutboundHTTPURLContext(ctx, raw, false)
}

func validateOutboundHTTPURLContext(ctx context.Context, raw string, allowPrivate bool) (*url.URL, error) {
	parsed, err := parseOutboundHTTPURL(raw)
	if err != nil {
		return nil, err
	}
	if allowPrivate {
		return parsed, nil
	}
	if err := validateOutboundHostWithResolver(ctx, parsed.Hostname(), outboundResolver); err != nil {
		return nil, err
	}
	return parsed, nil
}

func ValidateOutboundHTTPLiteral(raw string) (*url.URL, error) {
	return validateOutboundHTTPLiteral(raw, PrivateNetworkEgressAllowed())
}

// ValidatePublicOutboundHTTPLiteral enforces public-only literal URL validation
// regardless of ALLOW_PRIVATE_NETWORK_EGRESS.
func ValidatePublicOutboundHTTPLiteral(raw string) (*url.URL, error) {
	return validateOutboundHTTPLiteral(raw, false)
}

func validateOutboundHTTPLiteral(raw string, allowPrivate bool) (*url.URL, error) {
	parsed, err := parseOutboundHTTPURL(raw)
	if err != nil {
		return nil, err
	}
	if allowPrivate {
		return parsed, nil
	}
	if err := validateOutboundHostLiterals(parsed.Hostname()); err != nil {
		return nil, err
	}
	return parsed, nil
}

func ValidateOutboundIPLiteral(rawIP string) error {
	return validateOutboundIPLiteral(rawIP, PrivateNetworkEgressAllowed())
}

// ValidatePublicOutboundIPLiteral rejects loopback, RFC1918, link-local,
// CGNAT, documentation, multicast, and reserved IP addresses regardless of
// ALLOW_PRIVATE_NETWORK_EGRESS.
func ValidatePublicOutboundIPLiteral(rawIP string) error {
	return validateOutboundIPLiteral(rawIP, false)
}

func validateOutboundIPLiteral(rawIP string, allowPrivate bool) error {
	if allowPrivate {
		return nil
	}

	trimmed := strings.TrimSpace(rawIP)
	if trimmed == "" {
		return &OutboundTargetError{Reason: "remote ip is empty"}
	}

	parsed := net.ParseIP(trimmed)
	if parsed == nil {
		return &OutboundTargetError{
			IP:     trimmed,
			Reason: "invalid_ip",
		}
	}

	addr, ok := netip.AddrFromSlice(parsed)
	if !ok {
		return &OutboundTargetError{
			IP:     trimmed,
			Reason: "invalid_ip",
		}
	}
	if addr.Is4In6() {
		addr = addr.Unmap()
	}

	if reason, blocked := blockedOutboundAddrReason(addr); blocked {
		return &OutboundTargetError{
			IP:     addr.String(),
			Reason: reason,
		}
	}

	return nil
}

func NewRestrictedOutboundHTTPClient(timeout time.Duration) *http.Client {
	return newOutboundHTTPClient(timeout, DialRestrictedOutboundContext)
}

// NewStrictPublicOutboundHTTPClient returns an HTTP client whose dialer always
// blocks private, loopback, link-local, and reserved destinations regardless of
// ALLOW_PRIVATE_NETWORK_EGRESS.
func NewStrictPublicOutboundHTTPClient(timeout time.Duration) *http.Client {
	return newOutboundHTTPClient(timeout, DialPublicOutboundContext)
}

func newOutboundHTTPClient(timeout time.Duration, dialFn func(context.Context, string, string) (net.Conn, error)) *http.Client {
	base, _ := http.DefaultTransport.(*http.Transport)
	transport := &http.Transport{}
	if base != nil {
		transport = base.Clone()
	}
	transport.Proxy = nil

	transport.DialContext = dialFn

	client := &http.Client{Transport: transport}
	if timeout > 0 {
		client.Timeout = timeout
	}
	return client
}

// DialRestrictedOutboundContext resolves and validates once, then dials those
// literal addresses. Callers must never resolve the hostname again after this.
func DialRestrictedOutboundContext(ctx context.Context, network, address string) (net.Conn, error) {
	return dialOutboundContext(ctx, network, address, PrivateNetworkEgressAllowed())
}

// DialPublicOutboundContext resolves and validates once against public-only
// rules (ignoring ALLOW_PRIVATE_NETWORK_EGRESS), then dials those literal IPs.
func DialPublicOutboundContext(ctx context.Context, network, address string) (net.Conn, error) {
	return dialOutboundContext(ctx, network, address, false)
}

func dialOutboundContext(ctx context.Context, network, address string, allowPrivate bool) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	if allowPrivate {
		return dialer.DialContext(ctx, network, address)
	}

	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}

	allowedIPs, err := resolveAllowedOutboundIPs(ctx, host, outboundResolver)
	if err != nil {
		return nil, err
	}

	var dialErr error
	for _, ip := range allowedIPs {
		conn, attemptErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if attemptErr == nil {
			return conn, nil
		}
		dialErr = attemptErr
	}

	if dialErr != nil {
		return nil, dialErr
	}

	return nil, &OutboundTargetError{
		Host:   host,
		Reason: "no allowed upstream addresses",
	}
}

func parseOutboundHTTPURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("url is empty")
	}

	parsed, err := url.ParseRequestURI(trimmed)
	if err != nil {
		return nil, fmt.Errorf("parse url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("unsupported url scheme %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Hostname()) == "" {
		return nil, fmt.Errorf("url host is empty")
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("url user info is not allowed")
	}

	normalizedHost, err := NormalizeOutboundHost(parsed.Hostname())
	if err != nil {
		return nil, err
	}
	normalizedHost = keepAbsoluteDNSName(parsed.Hostname(), normalizedHost)
	if port := parsed.Port(); port != "" {
		parsed.Host = net.JoinHostPort(normalizedHost, port)
	} else if strings.Contains(normalizedHost, ":") {
		parsed.Host = "[" + normalizedHost + "]"
	} else {
		parsed.Host = normalizedHost
	}

	return parsed, nil
}

// NormalizeOutboundHost converts an IP or domain hostname into its canonical
// ASCII/IDNA and netip representation via the shared config canonicalizer so
// outbound checks and website blacklists agree on equivalent spellings.
func NormalizeOutboundHost(host string) (string, error) {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return "", &OutboundTargetError{Reason: "url host is empty"}
	}
	canonical, err := config.NormalizeCanonicalHost(trimmed)
	if err != nil {
		return "", &OutboundTargetError{Host: trimmed, Reason: "invalid_hostname"}
	}
	return canonical, nil
}

// keepAbsoluteDNSName restores the trailing dot of an absolute DNS name after
// canonicalization, so resolution does not apply the resolver's search list.
// IP literals never get one.
func keepAbsoluteDNSName(original, canonical string) string {
	trimmed := strings.TrimSpace(original)
	// IDNA treats these full stops like ".", so they also mark the root label.
	absolute := false
	for _, dot := range []string{".", "\u3002", "\uff0e", "\uff61"} {
		if strings.HasSuffix(trimmed, dot) {
			absolute = true
			break
		}
	}
	if !absolute {
		return canonical
	}
	if _, err := netip.ParseAddr(canonical); err == nil {
		return canonical
	}
	return canonical + "."
}

func validateOutboundHostWithResolver(ctx context.Context, host string, resolver netIPResolver) error {
	_, err := resolveAllowedOutboundIPs(ctx, host, resolver)
	return err
}

func resolveAllowedOutboundIPs(ctx context.Context, host string, resolver netIPResolver) ([]netip.Addr, error) {
	normalizedHost, err := NormalizeOutboundHost(host)
	if err != nil {
		return nil, err
	}
	lookupHost := keepAbsoluteDNSName(host, normalizedHost)
	host = normalizedHost

	if err := validateOutboundHostLiterals(host); err != nil {
		return nil, err
	}

	parsedIP := net.ParseIP(host)
	if parsedIP != nil {
		addr, ok := netip.AddrFromSlice(parsedIP)
		if !ok {
			return nil, &OutboundTargetError{
				Host:   host,
				Reason: "invalid_ip",
			}
		}
		if addr.Is4In6() {
			addr = addr.Unmap()
		}
		return []netip.Addr{addr}, nil
	}

	if resolver == nil {
		resolver = net.DefaultResolver
	}

	lookupCtx := ctx
	if lookupCtx == nil {
		lookupCtx = context.Background()
	}
	if _, hasDeadline := lookupCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		lookupCtx, cancel = context.WithTimeout(lookupCtx, 5*time.Second)
		defer cancel()
	}

	ips, err := resolver.LookupNetIP(lookupCtx, "ip", lookupHost)
	if err != nil {
		return nil, fmt.Errorf("resolve outbound host %q: %w", host, err)
	}
	if len(ips) == 0 {
		return nil, &OutboundTargetError{
			Host:   host,
			Reason: "host resolved without addresses",
		}
	}

	allowed := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		if ip.Is4In6() {
			ip = ip.Unmap()
		}
		if reason, blocked := blockedOutboundAddrReason(ip); blocked {
			return nil, &OutboundTargetError{
				Host:   host,
				IP:     ip.String(),
				Reason: reason,
			}
		}
		allowed = append(allowed, ip)
	}

	return allowed, nil
}

func validateOutboundHostLiterals(host string) error {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return &OutboundTargetError{Reason: "url host is empty"}
	}

	if isLocalhostHostname(trimmed) {
		return &OutboundTargetError{
			Host:   trimmed,
			Reason: "localhost targets are not allowed",
		}
	}

	if parsed := net.ParseIP(trimmed); parsed != nil {
		addr, ok := netip.AddrFromSlice(parsed)
		if !ok {
			return &OutboundTargetError{
				Host:   trimmed,
				Reason: "invalid_ip",
			}
		}
		if addr.Is4In6() {
			addr = addr.Unmap()
		}
		if reason, blocked := blockedOutboundAddrReason(addr); blocked {
			return &OutboundTargetError{
				Host:   trimmed,
				IP:     addr.String(),
				Reason: reason,
			}
		}
	}

	return nil
}

func isLocalhostHostname(host string) bool {
	host = strings.TrimSpace(strings.ToLower(host))
	host = strings.TrimSuffix(host, ".")
	return host == "localhost" || strings.HasSuffix(host, ".localhost")
}

func blockedOutboundAddrReason(addr netip.Addr) (string, bool) {
	for _, entry := range disallowedOutboundPrefixes {
		if entry.prefix.Contains(addr) {
			return entry.reason, true
		}
	}

	return "", false
}

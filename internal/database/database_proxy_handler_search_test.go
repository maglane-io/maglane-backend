package database

import (
	"strings"
	"testing"

	"maglane/internal/api/dto"
)

func TestProxyMatchesSearch(t *testing.T) {
	proxy := dto.ProxyInfo{
		IP:             "198.51.100.42",
		Port:           3128,
		EstimatedType:  "HTTP",
		Country:        "Germany",
		AnonymityLevel: "High",
		ResponseTime:   450,
		Alive:          true,
		Tags: []dto.ProxyTag{
			{ID: 1, Name: "Premium Europe", Color: "#22C55E"},
		},
		Reputation: &dto.ProxyReputationSummary{
			Overall: &dto.ProxyReputation{
				Kind:  "overall",
				Score: 87.2,
				Label: "Good",
			},
			Protocols: map[string]dto.ProxyReputation{
				"http": {
					Kind:  "http",
					Score: 75.5,
					Label: "Neutral",
				},
			},
		},
	}

	testCases := map[string]bool{
		"198.51.100":                                       true,
		"198.51.100.42":                                    true,
		"198.51.100.42:3128":                               true,
		"198.51.100.42 3128":                               true,
		"http://198.51.100.42:3128":                        true,
		"https://198.51.100.42:3128":                       true,
		"user:pass@198.51.100.42:3128":                     true,
		"http://user:pass@198.51.100.42:3128":              true,
		"http://user:pass@198.51.100.42:3128/path?foo=bar": true,
		"198.51.100.42/extra":                              true,
		"3128":                                             true,
		"http":                                             true,
		"germany":                                          true,
		"high":                                             true,
		"450":                                              true,
		"alive":                                            true,
		"good":                                             true,
		"87":                                               true,
		"neutral":                                          true,
		"75.5":                                             true,
		"premium":                                          true,
		"europe":                                           true,
		"notfound":                                         false,
		"bad":                                              false,
	}

	for term, expected := range testCases {
		result := proxyMatchesSearch(proxy, term)
		if result != expected {
			t.Errorf("proxyMatchesSearch(%q) = %v, want %v", term, result, expected)
		}
	}
}

func TestBuildProxySearchPredicate_AvoidsCastHeavyPredicates(t *testing.T) {
	sql, args := buildProxySearchPredicate("alive")
	if sql == "" || len(args) == 0 {
		t.Fatal("expected predicate for alive search")
	}
	if strings.Contains(sql, "CAST(") || strings.Contains(sql, "ILIKE") {
		t.Fatalf("expected no cast-heavy ilike predicates, got %q", sql)
	}
	if !strings.Contains(sql, "ufi.alive") {
		t.Fatalf("expected status predicate in %q", sql)
	}
	if !strings.Contains(sql, "LOWER(COALESCE(ufi.host, '')) LIKE ?") {
		t.Fatalf("expected hostname predicate in %q", sql)
	}
	if !strings.Contains(sql, "proxy_tag_assignments") || !strings.Contains(sql, "pt.name_key LIKE ?") {
		t.Fatalf("expected workspace-owned tag predicate in %q", sql)
	}
}

func TestProxyMatchesSearchFindsProviderHostname(t *testing.T) {
	proxy := dto.ProxyInfo{IP: "gateway.provider.example", Port: 3128}
	for _, search := range []string{"gateway.provider.example", "provider", "gateway.provider.example:3128"} {
		if !proxyMatchesSearch(proxy, search) {
			t.Errorf("proxyMatchesSearch(%q) did not match provider hostname", search)
		}
	}
}

func TestBuildProxySearchPredicate_NumericIncludesTypedMatches(t *testing.T) {
	sql, args := buildProxySearchPredicate("3128")
	if sql == "" {
		t.Fatal("expected predicate for numeric search")
	}
	if !strings.Contains(sql, "ufi.port = ?") {
		t.Fatalf("expected typed port match in %q", sql)
	}
	if !strings.Contains(sql, "ufi.response_time") {
		t.Fatalf("expected typed response time match in %q", sql)
	}

	var hasPortArg bool
	for _, arg := range args {
		if value, ok := arg.(uint16); ok && value == 3128 {
			hasPortArg = true
			break
		}
	}
	if !hasPortArg {
		t.Fatalf("expected uint16 numeric argument in %#v", args)
	}
}

func TestBuildIPSearchNetwork(t *testing.T) {
	testCases := []struct {
		search   string
		network  string
		fallback string
		exact    bool
		valid    bool
	}{
		{search: "192", network: "192.0.0.0/8", fallback: "192", valid: true},
		{search: "192.168.", network: "192.168.0.0/16", fallback: "192.168", valid: true},
		{search: "192.168.4", network: "192.168.4.0/24", fallback: "192.168.4", valid: true},
		{search: "192.168.4.9", network: "192.168.4.9/32", fallback: "192.168.4.9", exact: true, valid: true},
		{search: "2001:db8::42", network: "2001:db8::42/128", fallback: "2001:db8::42", exact: true, valid: true},
		{search: "[2001:db8::42]", network: "2001:db8::42/128", fallback: "2001:db8::42", exact: true, valid: true},
		{search: "[2001:db8::42]:8080", network: "2001:db8::42/128", fallback: "2001:db8::42", exact: true, valid: true},
		{search: "2001:db8::/32", network: "2001:db8::/32", fallback: "2001:db8", valid: true},
		{search: "::/128", network: "::/128", fallback: "::", exact: true, valid: true},
		{search: "192..4", valid: false},
		{search: "256.1", valid: false},
	}

	for _, testCase := range testCases {
		network, fallback, exact, valid := buildIPSearchNetwork(testCase.search)
		if network != testCase.network || fallback != testCase.fallback || exact != testCase.exact || valid != testCase.valid {
			t.Errorf(
				"buildIPSearchNetwork(%q) = %q, %q, %v, %v; want %q, %q, %v, %v",
				testCase.search,
				network,
				fallback,
				exact,
				valid,
				testCase.network,
				testCase.fallback,
				testCase.exact,
				testCase.valid,
			)
		}
	}
}

func TestBuildIPSearchNetworkRecognizesBothAddressFamilies(t *testing.T) {
	for _, search := range []string{"192.0.2", "2001:db8::1", "2001:db8::/32", "[2001:db8::1]:8080"} {
		if _, _, _, ok := buildIPSearchNetwork(search); !ok {
			t.Errorf("buildIPSearchNetwork(%q) ok = false, want true", search)
		}
	}
	for _, search := range []string{"", "alive", "3128", "2001:db8"} {
		if _, _, _, ok := buildIPSearchNetwork(search); ok {
			t.Errorf("buildIPSearchNetwork(%q) ok = true, want false", search)
		}
	}
}

func TestCanUseIndexedProxyTextSearchExcludesLikeWildcards(t *testing.T) {
	for _, search := range []string{"germany", "special", "no-such-term", "proxy123"} {
		if !canUseIndexedProxyTextSearch(search) {
			t.Errorf("canUseIndexedProxyTextSearch(%q) = false, want true", search)
		}
	}
	for _, search := range []string{"", "de", "alive", "dead", "3128", "a%b", "ger%many", "r_g", `foo\bar`} {
		if canUseIndexedProxyTextSearch(search) {
			t.Errorf("canUseIndexedProxyTextSearch(%q) = true, want false", search)
		}
	}
}

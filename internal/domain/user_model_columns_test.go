package domain

import (
	"slices"
	"testing"
)

func TestNormalizeColumnsPreservesSelections(t *testing.T) {
	for _, tc := range []struct {
		normalize func([]string) []string
		want      []string
	}{
		{NormalizeProxyListColumns, []string{"alive", "check_now", "actions"}},
		{NormalizeProxyListColumns, []string{"alive", "ip_port", "tags", "actions"}},
		{NormalizeScrapeSourceListColumns, []string{"url", "scrape_now", "actions"}},
		{NormalizeScrapeSourceListColumns, []string{"url", "alive_count", "actions"}},
	} {
		if got := tc.normalize(slices.Clone(tc.want)); !slices.Equal(got, tc.want) {
			t.Errorf("columns = %v, want %v", got, tc.want)
		}
	}
}

func TestNormalizeColumnsPreservesAliasesOrderAndIndependentDefaults(t *testing.T) {
	for _, tc := range []struct {
		name        string
		normalize   func([]string) []string
		input, want []string
	}{
		{"proxy", NormalizeProxyListColumns, []string{"alive_ratio_http", "invalid", "health_http", "tags"}, []string{"health_http", "tags"}},
		{"source proxy", NormalizeScrapeSourceProxyColumns, []string{"alive_ratio_http", "invalid", "health_http", "tags"}, []string{"health_http", "tags"}},
		{"source", NormalizeScrapeSourceListColumns, []string{"details", "invalid", "actions", "url"}, []string{"actions", "url"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.normalize(tc.input)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("normalized columns = %v, want %v", got, tc.want)
			}
			defaults := tc.normalize(nil)
			fallback := tc.normalize([]string{"invalid"})
			if !slices.Equal(fallback, defaults) {
				t.Fatalf("invalid columns fallback = %v, want %v", fallback, defaults)
			}
			fallback[0] = "modified"
			if !slices.Equal(tc.normalize(nil), defaults) {
				t.Fatal("caller mutated shared defaults")
			}
		})
	}
}

func TestNormalizeProxyColumns_PreservesActionButtons(t *testing.T) {
	for _, normalize := range []func([]string) []string{NormalizeProxyListColumns, NormalizeScrapeSourceProxyColumns} {
		got := normalize([]string{"ip_port", "actions_buttons"})
		if !slices.Equal(got, []string{"ip_port", "actions_buttons"}) {
			t.Fatalf("column preference lost: %v", got)
		}
		if slices.Contains(normalize(nil), "actions_buttons") {
			t.Fatal("inline action buttons must remain opt-in")
		}
	}
}

func TestNormalizeScrapeSourceListColumns_PreservesActionButtons(t *testing.T) {
	got := NormalizeScrapeSourceListColumns([]string{"actions_buttons", "url", "actions", "actions_buttons"})
	if !slices.Equal(got, []string{"actions_buttons", "url", "actions"}) {
		t.Fatalf("column preference lost: %v", got)
	}
	if slices.Contains(NormalizeScrapeSourceListColumns(nil), "actions_buttons") {
		t.Fatal("inline action buttons must remain opt-in")
	}
}

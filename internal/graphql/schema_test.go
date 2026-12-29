package graphql

import "testing"

func TestDashboardLimit(t *testing.T) {
	for _, tc := range []struct {
		raw            any
		fallback, want int
	}{
		{nil, 8, 8}, {"invalid", 8, 8}, {0, 0, 0}, {-5, 0, 0}, {0, 8, 8}, {-1, 8, 8}, {7, 8, 7}, {500, 8, 120},
	} {
		if got := dashboardLimit(map[string]any{"limit": tc.raw}, tc.fallback, 120); got != tc.want {
			t.Errorf("limit %v with fallback %d: got %d, want %d", tc.raw, tc.fallback, got, tc.want)
		}
	}
}

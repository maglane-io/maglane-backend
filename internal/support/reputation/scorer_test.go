package reputation

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestSlowMedianDoesNotWrapIntoFullLatencyScore(t *testing.T) {
	metrics := Metrics{TotalChecks: 2, SuccessfulChecks: 2, ResponseTimesMS: []uint16{33000, 33000}}
	signals := ScoreCompact(metrics, time.Now(), nil).Signals
	if signals.LatencyMedianMS == nil {
		t.Fatal("no latency median")
	}
	if *signals.LatencyMedianMS != 33000 || signals.LatencyScore != 0 {
		t.Fatalf("median = %v, latency score = %v, want 33000 and 0", *signals.LatencyMedianMS, signals.LatencyScore)
	}
}

func TestPerfectRouteScoresExactly100(t *testing.T) {
	now := time.Now()
	metrics := Metrics{
		TotalChecks: 20, SuccessfulChecks: 20, ResponseTimesMS: []uint16{120}, LatestCheck: &now, LatestSuccess: &now,
		BestAnonymity: "elite", EstimatedType: "residential",
	}
	if score := Score(metrics, now, nil).Score; score > 100 || score < 100-1e-9 {
		t.Fatalf("score = %v, want 100", score)
	}
}

func TestScoreCompactMatchesScoreJSON(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	recent := now.Add(-10 * time.Minute)
	zeroAge := now
	stale := now.Add(-12 * time.Hour)

	longLatencies := make([]uint16, 100)
	for i := range longLatencies {
		longLatencies[i] = uint16(100 + (i*37)%900)
	}

	cases := []struct {
		name    string
		metrics Metrics
		weights *Weights
	}{
		{
			name: "full_healthy",
			metrics: Metrics{
				TotalChecks:       20,
				SuccessfulChecks:  18,
				ResponseTimesMS:   []uint16{320, 110, 450, 210, 180, 90},
				LatestCheck:       &recent,
				LatestSuccess:     &recent,
				BestAnonymity:     "Elite",
				EstimatedType:     "Residential",
				FailureStreak:     0,
				SampleWindowHours: 14.5,
			},
		},
		{
			name: "zero_recency_minutes_kept",
			metrics: Metrics{
				TotalChecks:       5,
				SuccessfulChecks:  5,
				ResponseTimesMS:   []uint16{500},
				LatestCheck:       &zeroAge,
				LatestSuccess:     &zeroAge,
				BestAnonymity:     "anonymous",
				EstimatedType:     "isp",
				FailureStreak:     2,
				SampleWindowHours: 0,
			},
		},
		{
			name: "all_dead_no_latency",
			metrics: Metrics{
				TotalChecks:       20,
				SuccessfulChecks:  0,
				ResponseTimesMS:   nil,
				LatestCheck:       &stale,
				LatestSuccess:     nil,
				BestAnonymity:     "transparent",
				EstimatedType:     "datacenter",
				FailureStreak:     7,
				SampleWindowHours: 48,
			},
		},
		{
			name: "empty_metrics",
			metrics: Metrics{
				EstimatedType: "mobile",
			},
		},
		{
			name: "heap_median_over_80_samples_and_custom_weights",
			metrics: Metrics{
				TotalChecks:       100,
				SuccessfulChecks:  60,
				ResponseTimesMS:   longLatencies,
				LatestCheck:       &recent,
				LatestSuccess:     &stale,
				BestAnonymity:     "unknown",
				EstimatedType:     "unknown",
				FailureStreak:     3,
				SampleWindowHours: 72,
			},
			weights: &Weights{Uptime: 2, Recency: 1, Latency: 1, Anonymity: 0.5, Failures: 0.5},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			legacy := Score(tc.metrics, now, tc.weights)
			compact := ScoreCompact(tc.metrics, now, tc.weights)

			if math.Abs(legacy.Score-compact.Score) > 1e-12 {
				t.Fatalf("score mismatch: legacy=%v compact=%v", legacy.Score, compact.Score)
			}
			if legacy.Label != compact.Label {
				t.Fatalf("label mismatch: legacy=%q compact=%q", legacy.Label, compact.Label)
			}

			legacyJSON, err := json.Marshal(legacy.Signals)
			if err != nil {
				t.Fatalf("marshal legacy signals: %v", err)
			}
			compactJSON, err := json.Marshal(compact.Signals)
			if err != nil {
				t.Fatalf("marshal compact signals: %v", err)
			}

			var legacyMap, compactMap map[string]any
			if err := json.Unmarshal(legacyJSON, &legacyMap); err != nil {
				t.Fatalf("unmarshal legacy signals: %v", err)
			}
			if err := json.Unmarshal(compactJSON, &compactMap); err != nil {
				t.Fatalf("unmarshal compact signals: %v", err)
			}
			if !reflect.DeepEqual(legacyMap, compactMap) {
				t.Fatalf("signals JSON mismatch:\nlegacy:  %s\ncompact: %s", legacyJSON, compactJSON)
			}
		})
	}
}

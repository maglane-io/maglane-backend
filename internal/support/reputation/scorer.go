package reputation

import (
	"slices"
	"strings"
	"time"
)

type Metrics struct {
	TotalChecks       int
	SuccessfulChecks  int
	ResponseTimesMS   []uint16
	LatestCheck       *time.Time
	LatestSuccess     *time.Time
	BestAnonymity     string
	EstimatedType     string
	FailureStreak     uint16
	SampleWindowHours float64
}

type Weights struct {
	Uptime    float64
	Recency   float64
	Latency   float64
	Anonymity float64
	Failures  float64
}

// SignalValues is the typed JSON representation of a reputation breakdown's
// signals. Its keys match ScoreResult.Signals.
type SignalValues struct {
	Anonymity       string   `json:"anonymity"`
	AnonymityScore  float64  `json:"anonymity_score"`
	EstimatedType   string   `json:"estimated_type"`
	FailureStreak   uint16   `json:"failure_streak"`
	FailuresScore   float64  `json:"failures_score"`
	LatencyMedianMS *float64 `json:"latency_median_ms,omitempty"`
	LatencyScore    float64  `json:"latency_score"`
	RecencyMinutes  *float64 `json:"recency_minutes,omitempty"`
	RecencyScore    float64  `json:"recency_score"`
	SampleChecks    int      `json:"sample_checks"`
	SampleSuccesses int      `json:"sample_successes"`
	SampleWindowH   float64  `json:"sample_window_h"`
	UptimeRatio     float64  `json:"uptime_ratio"`
	UptimeScore     float64  `json:"uptime_score"`
}

// CompactResult holds a computed score and its typed signals without allocating
// an intermediate map[string]any.
type CompactResult struct {
	Score   float64
	Label   string
	Signals SignalValues
}

type ScoreResult struct {
	Score   float64
	Label   string
	Signals map[string]any
}

const (
	labelGood    = "good"
	labelNeutral = "neutral"
	labelPoor    = "poor"
)

var defaultWeights = Weights{
	Uptime:    0.45,
	Recency:   0.2,
	Latency:   0.15,
	Anonymity: 0.1,
	Failures:  0.1,
}

func Score(metrics Metrics, now time.Time, customWeights *Weights) ScoreResult {
	compact := ScoreCompact(metrics, now, customWeights)
	return ScoreResult{
		Score:   compact.Score,
		Label:   compact.Label,
		Signals: compact.Signals.ToMap(),
	}
}

func ScoreCompact(metrics Metrics, now time.Time, customWeights *Weights) CompactResult {
	w := defaultWeights
	if customWeights != nil {
		w = *customWeights
		normaliseWeights(&w)
	}

	uptimeScore := calculateUptimeScore(metrics)
	recencyScore := calculateRecencyScore(metrics, now)
	medianMs, hasMedian := median(metrics.ResponseTimesMS)
	latencyScore := calculateLatencyScoreFromMedian(medianMs, hasMedian)
	anonymityScore := calculateAnonymityScore(metrics)
	failuresScore := calculateFailureScore(metrics)

	score := clamp01(
		w.Uptime*uptimeScore+
			w.Recency*recencyScore+
			w.Latency*latencyScore+
			w.Anonymity*anonymityScore+
			w.Failures*failuresScore,
	) * 100

	signals := SignalValues{
		UptimeScore:     uptimeScore,
		UptimeRatio:     ratio(metrics.SuccessfulChecks, metrics.TotalChecks),
		RecencyScore:    recencyScore,
		LatencyScore:    latencyScore,
		AnonymityScore:  anonymityScore,
		Anonymity:       sanitize(metrics.BestAnonymity),
		EstimatedType:   sanitize(metrics.EstimatedType),
		FailuresScore:   failuresScore,
		FailureStreak:   metrics.FailureStreak,
		SampleChecks:    metrics.TotalChecks,
		SampleSuccesses: metrics.SuccessfulChecks,
		SampleWindowH:   metrics.SampleWindowHours,
	}

	if minutes, ok := minutesSince(metrics.LatestSuccess, now); ok {
		signals.RecencyMinutes = &minutes
	}
	if hasMedian {
		signals.LatencyMedianMS = &medianMs
	}

	return CompactResult{
		Score:   score,
		Label:   labelFromScore(score),
		Signals: signals,
	}
}

func (s SignalValues) ToMap() map[string]any {
	signals := map[string]any{
		"uptime_score":     s.UptimeScore,
		"uptime_ratio":     s.UptimeRatio,
		"recency_score":    s.RecencyScore,
		"latency_score":    s.LatencyScore,
		"anonymity_score":  s.AnonymityScore,
		"anonymity":        s.Anonymity,
		"estimated_type":   s.EstimatedType,
		"failures_score":   s.FailuresScore,
		"failure_streak":   s.FailureStreak,
		"sample_checks":    s.SampleChecks,
		"sample_successes": s.SampleSuccesses,
		"sample_window_h":  s.SampleWindowH,
	}
	if s.RecencyMinutes != nil {
		signals["recency_minutes"] = *s.RecencyMinutes
	}
	if s.LatencyMedianMS != nil {
		signals["latency_median_ms"] = *s.LatencyMedianMS
	}
	return signals
}

func normaliseWeights(w *Weights) {
	total := w.Uptime + w.Recency + w.Latency + w.Anonymity + w.Failures
	if total <= 0 {
		*w = defaultWeights
		return
	}
	w.Uptime /= total
	w.Recency /= total
	w.Latency /= total
	w.Anonymity /= total
	w.Failures /= total
}

func calculateUptimeScore(m Metrics) float64 {
	if m.TotalChecks == 0 {
		return 0
	}
	return ratio(m.SuccessfulChecks, m.TotalChecks)
}

func calculateRecencyScore(m Metrics, now time.Time) float64 {
	if m.LatestSuccess == nil {
		return 0
	}
	const (
		fullScoreWindow = 30 * time.Minute
		maxWindow       = 6 * time.Hour
	)
	age := now.Sub(*m.LatestSuccess)
	if age <= fullScoreWindow {
		return 1
	}
	if age >= maxWindow {
		return 0
	}
	return clamp01(1 - age.Seconds()/maxWindow.Seconds())
}

func calculateLatencyScoreFromMedian(medianMs float64, ok bool) float64 {
	if !ok {
		return 0
	}
	switch {
	case medianMs <= 400:
		return 1
	case medianMs >= 3000:
		return 0
	default:
		return clamp01(1 - (medianMs-250)/2750)
	}
}

func calculateAnonymityScore(m Metrics) float64 {
	var anonymityScore float64
	switch strings.ToLower(m.BestAnonymity) {
	case "elite":
		anonymityScore = 1.0
	case "anonymous":
		anonymityScore = 0.8
	case "transparent":
		anonymityScore = 0.3
	default:
		anonymityScore = 0.5
	}

	var typeScore float64
	switch strings.ToLower(m.EstimatedType) {
	case "residential":
		typeScore = 1.0
	case "isp":
		typeScore = 0.9
	case "mobile":
		typeScore = 0.85
	case "datacenter":
		typeScore = 0.4
	default:
		typeScore = 0.6
	}

	return clamp01((anonymityScore + typeScore) / 2)
}

func calculateFailureScore(m Metrics) float64 {
	if m.FailureStreak == 0 {
		return 1
	}
	const maxPenaltyStreak = 5
	if m.FailureStreak >= maxPenaltyStreak {
		return 0
	}
	return clamp01(1 - float64(m.FailureStreak)/float64(maxPenaltyStreak))
}

func labelFromScore(score float64) string {
	switch {
	case score >= 80:
		return labelGood
	case score >= 40:
		return labelNeutral
	default:
		return labelPoor
	}
}

func ratio(success, total int) float64 {
	if total == 0 {
		return 0
	}
	return clamp01(float64(success) / float64(total))
}

func median(values []uint16) (float64, bool) {
	n := len(values)
	if n == 0 {
		return 0, false
	}
	var stackBuf [80]uint16
	var sorted []uint16
	if n <= len(stackBuf) {
		sorted = stackBuf[:n]
	} else {
		sorted = make([]uint16, n)
	}
	copy(sorted, values)
	slices.Sort(sorted)
	mid := n / 2
	if n%2 == 0 {
		return (float64(sorted[mid-1]) + float64(sorted[mid])) / 2, true
	}
	return float64(sorted[mid]), true
}

func clamp01(value float64) float64 {
	if value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

func minutesSince(ts *time.Time, now time.Time) (float64, bool) {
	if ts == nil {
		return 0, false
	}
	return now.Sub(*ts).Minutes(), true
}

func sanitize(value string) string {
	return strings.TrimSpace(strings.ToLower(value))
}

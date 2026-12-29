package queue

import (
	"math"
	"testing"
	"time"
)

func TestSpreadOffsetStaysOrderedAtFullScale(t *testing.T) {
	const window = 6 * time.Hour // checkpace.MaxRouteInterval, the widest requeue window
	for _, count := range []int64{427_009, 500_000, 5_000_000} {
		spacing := window / time.Duration(count)
		previous := time.Duration(-1)
		for position := range count {
			offset := SpreadOffset(window, position, count)
			if offset <= previous || offset >= window {
				t.Fatalf("count %d position %d: offset %s after %s, want ordered offsets inside %s", count, position, offset, previous, window)
			}
			if gap := offset - previous; position > 0 && (gap < spacing || gap > spacing+1) {
				t.Fatalf("count %d position %d: gap %s, want %s", count, position, gap, spacing)
			}
			previous = offset
		}
	}
	// The halfway entry stays halfway even when both factors are huge.
	if got := SpreadOffset(math.MaxInt64, math.MaxInt64/2, math.MaxInt64-1); got != math.MaxInt64/2 {
		t.Fatalf("halfway offset = %d, want %d", got, int64(math.MaxInt64/2))
	}
}

func TestSpreadOffsetKeepsSmallQueueSpacing(t *testing.T) {
	for _, window := range []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour} {
		for _, count := range []int64{1, 2, 3, 7, 500, 9_999} {
			for position := range count {
				want := window * time.Duration(position) / time.Duration(count)
				if got := SpreadOffset(window, position, count); got != want {
					t.Fatalf("window %s position %d/%d: offset %s, want %s", window, position, count, got, want)
				}
			}
		}
	}
	for _, tc := range []struct {
		position, count int64
		want            time.Duration
	}{{-1, 5, 0}, {0, 0, 0}, {5, 5, time.Hour}, {9, 5, time.Hour}} {
		if got := SpreadOffset(time.Hour, tc.position, tc.count); got != tc.want {
			t.Fatalf("position %d/%d: offset %s, want %s", tc.position, tc.count, got, tc.want)
		}
	}
}

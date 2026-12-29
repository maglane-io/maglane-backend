package queue

import (
	"math/bits"
	"time"
)

// SpreadOffset returns the delay of the entry at position when count entries
// are spread evenly over window: window*position/count, rounded down. The
// product of a window of hours and a position in the hundreds of thousands
// exceeds 64 bits, so it is computed in 128. Entries outside [0, count) get the
// nearest end of the window.
func SpreadOffset(window time.Duration, position, count int64) time.Duration {
	if window <= 0 || position <= 0 || count <= 0 {
		return 0
	}
	if position >= count {
		return window
	}
	high, low := bits.Mul64(uint64(window), uint64(position))
	offset, _ := bits.Div64(high, low, uint64(count))
	return time.Duration(offset)
}

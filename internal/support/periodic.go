package support

import (
	"context"
	"time"
)

// RunPeriodic runs a pass immediately and on each tick until cancellation.
// A slow pass delays the next one. Passes never overlap.
func RunPeriodic(ctx context.Context, interval time.Duration, pass func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		pass(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

package rotatortraffic

import (
	"context"
	"errors"
	"time"

	"github.com/charmbracelet/log"

	"maglane/internal/support"
)

const (
	maintenanceLockKey  = "maglane:leader:rotator_traffic"
	maintenanceInterval = 10 * time.Minute
	maintenanceTimeout  = 2 * time.Minute
)

// RunMaintenance merges and deletes old buckets until ctx ends, on one
// instance at a time. When it does not run, the rows stay longer and more
// detailed than needed, and reads stay correct.
func (s *Store) RunMaintenance(ctx context.Context) {
	err := support.RunWithLeader(ctx, maintenanceLockKey, support.DefaultLeadershipTTL, func(ctx context.Context) {
		ticker := time.NewTicker(maintenanceInterval)
		defer ticker.Stop()
		for {
			runCtx, cancel := context.WithTimeout(ctx, maintenanceTimeout)
			if err := s.Maintain(runCtx, time.Now()); err != nil && ctx.Err() == nil {
				log.Error("rotator traffic maintenance failed", "error", err)
			}
			cancel()
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("rotator traffic maintenance stopped", "error", err)
	}
}

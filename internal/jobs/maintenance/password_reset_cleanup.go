package maintenance

import (
	"context"
	"errors"
	"time"

	"maglane/internal/account"
	"maglane/internal/support"

	"github.com/charmbracelet/log"
)

const (
	envPasswordResetCleanupInterval        = "PASSWORD_RESET_CLEANUP_INTERVAL"
	envPasswordResetCleanupIntervalMinutes = "PASSWORD_RESET_CLEANUP_INTERVAL_MINUTES"
	defaultPasswordResetCleanupMinutes     = 60
	passwordResetCleanupLockKey            = "maglane:leader:password_reset_cleanup"
)

func StartPasswordResetCleanupRoutine(ctx context.Context) {
	err := support.RunWithLeader(ctx, passwordResetCleanupLockKey, support.DefaultLeadershipTTL, func(leaderCtx context.Context) {
		interval := cleanupInterval(envPasswordResetCleanupInterval, envPasswordResetCleanupIntervalMinutes, defaultPasswordResetCleanupMinutes)
		support.RunPeriodic(leaderCtx, interval, runPasswordResetCleanup)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("Password reset cleanup routine stopped", "error", err)
	}
}

func runPasswordResetCleanup(ctx context.Context) {
	removed, err := account.DeleteExpiredPasswordResetTokens(ctx, time.Now().UTC())
	if err != nil {
		log.Error("Failed to cleanup expired password reset tokens", "error", err)
		return
	}
	if removed > 0 {
		log.Info("Expired password reset tokens removed", "count", removed)
	}
}

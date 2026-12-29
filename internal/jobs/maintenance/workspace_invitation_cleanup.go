package maintenance

import (
	"context"
	"errors"
	"time"

	"maglane/internal/support"
	"maglane/internal/workspace"

	"github.com/charmbracelet/log"
)

const (
	workspaceInvitationCleanupInterval = time.Hour
	workspaceInvitationCleanupLockKey  = "maglane:leader:workspace_invitation_cleanup"
)

func StartWorkspaceInvitationCleanupRoutine(ctx context.Context) {
	err := support.RunWithLeader(ctx, workspaceInvitationCleanupLockKey, support.DefaultLeadershipTTL, func(leaderCtx context.Context) {
		support.RunPeriodic(leaderCtx, workspaceInvitationCleanupInterval, runWorkspaceInvitationCleanup)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("Workspace invitation cleanup routine stopped", "error", err)
	}
}

func runWorkspaceInvitationCleanup(ctx context.Context) {
	removed, err := workspace.DeleteExpiredWorkspaceInvitations(ctx, time.Now().UTC())
	if err != nil {
		log.Error("Failed to cleanup expired workspace invitations", "error", err)
		return
	}
	if removed > 0 {
		log.Info("Expired workspace invitations removed", "count", removed)
	}
}

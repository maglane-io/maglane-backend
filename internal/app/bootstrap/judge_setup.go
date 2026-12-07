package bootstrap

import (
	"maglane/internal/checkerconfig"
	"maglane/internal/config"
	"maglane/internal/jobs/checker/judges"
	"maglane/internal/judgestore"
	"sync"

	"github.com/charmbracelet/log"
)

var addDefaultJudgeMutex sync.Mutex

// AddDefaultJudgesToWorkspaces gives the default judges to workspaces that have
// none. It runs at startup; new workspaces get the defaults when they are
// created. Each workspace is decided in its own transaction under the workspace
// row lock, so a judge list saved in the meantime is never mixed with the
// defaults.
func AddDefaultJudgesToWorkspaces() {
	addDefaultJudgeMutex.Lock()
	defer addDefaultJudgeMutex.Unlock()

	defaults := judgestore.ConfiguredDefaultJudges()
	if len(defaults) == 0 {
		log.Info("No default judges added; all entries were blocked or missing")
		return
	}
	candidates := judgestore.GetWorkspacesThatDontHaveJudges()
	workspaceIDs := make([]uint, len(candidates))
	for i, workspace := range candidates {
		workspaceIDs[i] = workspace.ID
	}
	RefreshWorkspaceJudges(judgestore.AttachDefaultJudgesToWorkspaces(workspaceIDs, defaults)...)
}

// RefreshWorkspaceJudges reloads each workspace's judges into the judge cache
// and then refreshes its checker settings.
func RefreshWorkspaceJudges(workspaceIDs ...uint) {
	for _, workspaceID := range ReloadWorkspaceJudgeCache(workspaceIDs...) {
		checkerconfig.Notify(workspaceID)
	}
}

// ReloadWorkspaceJudgeCache replaces each workspace's cached judges with the
// ones stored in the database, without DNS lookups, and returns the workspaces
// it reloaded. Use it when the checker settings were already refreshed.
func ReloadWorkspaceJudgeCache(workspaceIDs ...uint) []uint {
	reloaded := make([]uint, 0, len(workspaceIDs))
	for _, workspaceID := range workspaceIDs {
		loaded, err := judgestore.LoadWorkspaceJudges(workspaceID)
		if err != nil {
			log.Warn("Failed to reload workspace judge cache", "workspace_id", workspaceID, "error", err)
			continue
		}
		judges.SetWorkspaceJudges(workspaceID, loaded)
		reloaded = append(reloaded, workspaceID)
	}
	return reloaded
}

func addJudgeRelationsToCache() {
	workspaceJudges, jwr := judgestore.GetAllWorkspaceJudgeRelations()

	for _, workspaceJudge := range workspaceJudges {
		for _, judge := range jwr {
			if workspaceJudge.JudgeID == judge.Judge.ID {
				if config.IsWebsiteBlocked(judge.Judge.FullString) {
					log.Info("Skipping cached judge because website is blocked", "url", judge.Judge.FullString, "workspace_id", workspaceJudge.WorkspaceID)
					continue
				}
				judges.AddWorkspaceJudge(workspaceJudge.WorkspaceID, judge.Judge, judge.Regex)
			}
		}
	}
}

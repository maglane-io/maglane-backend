package support

import "maglane/internal/domain"

func GetWorkspaceIDsFromList(workspaces []domain.Workspace) []uint {
	workspaceIDs := make([]uint, 0, len(workspaces))
	for _, workspace := range workspaces {
		if workspace.ID == 0 {
			continue
		}
		workspaceIDs = append(workspaceIDs, workspace.ID)
	}
	return workspaceIDs
}

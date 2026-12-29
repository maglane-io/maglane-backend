package database

import "slices"

// normalizeWorkspaceIDs returns a sorted, deduplicated copy of workspace IDs.
func normalizeWorkspaceIDs(workspaceIDs []uint) []uint {
	if len(workspaceIDs) == 0 {
		return nil
	}

	normalized := append([]uint(nil), workspaceIDs...)
	slices.Sort(normalized)
	return slices.Compact(normalized)
}

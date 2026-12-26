package server

import (
	"net/http"
	"strconv"
	"time"

	"github.com/charmbracelet/log"

	"maglane/internal/rotatortraffic"
)

type rotatorTrafficRoutes struct {
	store *rotatortraffic.Store
}

// get returns the workspace's recorded rotating-proxy traffic of the last 24
// or 168 hours.
func (tr rotatorTrafficRoutes) get(w http.ResponseWriter, r *http.Request) {
	workspaceID, err := workspaceIDFromRequest(r)
	if err != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	hours := 24
	if raw := r.URL.Query().Get("hours"); raw != "" {
		// An unreadable number stays 0, which is no valid range.
		hours, _ = strconv.Atoi(raw)
	}
	view, ok := rotatortraffic.ParseRange(hours)
	if !ok {
		writeError(w, "hours must be 24 or 168", http.StatusBadRequest)
		return
	}
	if tr.store == nil {
		writeError(w, "Rotating proxy traffic is unavailable", http.StatusServiceUnavailable)
		return
	}
	summary, err := tr.store.Summary(r.Context(), workspaceID, view, time.Now())
	if err != nil {
		log.Error("rotator traffic: read failed", "workspace_id", workspaceID, "error", err)
		writeError(w, "Failed to load rotating proxy traffic", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

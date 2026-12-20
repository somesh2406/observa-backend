package handler

import (
	"net/http"

	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
)

// GET /api/v1/dashboard/overview
func (h *Handler) getDashboardOverview(w http.ResponseWriter, r *http.Request) {
	q, err := readQuery(r, []string{paramFrom, paramTo})
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	params := service.DashboardParams{TimeParams: q.window()}
	if q.err != nil {
		RespondError(w, r, h.logger, q.err)
		return
	}
	overview, err := h.dashboard.Overview(r.Context(), params)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, overview)
}

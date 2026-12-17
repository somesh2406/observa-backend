package handler

import "net/http"

// GET /api/v1/sessions
func (h *Handler) listSessions(w http.ResponseWriter, r *http.Request) {
	q, err := readQuery(r, pageParams, sessionParams, []string{paramActorID})
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	params := q.sessionParams()
	if q.err != nil {
		RespondError(w, r, h.logger, q.err)
		return
	}
	page, err := h.sessions.ListSessions(r.Context(), params)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, page)
}

// GET /api/v1/sessions/{session_id}
func (h *Handler) getSession(w http.ResponseWriter, r *http.Request) {
	if _, err := readQuery(r); err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	sessionID, err := pathValue(r, "session_id")
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	detail, err := h.sessions.GetSession(r.Context(), sessionID)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, detail)
}

// GET /api/v1/sessions/{session_id}/activities
func (h *Handler) listSessionActivities(w http.ResponseWriter, r *http.Request) {
	q, err := readQuery(r, pageParams, activityParams)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	sessionID, err := pathValue(r, "session_id")
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	params := q.activityParams()
	if q.err != nil {
		RespondError(w, r, h.logger, q.err)
		return
	}
	page, err := h.sessions.ListSessionActivities(r.Context(), sessionID, params)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, page)
}

package handler

import (
	"net/http"

	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
)

// GET /api/v1/actors
func (h *Handler) listActors(w http.ResponseWriter, r *http.Request) {
	q, err := readQuery(r, pageParams, []string{paramQuery, paramHasSessions})
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	params := service.ActorListParams{
		PageParams:  q.page(),
		TimeParams:  q.window(),
		Query:       q.str(paramQuery),
		HasSessions: q.boolean(paramHasSessions),
	}
	if q.err != nil {
		RespondError(w, r, h.logger, q.err)
		return
	}
	page, err := h.actors.ListActors(r.Context(), params)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, page)
}

// GET /api/v1/actors/{actor_id}
func (h *Handler) getActor(w http.ResponseWriter, r *http.Request) {
	if _, err := readQuery(r); err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	actorID, err := pathValue(r, "actor_id")
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	detail, err := h.actors.GetActor(r.Context(), actorID)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, detail)
}

// GET /api/v1/actors/{actor_id}/sessions
func (h *Handler) listActorSessions(w http.ResponseWriter, r *http.Request) {
	q, err := readQuery(r, pageParams, sessionParams)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	actorID, err := pathValue(r, "actor_id")
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	params := q.sessionParams()
	if q.err != nil {
		RespondError(w, r, h.logger, q.err)
		return
	}
	page, err := h.sessions.ListActorSessions(r.Context(), actorID, params)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, page)
}

// GET /api/v1/actors/{actor_id}/activities
func (h *Handler) listActorActivities(w http.ResponseWriter, r *http.Request) {
	q, err := readQuery(r, pageParams, activityParams, []string{paramSessionID})
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	actorID, err := pathValue(r, "actor_id")
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	params := q.activityParams()
	if q.err != nil {
		RespondError(w, r, h.logger, q.err)
		return
	}
	page, err := h.actors.ListActorActivities(r.Context(), actorID, params)
	if err != nil {
		RespondError(w, r, h.logger, err)
		return
	}
	WriteJSON(w, http.StatusOK, page)
}

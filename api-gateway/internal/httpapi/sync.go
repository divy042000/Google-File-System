package httpapi

import (
	"net/http"
	"strconv"
)

func (s *Server) syncChanges(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:read", "")
	if !ok {
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	prefix := r.URL.Query().Get("prefix")
	changes, now, err := s.Control.SyncChanges(r.Context(), since, prefix, claims.Subject)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"changes": changes, "now": now})
}

func (s *Server) syncWatch(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:read", "")
	if !ok {
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	prefix := r.URL.Query().Get("prefix")
	if err := s.Control.ProxySyncWatch(r.Context(), since, prefix, claims.Subject, w); err != nil {
		// Headers may already be sent; best-effort.
		return
	}
}

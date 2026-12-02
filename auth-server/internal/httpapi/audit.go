package httpapi

import (
	"crypto/subtle"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"auth-server/internal/rbac"
	"auth-server/internal/store"
)

func (s *Server) auditAuth(actor, action, resource string, success bool) {
	if s == nil || s.Store == nil {
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	err := s.Store.AppendAudit(ctx, store.AuditEvent{
		Actor:    actor,
		Action:   action,
		Resource: resource,
		Success:  success,
		Source:   "auth",
	})
	if err != nil {
		log.Printf("audit: %v", err)
	}
}

func (s *Server) postAudit(w http.ResponseWriter, r *http.Request) {
	got := r.Header.Get("X-Service-Secret")
	if s.ServiceSecret == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.ServiceSecret)) != 1 {
		writeErr(w, http.StatusUnauthorized, "invalid service secret")
		return
	}
	var body struct {
		Actor    string `json:"actor"`
		Action   string `json:"action"`
		Resource string `json:"resource"`
		Success  bool   `json:"success"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	body.Actor = strings.TrimSpace(body.Actor)
	body.Action = strings.TrimSpace(body.Action)
	if body.Actor == "" || body.Action == "" || len(body.Actor) > 256 || len(body.Action) > 64 || len(body.Resource) > 1024 {
		writeErr(w, http.StatusBadRequest, "actor and action are required")
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusInternalServerError, "audit store unavailable")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	// Gateway posts are stored with the auth server's clock. The body cannot set source to auth.
	err := s.Store.AppendAudit(ctx, store.AuditEvent{
		Time:     time.Now().UTC(),
		Actor:    body.Actor,
		Action:   body.Action,
		Resource: body.Resource,
		Success:  body.Success,
		Source:   "gateway",
	})
	if err != nil {
		log.Printf("audit post: %v", err)
		writeErr(w, http.StatusInternalServerError, "failed to store audit event")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]bool{"stored": true})
}

func (s *Server) listAudit(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAccess(w, r, rbac.PermUsersManage, ""); !ok {
		return
	}
	limit, err := auditLimit(r.URL.Query().Get("limit"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusInternalServerError, "audit store unavailable")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	events, err := s.Store.ListAudit(ctx, strings.TrimSpace(r.URL.Query().Get("actor")), limit)
	if err != nil {
		log.Printf("list audit: %v", err)
		writeErr(w, http.StatusInternalServerError, "failed to list audit events")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func auditLimit(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 50, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, errInvalidLimit
	}
	if n > 200 {
		n = 200
	}
	return int64(n), nil
}

type limitError string

func (e limitError) Error() string { return string(e) }

const errInvalidLimit limitError = "invalid limit"

package httpapi

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"auth-server/internal/store"
	"auth-server/internal/token"
)

func (s *Server) oidcLogin(w http.ResponseWriter, r *http.Request) {
	if s.OIDC == nil || !s.OIDC.Enabled() {
		writeErr(w, http.StatusNotFound, "oidc is not configured")
		return
	}
	var body struct {
		IDToken     string `json:"id_token"`
		AccessToken string `json:"access_token"`
		Token       string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	raw := body.IDToken
	if raw == "" {
		raw = body.AccessToken
	}
	if raw == "" {
		raw = body.Token
	}
	if raw == "" {
		writeErr(w, http.StatusBadRequest, "id_token is required")
		return
	}
	sub, err := s.OIDC.Subject(raw)
	if err != nil {
		s.auditAuth("", "login", "oidc", false)
		writeErr(w, http.StatusUnauthorized, "invalid identity token")
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusInternalServerError, "user store unavailable")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	user, err := s.Store.UserForOIDC(ctx, sub)
	if err != nil {
		if errors.Is(err, store.ErrNoLocalUser) || errors.Is(err, store.ErrUserDisabled) {
			s.auditAuth(sub, "login", "oidc", false)
			writeErr(w, http.StatusForbidden, "no local user for this identity")
			return
		}
		log.Printf("oidc user: %v", err)
		s.auditAuth(sub, "login", "oidc", false)
		writeErr(w, http.StatusInternalServerError, "failed to load user")
		return
	}
	grants, err := s.Store.Grants(ctx, user.ID)
	if err != nil {
		s.auditAuth(user.ID, "login", user.Username, false)
		writeErr(w, http.StatusInternalServerError, "failed to load roles")
		return
	}
	access, err := s.Key.SignAccess(user.ID, user.Username, grants)
	if err != nil {
		s.auditAuth(user.ID, "login", user.Username, false)
		writeErr(w, http.StatusInternalServerError, "failed to sign token")
		return
	}
	s.auditAuth(user.ID, "login", user.Username, true)
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": access,
		"token_type":   "Bearer",
		"expires_in":   int(token.AccessTTL.Seconds()),
	})
}

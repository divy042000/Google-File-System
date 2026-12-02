package httpapi

import (
	"log"
	"net/http"

	"auth-server/internal/rbac"
)

func (s *Server) rotateKey(w http.ResponseWriter, r *http.Request) {
	// users:manage is required because roles:manage only edits role documents and is too weak to rotate the signing key.
	claims, ok := s.requireAccess(w, r, rbac.PermUsersManage, "")
	if !ok {
		return
	}
	if s.Key == nil {
		writeErr(w, http.StatusInternalServerError, "signing key unavailable")
		return
	}
	kid, err := s.Key.Rotate()
	if err != nil {
		log.Printf("rotate signing key: %v", err)
		s.auditAuth(claims.Subject, "key.rotate", "", false)
		writeErr(w, http.StatusInternalServerError, "failed to rotate signing key")
		return
	}
	s.auditAuth(claims.Subject, "key.rotate", kid, true)
	log.Printf("rotated signing kid=%s", kid)
	writeJSON(w, http.StatusOK, map[string]string{"kid": kid})
}

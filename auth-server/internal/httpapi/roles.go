package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"

	"auth-server/internal/rbac"
	"auth-server/internal/store"
)

func (s *Server) createRole(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.requireAccess(w, r, rbac.PermRolesManage, "")
	if !ok {
		return
	}
	var body struct {
		Name        string   `json:"name"`
		Permissions []string `json:"permissions"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	name := strings.TrimSpace(body.Name)
	if err := rbac.ValidRoleName(name); err != nil {
		s.auditAuth(claims.Subject, "role.create", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := rbac.BuiltInMutationError(name); err != nil {
		s.auditAuth(claims.Subject, "role.create", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	perms, err := rbac.NormalizePermissions(body.Permissions)
	if err != nil {
		s.auditAuth(claims.Subject, "role.create", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusInternalServerError, "role store unavailable")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	if err := s.Store.CreateRole(ctx, name, perms); err != nil {
		s.auditAuth(claims.Subject, "role.create", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	s.auditAuth(claims.Subject, "role.create", name, true)
	writeJSON(w, http.StatusCreated, map[string]any{"name": name, "permissions": perms})
}

func (s *Server) updateRole(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.requireAccess(w, r, rbac.PermRolesManage, "")
	if !ok {
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	var body struct {
		Name        string   `json:"name"`
		Permissions []string `json:"permissions"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if body.Name != "" && strings.TrimSpace(body.Name) != name {
		s.auditAuth(claims.Subject, "role.update", name, false)
		writeErr(w, http.StatusBadRequest, "cannot rename role")
		return
	}
	if err := rbac.BuiltInMutationError(name); err != nil {
		s.auditAuth(claims.Subject, "role.update", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	perms, err := rbac.NormalizePermissions(body.Permissions)
	if err != nil {
		s.auditAuth(claims.Subject, "role.update", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusInternalServerError, "role store unavailable")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	if err := s.Store.UpdateRole(ctx, name, perms); err != nil {
		s.auditAuth(claims.Subject, "role.update", name, false)
		code := http.StatusBadRequest
		if strings.Contains(err.Error(), "not found") {
			code = http.StatusNotFound
		}
		writeErr(w, code, err.Error())
		return
	}
	s.auditAuth(claims.Subject, "role.update", name, true)
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "permissions": perms})
}

func (s *Server) deleteRole(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.requireAccess(w, r, rbac.PermRolesManage, "")
	if !ok {
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	if err := rbac.BuiltInMutationError(name); err != nil {
		s.auditAuth(claims.Subject, "role.delete", name, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeErr(w, http.StatusMethodNotAllowed, "deleting roles is not supported")
}

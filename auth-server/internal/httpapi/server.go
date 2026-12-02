package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"

	"auth-server/internal/rbac"
	"auth-server/internal/store"
	"auth-server/internal/token"
)

// oidcVerifier checks an external provider token. That token is exchanged for a
// ShardFS access JWT and is never a capability or a chunk credential.
type oidcVerifier interface {
	Enabled() bool
	Subject(token string) (string, error)
}

// revocationStore persists revoked access-token jti values.
// *store.Store implements it against Mongo database gfs_auth.
type revocationStore interface {
	Revoke(ctx context.Context, jti, subject string, expiresAt time.Time) error
	IsRevoked(ctx context.Context, jti string) (bool, error)
	ListUnexpired(ctx context.Context) ([]string, error)
}

type Server struct {
	Store         *store.Store
	Key           *token.Key
	ServiceSecret string
	// OIDC is disabled when nil or when the provider settings are unset.
	OIDC oidcVerifier
	// Revocations overrides Store for tests. Production leaves it nil.
	Revocations revocationStore
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /.well-known/jwks.json", s.jwks)
	mux.HandleFunc("POST /v1/auth/login", s.login)
	mux.HandleFunc("POST /v1/auth/oidc", s.oidcLogin)
	mux.HandleFunc("POST /v1/auth/revoke", s.revoke)
	mux.HandleFunc("GET /v1/auth/revocations", s.listRevocations)
	mux.HandleFunc("POST /v1/users", s.createUser)
	mux.HandleFunc("POST /v1/bindings", s.createBinding)
	mux.HandleFunc("POST /v1/roles", s.createRole)
	mux.HandleFunc("PUT /v1/roles/{name}", s.updateRole)
	mux.HandleFunc("DELETE /v1/roles/{name}", s.deleteRole)
	mux.HandleFunc("POST /v1/keys/rotate", s.rotateKey)
	mux.HandleFunc("POST /v1/audit", s.postAudit)
	mux.HandleFunc("GET /v1/audit", s.listAudit)
	mux.HandleFunc("POST /v1/capabilities", s.capability)
	mux.HandleFunc("POST /v1/capabilities/revoke-file", s.revokeFile)
	mux.HandleFunc("POST /v1/service-token", s.serviceToken)
	return mux
}

func (s *Server) jwks(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Key.JWKS())
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	user, err := s.Store.Authenticate(ctx, body.Username, body.Password)
	if err != nil {
		// Login has no token yet, so the actor is the submitted username. The password is not recorded.
		s.auditAuth(body.Username, "login", body.Username, false)
		writeErr(w, http.StatusUnauthorized, "invalid username or password")
		return
	}
	grants, err := s.Store.Grants(ctx, user.ID)
	if err != nil {
		s.auditAuth(user.ID, "login", user.Username, false)
		writeErr(w, http.StatusInternalServerError, "failed to load roles")
		return
	}
	raw, err := s.Key.SignAccess(user.ID, user.Username, grants)
	if err != nil {
		s.auditAuth(user.ID, "login", user.Username, false)
		writeErr(w, http.StatusInternalServerError, "failed to sign token")
		return
	}
	s.auditAuth(user.ID, "login", user.Username, true)
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": raw,
		"token_type":   "Bearer",
		"expires_in":   int(token.AccessTTL.Seconds()),
	})
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.requireAccess(w, r, rbac.PermUsersManage, "")
	if !ok {
		return
	}
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
		OIDCSub  string `json:"oidc_sub"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	if err := s.Store.CreateUserWithOIDC(ctx, body.Username, body.Password, body.OIDCSub); err != nil {
		s.auditAuth(claims.Subject, "user.create", body.Username, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	s.auditAuth(claims.Subject, "user.create", body.Username, true)
	writeJSON(w, http.StatusCreated, map[string]string{"username": body.Username})
}

func (s *Server) createBinding(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.requireAccess(w, r, rbac.PermUsersManage, "")
	if !ok {
		return
	}
	var body struct {
		Username string `json:"username"`
		Role     string `json:"role"`
		Resource string `json:"resource"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	if err := s.Store.CreateBinding(ctx, body.Username, body.Role, body.Resource); err != nil {
		s.auditAuth(claims.Subject, "binding.create", body.Username+" "+body.Role, false)
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	s.auditAuth(claims.Subject, "binding.create", body.Username+" "+body.Role, true)
	writeJSON(w, http.StatusCreated, map[string]string{"username": body.Username, "role": body.Role})
}

func (s *Server) capability(w http.ResponseWriter, r *http.Request) {
	var body struct {
		FileID      string   `json:"file_id"`
		FileName    string   `json:"file_name"`
		Op          string   `json:"op"`
		ChunkHashes []string `json:"chunk_hashes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	perm := permForOp(body.Op)
	if perm == "" || body.FileID == "" || body.FileName == "" {
		writeErr(w, http.StatusBadRequest, "file_id, file_name, and op are required")
		return
	}
	remote, err := rbac.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	body.FileName = remote
	claims, ok := s.requireAccess(w, r, perm, body.FileName)
	if !ok {
		return
	}
	raw, err := s.Key.SignCapabilityWithChunks(claims.Subject, body.FileID, body.FileName, body.Op, body.ChunkHashes)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to sign capability")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"capability": raw,
		"expires_in": int(token.CapabilityTTL.Seconds()),
	})
}

func (s *Server) serviceToken(w http.ResponseWriter, r *http.Request) {
	got := r.Header.Get("X-Service-Secret")
	if s.ServiceSecret == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.ServiceSecret)) != 1 {
		writeErr(w, http.StatusUnauthorized, "invalid service secret")
		return
	}
	subject := r.Header.Get("X-Service-Name")
	if subject == "" {
		subject = "shardfs-service"
	}
	raw, err := s.Key.SignService(subject)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to sign service token")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": raw,
		"token_type":   "Bearer",
		"expires_in":   int(token.ServiceTTL.Seconds()),
	})
}

func (s *Server) revoke(w http.ResponseWriter, r *http.Request) {
	raw := bearer(r.Header.Get("Authorization"))
	if raw == "" {
		writeErr(w, http.StatusUnauthorized, "missing bearer token")
		return
	}
	claims, err := s.Key.ParseAccess(raw)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "invalid access token")
		return
	}
	var body struct {
		JTI string `json:"jti"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			writeErr(w, http.StatusBadRequest, "invalid json")
			return
		}
	}
	if body.JTI != "" && subtle.ConstantTimeCompare([]byte(body.JTI), []byte(claims.ID)) != 1 {
		s.auditAuth(claims.Subject, "revoke", claims.ID, false)
		writeErr(w, http.StatusForbidden, "can only revoke your own token")
		return
	}
	rs := s.revStore()
	if rs == nil {
		writeErr(w, http.StatusInternalServerError, "revocation store unavailable")
		return
	}
	exp := time.Now().Add(token.AccessTTL)
	if claims.ExpiresAt != nil {
		exp = claims.ExpiresAt.Time
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	if err := rs.Revoke(ctx, claims.ID, claims.Subject, exp); err != nil {
		log.Printf("revoke: %v", err)
		s.auditAuth(claims.Subject, "revoke", claims.ID, false)
		writeErr(w, http.StatusInternalServerError, "failed to revoke token")
		return
	}
	s.auditAuth(claims.Subject, "revoke", claims.ID, true)
	writeJSON(w, http.StatusOK, map[string]any{"revoked": true, "jti": claims.ID})
}

func (s *Server) listRevocations(w http.ResponseWriter, r *http.Request) {
	rs := s.revStore()
	if rs == nil {
		writeJSON(w, http.StatusOK, map[string]any{"jtis": []string{}})
		return
	}
	ctx, cancel := store.Timeout()
	defer cancel()
	jtis, err := rs.ListUnexpired(ctx)
	if err != nil {
		log.Printf("list revocations: %v", err)
		writeErr(w, http.StatusInternalServerError, "failed to list revocations")
		return
	}
	if jtis == nil {
		jtis = []string{}
	}
	sort.Strings(jtis)
	writeJSON(w, http.StatusOK, map[string]any{"jtis": jtis})
}

func (s *Server) revStore() revocationStore {
	if s.Revocations != nil {
		return s.Revocations
	}
	if s.Store == nil {
		return nil
	}
	return s.Store
}

func (s *Server) revokeFile(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.requireAccess(w, r, rbac.PermFilesWrite, "")
	if !ok {
		return
	}
	var body struct {
		FileName string `json:"file_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	path, err := rbac.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !rbac.Allows(claims.Grants, rbac.PermFilesWrite, path) {
		writeErr(w, http.StatusForbidden, "missing permission files:write")
		return
	}
	until := time.Now().Add(token.CapabilityTTL)
	s.Key.RevokeFile(path, until)
	s.auditAuth(claims.Subject, "capability.revoke_file", path, true)
	writeJSON(w, http.StatusOK, map[string]any{"revoked_file": path, "until": until.UTC().Format(time.RFC3339)})
}

func (s *Server) requireAccess(w http.ResponseWriter, r *http.Request, perm, fileName string) (*token.AccessClaims, bool) {
	raw := bearer(r.Header.Get("Authorization"))
	if raw == "" {
		writeErr(w, http.StatusUnauthorized, "missing bearer token")
		return nil, false
	}
	claims, err := s.Key.ParseAccess(raw)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "invalid access token")
		return nil, false
	}
	if !rbac.Allows(claims.Grants, perm, fileName) {
		writeErr(w, http.StatusForbidden, "missing permission "+perm)
		return nil, false
	}
	return claims, true
}

func permForOp(op string) string {
	switch op {
	case "read":
		return rbac.PermFilesRead
	case "write":
		return rbac.PermFilesWrite
	default:
		return ""
	}
}

func bearer(h string) string {
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write json: %v", err)
	}
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

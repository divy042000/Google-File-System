package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"api-gateway/internal/authz"
	"api-gateway/internal/jwks"
	"api-gateway/internal/master"
	"api-gateway/internal/quota"
)

type Server struct {
	Keys    *jwks.Cache
	Master  *master.Client
	AuthURL string
	// ServiceSecret posts audit events to the auth server. It is the same value used for service tokens.
	ServiceSecret string
	HTTP          *http.Client
	// Quota limits authenticated requests per subject. Nil disables limiting.
	Quota *quota.Limiter
	// Storage enforces per-subject byte caps (persisted when configured).
	Storage *quota.PersistentStorage
	// Control reaches the master HEALTH_ADDR HTTP API (dirs/drain/admin).
	Control *master.Control
}

func (s *Server) Handler() http.Handler {
	if s.HTTP == nil {
		s.HTTP = &http.Client{Timeout: 10 * time.Second}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.Master == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "reason": "no_master"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.Handle("GET /admin", adminHandler())
	mux.Handle("GET /admin/", adminHandler())
	mux.HandleFunc("GET /v1/admin/cluster", s.adminCluster)
	mux.HandleFunc("POST /v1/admin/drain", s.adminDrain)
	mux.HandleFunc("POST /v1/admin/rebalance", s.adminRebalance)
	mux.HandleFunc("POST /v1/admin/compact", s.adminCompact)
	mux.HandleFunc("POST /v1/dirs", s.mkdir)
	mux.HandleFunc("DELETE /v1/dirs", s.rmdir)
	mux.HandleFunc("GET /v1/dirs", s.listDir)
	mux.HandleFunc("POST /v1/dirs/rename", s.renamePath)
	mux.HandleFunc("PUT /v1/files", s.overwriteFile)
	mux.HandleFunc("POST /v1/files/append", s.appendFile)
	mux.HandleFunc("POST /v1/files", s.createFile)
	mux.HandleFunc("GET /v1/files", s.getFile)
	mux.HandleFunc("DELETE /v1/files", s.deleteFile)
	mux.HandleFunc("POST /v1/capabilities", s.renewCapability)
	mux.HandleFunc("POST /v1/capabilities/revoke-file", s.revokeFileCaps)
	mux.HandleFunc("GET /v1/sync/changes", s.syncChanges)
	mux.HandleFunc("GET /v1/sync/watch", s.syncWatch)
	return mux
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte("# HELP shardfs_gateway_up Gateway process is up.\n# TYPE shardfs_gateway_up gauge\nshardfs_gateway_up 1\n"))
}

func (s *Server) createFile(w http.ResponseWriter, r *http.Request) {
	raw := bearer(r)
	claims, ok := s.authorize(w, raw, "files:write", "")
	if !ok {
		return
	}
	resource := ""
	recorded := false
	defer func() { s.record(claims.Subject, "file.create", resource, recorded) }()
	var body struct {
		FileName        string  `json:"file_name"`
		FileFormat      string  `json:"file_format"`
		TotalSize       int64   `json:"total_size"`
		ChunkCount      int32   `json:"chunk_count"`
		ChunkSizes      []int64 `json:"chunk_sizes"`
		ChunkHashes     []string `json:"chunk_hashes"`
		Timestamp       int64   `json:"timestamp"`
		Priority        int32   `json:"priority"`
		RedundancyLevel int32   `json:"redundancy_level"`
		CompressionUsed bool    `json:"compression_used"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if body.FileName == "" || body.ChunkCount <= 0 {
		writeErr(w, http.StatusBadRequest, "file_name and chunk_count are required")
		return
	}
	remote, err := authz.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	body.FileName = remote
	resource = body.FileName
	if !authz.Allows(toGrants(claims.Grants), "files:write", body.FileName) {
		writeErr(w, http.StatusForbidden, "missing permission files:write")
		return
	}
	if s.Storage != nil && !s.Storage.Allow(claims.Subject, body.TotalSize) {
		writeErr(w, http.StatusInsufficientStorage, "storage quota exceeded")
		return
	}
	rec, err := s.Master.Register(r.Context(), master.RegisterInput{
		FileName:        body.FileName,
		FileFormat:      body.FileFormat,
		TotalSize:       body.TotalSize,
		ChunkCount:      body.ChunkCount,
		ChunkSizes:      body.ChunkSizes,
		ChunkHashes:     body.ChunkHashes,
		Timestamp:       body.Timestamp,
		ClientID:        claims.Subject,
		Priority:        body.Priority,
		RedundancyLevel: body.RedundancyLevel,
		CompressionUsed: body.CompressionUsed,
	})
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	capToken, err := s.mint(raw, rec.FileID, body.FileName, "write", body.ChunkHashes)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if s.Storage != nil {
		s.Storage.Add(claims.Subject, body.TotalSize)
	}
	recorded = true
	writeJSON(w, http.StatusCreated, map[string]any{
		"file_id":           rec.FileID,
		"client_id":         claims.Subject,
		"chunk_assignments": rec.Assignments,
		"capability":        capToken,
	})
}

func (s *Server) getFile(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.URL.Query().Get("name")) == "" {
		s.listFiles(w, r)
		return
	}
	name, ok := remoteName(w, r.URL.Query().Get("name"))
	if !ok {
		return
	}
	raw := bearer(r)
	claims, ok := s.authorize(w, raw, "files:read", name)
	if !ok {
		return
	}
	recorded := false
	defer func() { s.record(claims.Subject, "file.read", name, recorded) }()
	rec, err := s.Master.Metadata(r.Context(), name, claims.Subject)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	fileID := rec.FileID
	if fileID == "" {
		fileID = claims.Subject
	}
	capToken, err := s.mint(raw, fileID, name, "read", rec.ChunkHashes)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	recorded = true
	writeJSON(w, http.StatusOK, map[string]any{
		"file_id":           fileID,
		"file_format":       rec.FileFormat,
		"total_size":        rec.TotalSize,
		"chunk_count":       rec.ChunkCount,
		"chunk_hashes":      rec.ChunkHashes,
		"client_id":         rec.ClientID,
		"chunk_assignments": rec.Assignments,
		"capability":        capToken,
	})
}

func (s *Server) listFiles(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:read", "")
	if !ok {
		return
	}
	recorded := false
	defer func() { s.record(claims.Subject, "file.list", "files", recorded) }()
	if s.Master == nil {
		writeErr(w, http.StatusBadGateway, "master unavailable")
		return
	}
	recs, err := s.Master.List(r.Context(), claims.Subject)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	files := make([]listedFile, 0, len(recs))
	for _, rec := range recs {
		files = append(files, listedFile{
			FileName:   rec.FileName,
			FileID:     rec.FileID,
			TotalSize:  rec.TotalSize,
			ChunkCount: rec.ChunkCount,
		})
	}
	recorded = true
	writeJSON(w, http.StatusOK, map[string]any{"files": filterReadable(toGrants(claims.Grants), files)})
}

type listedFile struct {
	FileName   string `json:"file_name"`
	FileID     string `json:"file_id"`
	TotalSize  int64  `json:"total_size"`
	ChunkCount int32  `json:"chunk_count"`
}

// filterReadable keeps names the access token may read. A star grant keeps
// every name in the list. A prefix grant drops sibling prefixes and other paths.
func filterReadable(grants []authz.Grant, files []listedFile) []listedFile {
	out := make([]listedFile, 0, len(files))
	for _, f := range files {
		if authz.Allows(grants, "files:read", f.FileName) {
			out = append(out, f)
		}
	}
	return out
}

func (s *Server) appendFile(w http.ResponseWriter, r *http.Request) {
	raw := bearer(r)
	claims, ok := s.authorize(w, raw, "files:write", "")
	if !ok {
		return
	}
	resource := ""
	recorded := false
	defer func() { s.record(claims.Subject, "file.append", resource, recorded) }()
	var body struct {
		FileName    string   `json:"file_name"`
		TotalSize   int64    `json:"total_size"`
		ChunkCount  int32    `json:"chunk_count"`
		ChunkSizes  []int64  `json:"chunk_sizes"`
		ChunkHashes []string `json:"chunk_hashes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if body.FileName == "" || body.ChunkCount <= 0 {
		writeErr(w, http.StatusBadRequest, "file_name and chunk_count are required")
		return
	}
	remote, err := authz.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	resource = remote
	if !authz.Allows(toGrants(claims.Grants), "files:write", remote) {
		writeErr(w, http.StatusForbidden, "missing permission files:write")
		return
	}
	if s.Storage != nil && !s.Storage.Allow(claims.Subject, body.TotalSize) {
		writeErr(w, http.StatusInsufficientStorage, "storage quota exceeded")
		return
	}
	if s.Master == nil {
		writeErr(w, http.StatusBadGateway, "master unavailable")
		return
	}
	rec, err := s.Master.Append(r.Context(), master.AppendInput{
		FileName:    remote,
		TotalSize:   body.TotalSize,
		ChunkCount:  body.ChunkCount,
		ChunkSizes:  body.ChunkSizes,
		ChunkHashes: body.ChunkHashes,
		ClientID:    claims.Subject,
	})
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	capToken, err := s.mint(raw, rec.FileID, remote, "write", body.ChunkHashes)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if s.Storage != nil {
		s.Storage.Add(claims.Subject, body.TotalSize)
	}
	recorded = true
	writeJSON(w, http.StatusOK, map[string]any{
		"file_id":           rec.FileID,
		"chunk_assignments": rec.Assignments,
		"capability":        capToken,
	})
}

func (s *Server) deleteFile(w http.ResponseWriter, r *http.Request) {
	name, ok := remoteName(w, r.URL.Query().Get("name"))
	if !ok {
		return
	}
	raw := bearer(r)
	claims, ok := s.authorize(w, raw, "files:delete", name)
	if !ok {
		return
	}
	recorded := false
	defer func() { s.record(claims.Subject, "file.delete", name, recorded) }()
	var releaseBytes int64
	if s.Storage != nil && s.Master != nil {
		if meta, err := s.Master.Metadata(r.Context(), name, claims.Subject); err == nil {
			releaseBytes = meta.TotalSize
		}
	}
	if err := s.Master.Delete(r.Context(), name, claims.Subject); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if s.Storage != nil && releaseBytes > 0 {
		s.Storage.Release(claims.Subject, releaseBytes)
	}
	recorded = true
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "file_name": name})
}

func (s *Server) adminCluster(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:read", "")
	if !ok {
		return
	}
	used, limit := int64(0), int64(0)
	if s.Storage != nil {
		used, limit = s.Storage.Usage(claims.Subject)
	}
	fileCount := 0
	if s.Master != nil {
		if recs, err := s.Master.List(r.Context(), claims.Subject); err == nil {
			fileCount = len(recs)
		}
	}
	out := map[string]any{
		"gateway":     "ok",
		"subject":     claims.Subject,
		"file_count":  fileCount,
		"bytes_used":  used,
		"bytes_limit": limit,
		"master":      s.Master != nil,
	}
	if s.Control != nil {
		if st, err := s.Control.Status(r.Context()); err == nil {
			out["cluster"] = st
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) renewCapability(w http.ResponseWriter, r *http.Request) {
	raw := bearer(r)
	var body struct {
		FileID   string `json:"file_id"`
		FileName string `json:"file_name"`
		Op       string `json:"op"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	perm := permForOp(body.Op)
	if perm == "" || body.FileName == "" {
		writeErr(w, http.StatusBadRequest, "file_name and op are required")
		return
	}
	remote, err := authz.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	claims, ok := s.authorize(w, raw, perm, remote)
	if !ok {
		return
	}
	recorded := false
	defer func() { s.record(claims.Subject, "capability.renew", remote, recorded) }()
	fileID := body.FileID
	var chunkHashes []string
	if s.Master != nil {
		rec, err := s.Master.Metadata(r.Context(), remote, claims.Subject)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err.Error())
			return
		}
		if fileID != "" && rec.FileID != "" && rec.FileID != fileID {
			writeErr(w, http.StatusForbidden, "file_id does not match this path")
			return
		}
		if rec.FileID != "" {
			fileID = rec.FileID
		}
		chunkHashes = rec.ChunkHashes
	}
	if fileID == "" {
		writeErr(w, http.StatusBadRequest, "file_id is required")
		return
	}
	capToken, err := s.mint(raw, fileID, remote, body.Op, chunkHashes)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	recorded = true
	writeJSON(w, http.StatusOK, map[string]any{"capability": capToken, "file_id": fileID, "file_name": remote})
}

func permForOp(op string) string {
	switch op {
	case "read":
		return "files:read"
	case "write":
		return "files:write"
	default:
		return ""
	}
}

func remoteName(w http.ResponseWriter, raw string) (string, bool) {
	if strings.TrimSpace(raw) == "" {
		writeErr(w, http.StatusBadRequest, "name is required")
		return "", false
	}
	name, err := authz.CanonicalRemote(raw)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return "", false
	}
	return name, true
}

func (s *Server) authorize(w http.ResponseWriter, raw, perm, fileName string) (*jwks.AccessClaims, bool) {
	if raw == "" {
		writeErr(w, http.StatusUnauthorized, "missing bearer token")
		return nil, false
	}
	claims, err := s.Keys.ParseAccess(raw)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "invalid access token")
		return nil, false
	}
	if s.Quota != nil && !s.Quota.Allow(claims.Subject) {
		writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
		return nil, false
	}
	grants := toGrants(claims.Grants)
	if fileName != "" && !authz.Allows(grants, perm, fileName) {
		writeErr(w, http.StatusForbidden, "missing permission "+perm)
		return nil, false
	}
	if fileName == "" && !authz.Allows(grants, perm, "") && !hasPerm(claims.Permissions, perm) {
		writeErr(w, http.StatusForbidden, "missing permission "+perm)
		return nil, false
	}
	return claims, true
}

func (s *Server) mint(accessToken, fileID, fileName, op string, chunkHashes []string) (string, error) {
	payloadBody := map[string]any{
		"file_id":   fileID,
		"file_name": fileName,
		"op":        op,
	}
	if len(chunkHashes) > 0 {
		payloadBody["chunk_hashes"] = chunkHashes
	}
	body, _ := json.Marshal(payloadBody)
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(s.AuthURL, "/")+"/v1/capabilities", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := s.HTTP.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", errStatus(resp.StatusCode, payload)
	}
	var out struct {
		Capability string `json:"capability"`
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return "", err
	}
	if out.Capability == "" {
		return "", errStatus(resp.StatusCode, payload)
	}
	return out.Capability, nil
}

func toGrants(in []jwks.Grant) []authz.Grant {
	out := make([]authz.Grant, len(in))
	for i, g := range in {
		out[i] = authz.Grant{Permission: g.Permission, Resource: g.Resource}
	}
	return out
}

func hasPerm(perms []string, perm string) bool {
	for _, p := range perms {
		if p == perm {
			return true
		}
	}
	return false
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

type statusErr struct{ msg string }

func (e statusErr) Error() string { return e.msg }

func errStatus(code int, body []byte) error {
	var parsed struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(body, &parsed)
	if parsed.Error == "" {
		parsed.Error = string(body)
	}
	log.Printf("auth capability status %d: %s", code, parsed.Error)
	return statusErr{msg: parsed.Error}
}

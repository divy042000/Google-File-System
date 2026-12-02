package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"

	"api-gateway/internal/authz"
	"api-gateway/internal/master"
)

func (s *Server) mkdir(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:write", "")
	if !ok {
		return
	}
	var body struct {
		Path string `json:"path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	path, err := authz.CanonicalRemote(body.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	if err := s.Control.Mkdir(r.Context(), path, claims.Subject); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"created": path})
}

func (s *Server) rmdir(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:delete", "")
	if !ok {
		return
	}
	path, err := authz.CanonicalRemote(r.URL.Query().Get("path"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	if err := s.Control.Rmdir(r.Context(), path, claims.Subject); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": path})
}

func (s *Server) listDir(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:read", "")
	if !ok {
		return
	}
	path := r.URL.Query().Get("path")
	if path == "" {
		path = "/"
	}
	if path != "/" {
		var err error
		path, err = authz.CanonicalRemote(path)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	out, err := s.Control.ListDir(r.Context(), path, claims.Subject)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) renamePath(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.authorize(w, bearer(r), "files:write", "")
	if !ok {
		return
	}
	var body struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	from, err := authz.CanonicalRemote(body.From)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	to, err := authz.CanonicalRemote(body.To)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	if err := s.Control.Rename(r.Context(), from, to, claims.Subject); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"renamed": true, "from": from, "to": to})
}

func (s *Server) overwriteFile(w http.ResponseWriter, r *http.Request) {
	raw := bearer(r)
	claims, ok := s.authorize(w, raw, "files:write", "")
	if !ok {
		return
	}
	var body struct {
		FileName        string   `json:"file_name"`
		FileFormat      string   `json:"file_format"`
		TotalSize       int64    `json:"total_size"`
		ChunkCount      int32    `json:"chunk_count"`
		ChunkSizes      []int64  `json:"chunk_sizes"`
		ChunkHashes     []string `json:"chunk_hashes"`
		Timestamp       int64    `json:"timestamp"`
		Priority        int32    `json:"priority"`
		RedundancyLevel int32    `json:"redundancy_level"`
		CompressionUsed bool     `json:"compression_used"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	remote, err := authz.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	body.FileName = remote
	if !authz.Allows(toGrants(claims.Grants), "files:write", body.FileName) {
		writeErr(w, http.StatusForbidden, "missing permission files:write")
		return
	}
	if s.Storage != nil && !s.Storage.Allow(claims.Subject, body.TotalSize) {
		writeErr(w, http.StatusInsufficientStorage, "storage quota exceeded")
		return
	}
	if s.Master != nil {
		_ = s.Master.Delete(r.Context(), body.FileName, claims.Subject)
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
	writeJSON(w, http.StatusOK, map[string]any{
		"file_id":           rec.FileID,
		"client_id":         claims.Subject,
		"chunk_assignments": rec.Assignments,
		"capability":        capToken,
		"overwritten":       true,
	})
}

func (s *Server) adminDrain(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authorize(w, bearer(r), "files:write", ""); !ok {
		return
	}
	var body struct {
		ServerID string `json:"server_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ServerID == "" {
		writeErr(w, http.StatusBadRequest, "server_id required")
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	if err := s.Control.Drain(r.Context(), body.ServerID); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"draining": body.ServerID})
}

func (s *Server) adminRebalance(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authorize(w, bearer(r), "files:write", ""); !ok {
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	if err := s.Control.Rebalance(r.Context()); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "rebalance_started"})
}

func (s *Server) adminCompact(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authorize(w, bearer(r), "files:write", ""); !ok {
		return
	}
	if s.Control == nil {
		writeErr(w, http.StatusBadGateway, "master control unavailable")
		return
	}
	if err := s.Control.Compact(r.Context()); err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "compaction_started"})
}

func (s *Server) revokeFileCaps(w http.ResponseWriter, r *http.Request) {
	raw := bearer(r)
	claims, ok := s.authorize(w, raw, "files:write", "")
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
	path, err := authz.CanonicalRemote(body.FileName)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	payload, _ := json.Marshal(map[string]string{"file_name": path})
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(s.AuthURL, "/")+"/v1/capabilities/revoke-file", bytes.NewReader(payload))
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+raw)
	resp, err := s.HTTP.Do(req)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	defer resp.Body.Close()
	writeJSON(w, resp.StatusCode, map[string]any{"revoked_file": path, "subject": claims.Subject, "status": resp.StatusCode})
}

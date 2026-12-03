package server

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
)

func (ms *MasterServer) registerControlHTTP(mux *http.ServeMux) {
	mux.HandleFunc("/v1/dirs", ms.handleDirs)
	mux.HandleFunc("/v1/dirs/rename", ms.handleDirRename)
	mux.HandleFunc("/v1/servers/drain", ms.handleDrain)
	mux.HandleFunc("/v1/servers/rebalance", ms.handleRebalance)
	mux.HandleFunc("/v1/admin/status", ms.handleAdminStatus)
	mux.HandleFunc("/v1/compaction/run", ms.handleCompaction)
	mux.HandleFunc("/v1/sync/changes", ms.handleSyncChanges)
	mux.HandleFunc("/v1/sync/watch", ms.handleSyncWatch)
}

func writeHTTPJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeHTTPErr(w http.ResponseWriter, code int, msg string) {
	writeHTTPJSON(w, code, map[string]string{"error": msg})
}

func (ms *MasterServer) handleDirs(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	clientID := r.URL.Query().Get("client_id")
	switch r.Method {
	case http.MethodPost:
		var body struct {
			Path     string `json:"path"`
			ClientID string `json:"client_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeHTTPErr(w, http.StatusBadRequest, "invalid json")
			return
		}
		if body.ClientID != "" {
			clientID = body.ClientID
		}
		if err := ms.Mkdir(ctx, body.Path, clientID); err != nil {
			writeHTTPErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeHTTPJSON(w, http.StatusCreated, map[string]any{"created": body.Path})
	case http.MethodDelete:
		p := r.URL.Query().Get("path")
		if err := ms.Rmdir(ctx, p, clientID); err != nil {
			if err == mongo.ErrNoDocuments {
				writeHTTPErr(w, http.StatusNotFound, "directory not found")
				return
			}
			writeHTTPErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeHTTPJSON(w, http.StatusOK, map[string]any{"deleted": p})
	case http.MethodGet:
		p := r.URL.Query().Get("path")
		if p == "" {
			p = "/"
		}
		dirs, files, err := ms.ListDir(ctx, p, clientID)
		if err != nil {
			writeHTTPErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeHTTPJSON(w, http.StatusOK, map[string]any{"path": p, "dirs": dirs, "files": files})
	default:
		writeHTTPErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (ms *MasterServer) handleDirRename(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeHTTPErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var body struct {
		From     string `json:"from"`
		To       string `json:"to"`
		ClientID string `json:"client_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeHTTPErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	if err := ms.RenamePath(ctx, body.From, body.To, body.ClientID); err != nil {
		writeHTTPErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeHTTPJSON(w, http.StatusOK, map[string]any{"renamed": true, "from": body.From, "to": body.To})
}

func (ms *MasterServer) handleDrain(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeHTTPErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var body struct {
		ServerID string `json:"server_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ServerID == "" {
		writeHTTPErr(w, http.StatusBadRequest, "server_id required")
		return
	}
	ms.drainingServers.Store(body.ServerID, true)
	go ms.drainServer(body.ServerID)
	writeHTTPJSON(w, http.StatusAccepted, map[string]any{"draining": body.ServerID})
}

func (ms *MasterServer) handleRebalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeHTTPErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	go ms.runRebalancePass()
	writeHTTPJSON(w, http.StatusAccepted, map[string]string{"status": "rebalance_started"})
}

func (ms *MasterServer) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	holders := ms.chunkHoldersSnapshot()
	pending := 0
	if ms.db != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		n, _ := ms.db.Collection(pendingDeletesCollection).CountDocuments(ctx, map[string]any{})
		cancel()
		pending = int(n)
	}
	draining := []string{}
	ms.drainingServers.Range(func(k, _ any) bool {
		draining = append(draining, k.(string))
		return true
	})
	writeHTTPJSON(w, http.StatusOK, map[string]any{
		"role":            ms.Role(),
		"node_id":         ms.nodeID,
		"primary":         ms.IsPrimary(),
		"chunk_inventory": len(holders),
		"pending_deletes": pending,
		"draining":        draining,
		"servers":         ms.addressByServerSnapshot(),
	})
}

func (ms *MasterServer) handleCompaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeHTTPErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	go ms.runCompactionPass()
	writeHTTPJSON(w, http.StatusAccepted, map[string]string{"status": "compaction_started"})
}

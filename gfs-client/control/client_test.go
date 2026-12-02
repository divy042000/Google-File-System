package control

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLoginAndFileCalls(t *testing.T) {
	var gotAuth, gotMethod, gotName string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/v1/auth/login":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["username"] != "alice" || body["password"] != "secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "access-1"})
		case r.URL.Path == "/v1/files" && r.Method == http.MethodPost:
			_ = json.NewEncoder(w).Encode(FileResult{FileID: "file_1", Capability: "cap-w", Assignments: map[string]Assignment{
				"0": {Leader: "chunk:1", ChunkHash: "abc", ChunkIndex: 0},
			}})
			w.WriteHeader(http.StatusCreated)
		case r.URL.Path == "/v1/files" && r.Method == http.MethodGet:
			gotName = r.URL.Query().Get("name")
			_ = json.NewEncoder(w).Encode(FileResult{FileID: "file_1", Capability: "cap-r", ChunkCount: 1, TotalSize: 4})
		case r.URL.Path == "/v1/files" && r.Method == http.MethodDelete:
			gotName = r.URL.Query().Get("name")
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tok, err := Login(srv.URL, "alice", "secret")
	if err != nil || tok != "access-1" {
		t.Fatalf("login: %v %q", err, tok)
	}
	if _, err := Login(srv.URL, "alice", "bad"); err == nil {
		t.Fatal("bad password was accepted")
	}

	c := New(srv.URL, "access-1")
	reg, err := c.Register(RegisterRequest{FileName: "/data/team-a/n", ChunkCount: 1, ChunkHashes: []string{"abc"}})
	if err != nil || reg.FileID != "file_1" || reg.Capability != "cap-w" || reg.Assignments["0"].Leader != "chunk:1" {
		t.Fatalf("register: %+v %v", reg, err)
	}
	if gotAuth != "Bearer access-1" || gotMethod != http.MethodPost {
		t.Fatalf("register request auth=%q method=%s", gotAuth, gotMethod)
	}
	meta, err := c.Metadata("/data/team a/n")
	if err != nil || meta.Capability != "cap-r" {
		t.Fatalf("metadata: %+v %v", meta, err)
	}
	if gotName != "/data/team a/n" {
		t.Fatalf("name query: %q", gotName)
	}
	if err := c.Delete("/data/team-a/n"); err != nil {
		t.Fatal(err)
	}

	fail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"missing permission files:write"}`))
	}))
	defer fail.Close()
	_, err = New(fail.URL, "access-1").Register(RegisterRequest{FileName: "x", ChunkCount: 1})
	if err == nil || !strings.Contains(err.Error(), "files:write") {
		t.Fatalf("expected gateway error, got %v", err)
	}
}

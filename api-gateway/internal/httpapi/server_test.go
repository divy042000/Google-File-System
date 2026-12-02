package httpapi

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"api-gateway/internal/authz"
	"api-gateway/internal/jwks"

	"github.com/golang-jwt/jwt/v5"
)

func TestGatewayPermissionMatrix(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	kid := "gw"
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "OKP", "crv": "Ed25519", "kid": kid, "x": base64.RawURLEncoding.EncodeToString(pub),
		}}})
	}))
	defer jwksSrv.Close()
	keys := jwks.New(jwksSrv.URL)
	if err := keys.Refresh(); err != nil {
		t.Fatal(err)
	}
	h := (&Server{Keys: keys}).Handler()

	viewer := sign(t, priv, kid, []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}})
	editor := sign(t, priv, kid, []jwks.Grant{
		{Permission: "files:read", Resource: "/data/team-a"},
		{Permission: "files:write", Resource: "/data/team-a"},
		{Permission: "files:delete", Resource: "/data/team-a"},
	})

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("health %d", rr.Code)
	}

	cases := []struct {
		name   string
		method string
		path   string
		token  string
		body   string
		code   int
	}{
		{"read missing token", http.MethodGet, "/v1/files?name=/data/team-a/n", "", "", http.StatusUnauthorized},
		{"read outside prefix", http.MethodGet, "/v1/files?name=/data/other/n", viewer, "", http.StatusForbidden},
		{"read sibling", http.MethodGet, "/v1/files?name=/data/team-ab", viewer, "", http.StatusForbidden},
		{"delete as viewer", http.MethodDelete, "/v1/files?name=/data/team-a/n", viewer, "", http.StatusForbidden},
		{"write outside prefix", http.MethodPost, "/v1/files", editor, `{"file_name":"/data/other/n","chunk_count":1}`, http.StatusForbidden},
		{"local path rejected", http.MethodPost, "/v1/files", editor, `{"file_name":"C:/Users/report.pdf","chunk_count":1}`, http.StatusBadRequest},
		{"write missing name", http.MethodPost, "/v1/files", editor, `{"chunk_count":1}`, http.StatusBadRequest},
		{"delete missing name", http.MethodDelete, "/v1/files", editor, "", http.StatusBadRequest},
	}
	for _, tc := range cases {
		var req *http.Request
		if tc.body == "" {
			req = httptest.NewRequest(tc.method, tc.path, nil)
		} else {
			req = httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != tc.code {
			t.Fatalf("%s: got %d (%s) want %d", tc.name, rr.Code, rr.Body.String(), tc.code)
		}
	}
}

func TestRenewCapability(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "OKP", "crv": "Ed25519", "kid": "gw", "x": base64.RawURLEncoding.EncodeToString(pub),
		}}})
	}))
	defer jwksSrv.Close()
	keys := jwks.New(jwksSrv.URL)
	if err := keys.Refresh(); err != nil {
		t.Fatal(err)
	}
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"capability": "cap-renewed"})
	}))
	defer authSrv.Close()
	h := (&Server{Keys: keys, AuthURL: authSrv.URL}).Handler()
	editor := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:write", Resource: "/data/team-a"}})
	viewer := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}})

	req := httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewBufferString(`{"file_id":"file_1","file_name":"C:/Users/report.pdf","op":"write"}`))
	req.Header.Set("Authorization", "Bearer "+editor)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("local path: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewBufferString(`{"file_id":"file_1","file_name":"/data/team-a/report.pdf","op":"write"}`))
	req.Header.Set("Authorization", "Bearer "+viewer)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("viewer write: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewBufferString(`{"file_id":"file_1","file_name":"/data/team-a/report.pdf","op":"write"}`))
	req.Header.Set("Authorization", "Bearer "+editor)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte("cap-renewed")) {
		t.Fatalf("renew: %d %s", rr.Code, rr.Body.String())
	}
}

func TestListFilesWithoutMaster(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keys := testKeys(t, pub, "gw")
	h := (&Server{Keys: keys}).Handler()
	reader := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}})
	writer := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:write", Resource: "/data/team-a"}})

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/files", nil))
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d %s", rr.Code, rr.Body.String())
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/files", nil)
	req.Header.Set("Authorization", "Bearer "+writer)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("writer list: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/files", nil)
	req.Header.Set("Authorization", "Bearer "+reader)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadGateway || !bytes.Contains(rr.Body.Bytes(), []byte("master unavailable")) {
		t.Fatalf("reader list: %d %s", rr.Code, rr.Body.String())
	}
}

func TestGatewayRejectsRevokedJTI(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const revokedJTI = "jti-revoked"
	keys := testKeys(t, pub, "gw")
	revSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"jtis": []string{revokedJTI}})
	}))
	defer revSrv.Close()
	keys.SetRevocationURL(revSrv.URL)
	if err := keys.RefreshRevocations(); err != nil {
		t.Fatal(err)
	}
	h := (&Server{Keys: keys}).Handler()
	revoked := signJTI(t, priv, "gw", []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}}, revokedJTI)
	live := signJTI(t, priv, "gw", []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}}, "jti-live")

	for _, path := range []string{"/v1/files", "/v1/files?name=/data/team-a/n"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+revoked)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("%s revoked: %d %s", path, rr.Code, rr.Body.String())
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/files", nil)
	req.Header.Set("Authorization", "Bearer "+live)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadGateway || !bytes.Contains(rr.Body.Bytes(), []byte("master unavailable")) {
		t.Fatalf("live list: %d %s", rr.Code, rr.Body.String())
	}
}

func TestFilterReadableGrants(t *testing.T) {
	files := []listedFile{
		{FileName: "/data/team-a/notes", FileID: "a1"},
		{FileName: "/data/team-a/nested/n", FileID: "a2"},
		{FileName: "/data/team-ab", FileID: "sib"},
		{FileName: "/data/other/secret", FileID: "other"},
	}
	prefix := filterReadable([]authz.Grant{{Permission: "files:read", Resource: "/data/team-a"}}, files)
	got := map[string]bool{}
	for _, f := range prefix {
		got[f.FileName] = true
	}
	if !got["/data/team-a/notes"] || !got["/data/team-a/nested/n"] {
		t.Fatalf("prefix grant dropped the caller's files: %#v", prefix)
	}
	if got["/data/team-ab"] || got["/data/other/secret"] {
		t.Fatalf("prefix grant included a sibling or another path: %#v", prefix)
	}
	star := filterReadable([]authz.Grant{{Permission: "files:read", Resource: "*"}}, files)
	if len(star) != len(files) {
		t.Fatalf("star grant returned %d files", len(star))
	}
}

func TestAppendRouteShape(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keys := testKeys(t, pub, "gw")
	h := (&Server{Keys: keys}).Handler()
	editor := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:write", Resource: "/data/team-a"}})
	viewer := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}})

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/files/append", bytes.NewBufferString(`{"file_name":"/data/team-a/n","chunk_count":1}`)))
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d %s", rr.Code, rr.Body.String())
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/files/append", bytes.NewBufferString(`{"file_name":"/data/team-a/n","chunk_count":1}`))
	req.Header.Set("Authorization", "Bearer "+viewer)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("reader append: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/files/append", bytes.NewBufferString(`{"file_name":"/data/other/n","chunk_count":1}`))
	req.Header.Set("Authorization", "Bearer "+editor)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("outside prefix: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/files/append", bytes.NewBufferString(`{"file_name":"C:/Users/more.bin","chunk_count":1}`))
	req.Header.Set("Authorization", "Bearer "+editor)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("local path: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/files/append", bytes.NewBufferString(`{"file_name":"/data/team-a/n","chunk_count":1,"chunk_sizes":[4],"chunk_hashes":["ab"]}`))
	req.Header.Set("Authorization", "Bearer "+editor)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadGateway || !bytes.Contains(rr.Body.Bytes(), []byte("master unavailable")) {
		t.Fatalf("nil master: %d %s", rr.Code, rr.Body.String())
	}
}

func TestGatewayPostsAudit(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keys := testKeys(t, pub, "gw")
	reader := sign(t, priv, "gw", []jwks.Grant{{Permission: "files:read", Resource: "/data/team-a"}})
	var got struct {
		Actor    string `json:"actor"`
		Action   string `json:"action"`
		Resource string `json:"resource"`
		Success  bool   `json:"success"`
		Source   string `json:"source"`
	}
	var authHeader, secret, decodeErr string
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/audit" {
			http.NotFound(w, r)
			return
		}
		authHeader = r.Header.Get("Authorization")
		secret = r.Header.Get("X-Service-Secret")
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			decodeErr = err.Error()
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer authSrv.Close()
	h := (&Server{Keys: keys, AuthURL: authSrv.URL, ServiceSecret: "shardfs-service-secret"}).Handler()
	req := httptest.NewRequest(http.MethodGet, "/v1/files", nil)
	req.Header.Set("Authorization", "Bearer "+reader)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("list: %d %s", rr.Code, rr.Body.String())
	}
	if decodeErr != "" {
		t.Fatal(decodeErr)
	}
	if got.Action != "file.list" || got.Source != "gateway" || got.Actor != "alice" || got.Success {
		t.Fatalf("audit event: %+v", got)
	}
	if secret != "shardfs-service-secret" || authHeader != "" {
		t.Fatalf("audit auth header %q secret %q", authHeader, secret)
	}
	if bytes.Contains(mustJSON(got), []byte(reader)) {
		t.Fatal("audit body contained the access token")
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func testKeys(t *testing.T, pub ed25519.PublicKey, kid string) *jwks.Cache {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "OKP", "crv": "Ed25519", "kid": kid, "x": base64.RawURLEncoding.EncodeToString(pub),
		}}})
	}))
	t.Cleanup(srv.Close)
	keys := jwks.New(srv.URL)
	if err := keys.Refresh(); err != nil {
		t.Fatal(err)
	}
	return keys
}

var jtiSeq int

func sign(t *testing.T, priv ed25519.PrivateKey, kid string, grants []jwks.Grant) string {
	t.Helper()
	jtiSeq++
	return signJTI(t, priv, kid, grants, fmt.Sprintf("jti-%d", jtiSeq))
}

func signJTI(t *testing.T, priv ed25519.PrivateKey, kid string, grants []jwks.Grant, jti string) string {
	t.Helper()
	claims := jwks.AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    jwks.Issuer,
			Subject:   "alice",
			ID:        jti,
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
		Username: "alice",
		Grants:   grants,
		Typ:      "access",
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = kid
	raw, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

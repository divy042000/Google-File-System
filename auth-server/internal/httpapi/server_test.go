package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"auth-server/internal/oidc"
	"auth-server/internal/rbac"
	"auth-server/internal/token"
)

func TestJWKSAndServiceToken(t *testing.T) {
	key, err := token.LoadOrCreate(filepath.Join(t.TempDir(), "k.json"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{Key: key, ServiceSecret: "shardfs-service-secret"}
	h := srv.Handler()

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/.well-known/jwks.json", nil))
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(key.KID)) {
		t.Fatalf("jwks %d %s", rr.Code, rr.Body.String())
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/service-token", nil)
	req.Header.Set("X-Service-Secret", "nope")
	req.Header.Set("X-Service-Name", "master")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("bad secret: %d", rr.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/service-token", nil)
	req.Header.Set("X-Service-Secret", "shardfs-service-secret")
	req.Header.Set("X-Service-Name", "master")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("service token %d %s", rr.Code, rr.Body.String())
	}
	var body struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil || body.AccessToken == "" {
		t.Fatal(err)
	}
	if _, err := key.ParseAccess(body.AccessToken); err == nil {
		t.Fatal("service token was accepted as an access token")
	}
}

func TestCapabilityIssuance(t *testing.T) {
	key, err := token.LoadOrCreate(filepath.Join(t.TempDir(), "k.json"))
	if err != nil {
		t.Fatal(err)
	}
	h := (&Server{Key: key, ServiceSecret: "s"}).Handler()
	viewer, err := key.SignAccess("view", "view", []rbac.Grant{{Permission: rbac.PermFilesRead, Resource: "/data/team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	editor, err := key.SignAccess("ed", "ed", []rbac.Grant{
		{Permission: rbac.PermFilesRead, Resource: "/data/team-a"},
		{Permission: rbac.PermFilesWrite, Resource: "/data/team-a"},
		{Permission: rbac.PermFilesDelete, Resource: "/data/team-a"},
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		token string
		body  string
		code  int
	}{
		{"no token", "", `{"file_id":"file_1","file_name":"/data/team-a/n","op":"read"}`, http.StatusUnauthorized},
		{"missing fields", viewer, `{}`, http.StatusBadRequest},
		{"viewer cannot write", viewer, `{"file_id":"file_1","file_name":"/data/team-a/n","op":"write"}`, http.StatusForbidden},
		{"outside prefix", viewer, `{"file_id":"file_1","file_name":"/data/team-ab","op":"read"}`, http.StatusForbidden},
		{"local path rejected", viewer, `{"file_id":"file_1","file_name":"C:/Users/report.pdf","op":"read"}`, http.StatusBadRequest},
		{"sibling denied", viewer, `{"file_id":"file_1","file_name":"/data/other/n","op":"read"}`, http.StatusForbidden},
		{"read inside prefix", viewer, `{"file_id":"file_1","file_name":"/data/team-a/n","op":"read"}`, http.StatusOK},
		{"editor write", editor, `{"file_id":"file_1","file_name":"/data/team-a/n","op":"write"}`, http.StatusOK},
		{"unknown op", editor, `{"file_id":"file_1","file_name":"/data/team-a/n","op":"delete"}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewBufferString(tc.body))
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != tc.code {
			t.Fatalf("%s: got %d (%s) want %d", tc.name, rr.Code, rr.Body.String(), tc.code)
		}
		if tc.code == http.StatusOK && !bytes.Contains(rr.Body.Bytes(), []byte("capability")) {
			t.Fatalf("%s: missing capability", tc.name)
		}
	}

	capToken := capabilityOf(t, h, viewer, "file_9", "/data/team-a/n", "read")
	if _, err := key.ParseAccess(capToken); err == nil {
		t.Fatal("minted capability was accepted as a login token")
	}

	admin, err := key.SignAccess("root", "root", []rbac.Grant{{Permission: rbac.PermUsersManage, Resource: "*"}})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`{}`))
	req.Header.Set("Authorization", "Bearer "+viewer)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("viewer create user: %d", rr.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/users", bytes.NewBufferString(`not-json`))
	req.Header.Set("Authorization", "Bearer "+admin)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("admin bad json: %d %s", rr.Code, rr.Body.String())
	}
}

type memRevocations struct {
	mu  sync.Mutex
	exp map[string]time.Time
}

func (m *memRevocations) Revoke(ctx context.Context, jti, subject string, expiresAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.exp == nil {
		m.exp = map[string]time.Time{}
	}
	m.exp[jti] = expiresAt
	return nil
}

func (m *memRevocations) IsRevoked(ctx context.Context, jti string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	exp, ok := m.exp[jti]
	if !ok {
		return false, nil
	}
	return exp.After(time.Now()), nil
}

func (m *memRevocations) ListUnexpired(ctx context.Context) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []string{}
	now := time.Now()
	for jti, exp := range m.exp {
		if exp.After(now) {
			out = append(out, jti)
		}
	}
	return out, nil
}

func (m *memRevocations) revoked(jti string) bool {
	ok, err := m.IsRevoked(context.Background(), jti)
	return err == nil && ok
}

func TestRevokeAccessToken(t *testing.T) {
	key, err := token.LoadOrCreate(filepath.Join(t.TempDir(), "k.json"))
	if err != nil {
		t.Fatal(err)
	}
	mem := &memRevocations{}
	key.Revoked = mem.revoked
	h := (&Server{Key: key, Revocations: mem}).Handler()
	access, err := key.SignAccess("view", "view", []rbac.Grant{{Permission: rbac.PermFilesRead, Resource: "/data/team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	claims, err := key.ParseAccess(access)
	if err != nil || claims.ID == "" {
		t.Fatalf("access jti: %v %+v", err, claims)
	}
	other, err := key.SignAccess("ed", "ed", []rbac.Grant{{Permission: rbac.PermFilesRead, Resource: "/data/team-a"}})
	if err != nil {
		t.Fatal(err)
	}

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/auth/revocations", nil))
	emptyList := bytes.Contains(rr.Body.Bytes(), []byte(`"jtis":[]`)) || bytes.Contains(rr.Body.Bytes(), []byte(`"jtis": []`))
	if rr.Code != http.StatusOK || !emptyList {
		t.Fatalf("empty list: %d %s", rr.Code, rr.Body.String())
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/auth/revoke", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("revoke without token: %d", rr.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/auth/revoke", bytes.NewBufferString(`{"jti":"someone-else"}`))
	req.Header.Set("Authorization", "Bearer "+access)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("revoke other jti: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewBufferString(`{"file_id":"file_1","file_name":"/data/team-a/n","op":"read"}`))
	req.Header.Set("Authorization", "Bearer "+access)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("capability before revoke: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/auth/revoke", bytes.NewBufferString(`{"jti":"`+claims.ID+`"}`))
	req.Header.Set("Authorization", "Bearer "+access)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(claims.ID)) {
		t.Fatalf("revoke own jti: %d %s", rr.Code, rr.Body.String())
	}
	if _, err := key.ParseAccess(access); err == nil {
		t.Fatal("revoked access token was accepted")
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewBufferString(`{"file_id":"file_1","file_name":"/data/team-a/n","op":"read"}`))
	req.Header.Set("Authorization", "Bearer "+access)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("capability after revoke: %d %s", rr.Code, rr.Body.String())
	}

	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/auth/revocations", nil))
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(claims.ID)) {
		t.Fatalf("revocation list: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/auth/revoke", nil)
	req.Header.Set("Authorization", "Bearer "+other)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("revoke bearer with empty body: %d %s", rr.Code, rr.Body.String())
	}
	if _, err := key.ParseAccess(other); err == nil {
		t.Fatal("second token was not revoked")
	}
}

func TestCustomRolesAuditAndOIDC(t *testing.T) {
	key, err := token.LoadOrCreate(filepath.Join(t.TempDir(), "k.json"))
	if err != nil {
		t.Fatal(err)
	}
	before, err := key.SignAccess("root", "root", []rbac.Grant{{Permission: rbac.PermUsersManage, Resource: "*"}})
	if err != nil {
		t.Fatal(err)
	}
	h := (&Server{Key: key, ServiceSecret: "shardfs-service-secret"}).Handler()
	roleAdmin, err := key.SignAccess("roles", "roles", []rbac.Grant{{Permission: rbac.PermRolesManage, Resource: "*"}})
	if err != nil {
		t.Fatal(err)
	}
	viewer, err := key.SignAccess("view", "view", []rbac.Grant{{Permission: rbac.PermFilesRead, Resource: "*"}})
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/roles", bytes.NewBufferString(`{"name":"analyst","permissions":["files:read","not-a-permission"]}`))
	req.Header.Set("Authorization", "Bearer "+roleAdmin)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest || !bytes.Contains(rr.Body.Bytes(), []byte("unknown permission")) {
		t.Fatalf("unknown permission: %d %s", rr.Code, rr.Body.String())
	}
	for _, name := range []string{"admin", "editor", "viewer"} {
		req = httptest.NewRequest(http.MethodPut, "/v1/roles/"+name, bytes.NewBufferString(`{"permissions":["files:read"]}`))
		req.Header.Set("Authorization", "Bearer "+roleAdmin)
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest || !bytes.Contains(rr.Body.Bytes(), []byte("built-in")) {
			t.Fatalf("replace %s: %d %s", name, rr.Code, rr.Body.String())
		}
		req = httptest.NewRequest(http.MethodDelete, "/v1/roles/"+name, nil)
		req.Header.Set("Authorization", "Bearer "+roleAdmin)
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("delete %s: %d %s", name, rr.Code, rr.Body.String())
		}
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/roles", bytes.NewBufferString(`{"name":"admin","permissions":["files:read"]}`))
	req.Header.Set("Authorization", "Bearer "+roleAdmin)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("create built-in: %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/audit", nil)
	req.Header.Set("Authorization", "Bearer "+viewer)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("audit without users:manage: %d %s", rr.Code, rr.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/audit?limit=nope", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("audit without token: %d", rr.Code)
	}
	limit, err := auditLimit("")
	if err != nil || limit != 50 {
		t.Fatalf("default limit %d %v", limit, err)
	}
	limit, err = auditLimit("500")
	if err != nil || limit != 200 {
		t.Fatalf("capped limit %d %v", limit, err)
	}
	if _, err := auditLimit("0"); err == nil {
		t.Fatal("zero limit was accepted")
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/keys/rotate", nil)
	req.Header.Set("Authorization", "Bearer "+roleAdmin)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("rotate with roles:manage: %d %s", rr.Code, rr.Body.String())
	}
	oldKID := key.KID
	req = httptest.NewRequest(http.MethodPost, "/v1/keys/rotate", nil)
	req.Header.Set("Authorization", "Bearer "+before)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(key.KID)) || key.KID == oldKID {
		t.Fatalf("rotate: %d %s", rr.Code, rr.Body.String())
	}
	if _, err := key.ParseAccess(before); err != nil {
		t.Fatalf("token signed before rotation: %v", err)
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/.well-known/jwks.json", nil))
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(oldKID)) || !bytes.Contains(rr.Body.Bytes(), []byte(key.KID)) {
		t.Fatalf("jwks after rotate: %s", rr.Body.String())
	}

	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/auth/oidc", bytes.NewBufferString(`{"id_token":"external"}`)))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("oidc unset: %d %s", rr.Code, rr.Body.String())
	}
	disabled := (&Server{Key: key, OIDC: oidc.NewVerifier("", "", "")}).Handler()
	rr = httptest.NewRecorder()
	disabled.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/auth/oidc", bytes.NewBufferString(`{"id_token":"external"}`)))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("oidc env unset: %d %s", rr.Code, rr.Body.String())
	}
}

func capabilityOf(t *testing.T, h http.Handler, access, fileID, name, op string) string {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"file_id": fileID, "file_name": name, "op": op})
	req := httptest.NewRequest(http.MethodPost, "/v1/capabilities", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+access)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("mint %d %s", rr.Code, rr.Body.String())
	}
	var out struct {
		Capability string `json:"capability"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil || out.Capability == "" {
		t.Fatal(err)
	}
	return out.Capability
}

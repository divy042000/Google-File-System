package token

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"auth-server/internal/rbac"

	"github.com/golang-jwt/jwt/v5"
)

func TestLoadOrCreateRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "signing-key.json")
	key, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	again, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	if key.KID == "" || again.KID != key.KID {
		t.Fatalf("kid changed: %s vs %s", key.KID, again.KID)
	}
	if !ed25519.PrivateKey(key.Private).Equal(again.Private) {
		t.Fatal("private key was not persisted")
	}
}

func TestAccessCapabilityAndServiceAreDistinct(t *testing.T) {
	key := testKey(t)
	grants := []rbac.Grant{{Permission: rbac.PermFilesRead, Resource: "/data/team-a"}}
	access, err := key.SignAccess("alice", "alice", grants)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := key.ParseAccess(access)
	if err != nil {
		t.Fatal(err)
	}
	if claims.Subject != "alice" || claims.Username != "alice" || claims.Typ != TypeAccess {
		t.Fatalf("access claims: %+v", claims)
	}
	if claims.ID == "" {
		t.Fatal("access token missing jti")
	}
	if len(claims.Grants) != 1 || claims.Grants[0].Resource != "/data/team-a" {
		t.Fatalf("grants flattened: %+v", claims.Grants)
	}
	if !has(claims.Permissions, rbac.PermFilesRead) || !has(claims.Resources, "/data/team-a") {
		t.Fatalf("permission lists: %+v %+v", claims.Permissions, claims.Resources)
	}

	capToken, err := key.SignCapability("alice", "file_1", "/data/team-a/n", "read", "h1", "h2")
	if err != nil {
		t.Fatal(err)
	}
	capClaims, err := key.ParseCapability(capToken)
	if err != nil {
		t.Fatal(err)
	}
	if len(capClaims.ChunkHashes) != 2 || capClaims.ChunkHashes[0] != "h1" || capClaims.ChunkHashes[1] != "h2" {
		t.Fatalf("capability chunk hashes: %+v", capClaims.ChunkHashes)
	}
	if _, err := key.ParseAccess(capToken); err == nil {
		t.Fatal("capability token must not pass as an access token")
	}
	unbound, err := key.SignCapability("alice", "file_1", "/data/team-a/n", "read")
	if err != nil {
		t.Fatal(err)
	}
	unboundClaims, err := key.ParseCapability(unbound)
	if err != nil {
		t.Fatal(err)
	}
	if len(unboundClaims.ChunkHashes) != 0 {
		t.Fatalf("unbound capability should omit hashes: %+v", unboundClaims.ChunkHashes)
	}
	svc, err := key.SignService("master")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := key.ParseAccess(svc); err == nil {
		t.Fatal("service token must not pass as an access token")
	}

	doc, _ := json.Marshal(key.JWKS())
	var jwks struct {
		Keys []struct {
			KTY, CRV, KID, X string
		} `json:"keys"`
	}
	if err := json.Unmarshal(doc, &jwks); err != nil {
		t.Fatal(err)
	}
	if len(jwks.Keys) != 1 || jwks.Keys[0].KTY != "OKP" || jwks.Keys[0].CRV != "Ed25519" || jwks.Keys[0].KID != key.KID {
		t.Fatalf("jwks: %+v", jwks.Keys)
	}
	raw, err := base64.RawURLEncoding.DecodeString(jwks.Keys[0].X)
	if err != nil || len(raw) != ed25519.PublicKeySize {
		t.Fatalf("jwks x: %v len=%d", err, len(raw))
	}
}

func TestRejectsExpiredTamperedAndForeignKeys(t *testing.T) {
	key := testKey(t)
	expired := AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   "alice",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Minute)),
		},
		Typ: TypeAccess,
	}
	raw := sign(t, key, expired)
	if _, err := key.ParseAccess(raw); err == nil {
		t.Fatal("expired access token was accepted")
	}

	good, err := key.SignAccess("alice", "alice", nil)
	if err != nil {
		t.Fatal(err)
	}
	tampered := good[:len(good)-2] + "aa"
	if _, err := key.ParseAccess(tampered); err == nil {
		t.Fatal("tampered token was accepted")
	}

	other := testKey(t)
	foreign, err := other.SignAccess("bob", "bob", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := key.ParseAccess(foreign); err == nil {
		t.Fatal("token signed by another key was accepted")
	}
}

type memRevoked map[string]bool

func (m memRevoked) revoked(jti string) bool { return m[jti] }

func TestParseAccessRejectsRevokedJTI(t *testing.T) {
	key := testKey(t)
	raw, err := key.SignAccess("alice", "alice", nil)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := key.ParseAccess(raw)
	if err != nil {
		t.Fatal(err)
	}
	if claims.ID == "" {
		t.Fatal("access token missing jti")
	}

	revoked := memRevoked{}
	key.Revoked = revoked.revoked
	if _, err := key.ParseAccess(raw); err != nil {
		t.Fatal(err)
	}
	revoked[claims.ID] = true
	if _, err := key.ParseAccess(raw); err == nil {
		t.Fatal("revoked jti was accepted")
	}

	other, err := key.SignAccess("bob", "bob", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := key.ParseAccess(other); err != nil {
		t.Fatalf("unrelated access token: %v", err)
	}

	missing := sign(t, key, AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   "alice",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
		Typ: TypeAccess,
	})
	if _, err := key.ParseAccess(missing); err == nil {
		t.Fatal("access token without jti was accepted")
	}

	key.Revoked = func(string) bool { return true }
	capToken, err := key.SignCapability("alice", "file_1", "/data/team-a/n", "read")
	if err != nil {
		t.Fatal(err)
	}
	_, err = key.ParseAccess(capToken)
	if err == nil || !strings.Contains(err.Error(), "not an access token") {
		t.Fatalf("capability token: %v", err)
	}
	svc, err := key.SignService("master")
	if err != nil {
		t.Fatal(err)
	}
	_, err = key.ParseAccess(svc)
	if err == nil || !strings.Contains(err.Error(), "not an access token") {
		t.Fatalf("service token: %v", err)
	}
}

func TestRotationKeepsPreviousKeyUntilRetention(t *testing.T) {
	if PublicKeyRetention < AccessTTL || PublicKeyRetention < CapabilityTTL || PublicKeyRetention < ServiceTTL {
		t.Fatalf("retention %s is shorter than a token TTL", PublicKeyRetention)
	}
	path := filepath.Join(t.TempDir(), "signing-key.json")
	key, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Second)
	key.now = func() time.Time { return start }
	oldKID := key.KID
	oldPriv := append(ed25519.PrivateKey(nil), key.Private...)
	access, err := key.SignAccess("alice", "alice", nil)
	if err != nil {
		t.Fatal(err)
	}
	capability, err := key.SignCapability("alice", "file_1", "/data/team-a/n", "read")
	if err != nil {
		t.Fatal(err)
	}

	newKID, err := key.Rotate()
	if err != nil {
		t.Fatal(err)
	}
	if newKID == "" || newKID == oldKID || key.KID != newKID {
		t.Fatalf("signing kid old=%s new=%s field=%s", oldKID, newKID, key.KID)
	}
	kids := jwksKids(t, key)
	if !has(kids, newKID) || !has(kids, oldKID) {
		t.Fatalf("jwks kids after rotation: %v", kids)
	}
	if _, err := key.ParseAccess(access); err != nil {
		t.Fatalf("previous access token: %v", err)
	}
	if _, err := key.ParseCapability(capability); err != nil {
		t.Fatalf("previous capability: %v", err)
	}
	fresh, err := key.SignAccess("alice", "alice", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(headerJSON(t, fresh), newKID) {
		t.Fatal("new token was not signed by the new kid")
	}
	if bytes.Contains(jwksJSON(t, key), []byte(`"private"`)) {
		t.Fatal("jwks included private key material")
	}

	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(onDisk, []byte(`"retain_until"`)) {
		t.Fatal("retention deadline was not stored in the key file")
	}
	reloaded, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.KID != newKID {
		t.Fatalf("reloaded signer %s", reloaded.KID)
	}
	if _, err := reloaded.ParseAccess(access); err != nil {
		t.Fatalf("reloaded key rejected the previous token: %v", err)
	}

	key.now = func() time.Time { return start.Add(PublicKeyRetention + time.Second) }
	if _, err := key.ParseAccess(access); err == nil {
		t.Fatal("token signed by a removed kid was accepted")
	}
	if _, err := key.ParseCapability(capability); err == nil {
		t.Fatal("capability signed by a removed kid was accepted")
	}
	kids = jwksKids(t, key)
	if has(kids, oldKID) || !has(kids, newKID) {
		t.Fatalf("jwks after retention: %v", kids)
	}
	removed := signRaw(t, oldPriv, oldKID, AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   "alice",
			ID:        "still-here",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
		Typ: TypeAccess,
	})
	if _, err := key.ParseAccess(removed); err == nil {
		t.Fatal("removed kid still verified")
	}
	if _, err := key.ParseAccess(fresh); err != nil {
		t.Fatalf("current key was dropped: %v", err)
	}
	removedFile, err := LoadOrCreate(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := removedFile.ParseAccess(access); err == nil {
		t.Fatal("key file still contains the removed kid")
	}
}

func jwksKids(t *testing.T, key *Key) []string {
	t.Helper()
	var doc struct {
		Keys []struct {
			KID string `json:"kid"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(jwksJSON(t, key), &doc); err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(doc.Keys))
	for _, k := range doc.Keys {
		out = append(out, k.KID)
	}
	return out
}

func jwksJSON(t *testing.T, key *Key) []byte {
	t.Helper()
	b, err := json.Marshal(key.JWKS())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func headerJSON(t *testing.T, raw string) string {
	t.Helper()
	parts := strings.Split(raw, ".")
	b, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func signRaw(t *testing.T, priv ed25519.PrivateKey, kid string, claims jwt.Claims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = kid
	raw, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testKey(t *testing.T) *Key {
	t.Helper()
	key, err := LoadOrCreate(filepath.Join(t.TempDir(), "k.json"))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func sign(t *testing.T, key *Key, claims jwt.Claims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = key.KID
	raw, err := tok.SignedString(key.Private)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func has(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

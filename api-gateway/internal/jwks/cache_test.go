package jwks

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestParseAccessRefreshesUnknownKid(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	kid := "kid-1"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "OKP", "crv": "Ed25519", "kid": kid,
				"x": base64.RawURLEncoding.EncodeToString(pub),
			}},
		})
	}))
	defer srv.Close()

	cache := New(srv.URL)
	raw := signAccess(t, priv, kid, time.Now().Add(time.Minute), "access")
	claims, err := cache.ParseAccess(raw)
	if err != nil {
		t.Fatal(err)
	}
	if claims.Subject != "alice" || claims.Typ != "access" {
		t.Fatalf("%+v", claims)
	}

	capRaw := signAccess(t, priv, kid, time.Now().Add(time.Minute), "capability")
	if _, err := cache.ParseAccess(capRaw); err == nil {
		t.Fatal("capability token accepted as access")
	}
	expired := signAccess(t, priv, kid, time.Now().Add(-time.Minute), "access")
	if _, err := cache.ParseAccess(expired); err == nil {
		t.Fatal("expired token accepted")
	}

	_, other, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	foreign := signAccess(t, other, kid, time.Now().Add(time.Minute), "access")
	if _, err := cache.ParseAccess(foreign); err == nil {
		t.Fatal("foreign signature accepted")
	}
}

func TestParseAccessRejectsCachedRevocation(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const kid = "kid-1"
	const revokedJTI = "jti-revoked"
	var mu sync.Mutex
	listed := []string{revokedJTI}
	hits := 0
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "OKP", "crv": "Ed25519", "kid": kid,
				"x": base64.RawURLEncoding.EncodeToString(pub),
			}},
		})
	}))
	defer jwksSrv.Close()
	revSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		cur := append([]string(nil), listed...)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"jtis": cur})
	}))
	defer revSrv.Close()

	cache := New(jwksSrv.URL)
	cache.SetRevocationURL(revSrv.URL)
	if err := cache.Refresh(); err != nil {
		t.Fatal(err)
	}
	if err := cache.RefreshRevocations(); err != nil {
		t.Fatal(err)
	}

	revoked := signAccessJTI(t, priv, kid, time.Now().Add(time.Minute), "access", revokedJTI)
	if _, err := cache.ParseAccess(revoked); err == nil {
		t.Fatal("cached revoked jti was accepted")
	}
	live := signAccessJTI(t, priv, kid, time.Now().Add(time.Minute), "access", "jti-live")
	claims, err := cache.ParseAccess(live)
	if err != nil {
		t.Fatal(err)
	}
	if claims.ID != "jti-live" {
		t.Fatalf("jti %q", claims.ID)
	}

	mu.Lock()
	hitsAfterLive := hits
	mu.Unlock()
	if _, err := cache.ParseAccess(live); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if hits != hitsAfterLive {
		t.Fatalf("revocation list fetched for a jti already covered by the snapshot: %d -> %d", hitsAfterLive, hits)
	}
	listed = append(listed, "jti-live")
	mu.Unlock()

	cache.mu.Lock()
	cache.revokedAt = time.Now().Add(-RefreshInterval - time.Second)
	cache.attemptAt = time.Time{}
	cache.mu.Unlock()
	if _, err := cache.ParseAccess(live); err == nil {
		t.Fatal("jti published on the revocation list was accepted")
	}
	mu.Lock()
	gotHits := hits
	mu.Unlock()
	if gotHits != hitsAfterLive+1 {
		t.Fatalf("refresh once on unknown jti: hits %d, want %d", gotHits, hitsAfterLive+1)
	}

	capRaw := signAccessJTI(t, priv, kid, time.Now().Add(time.Minute), "capability", revokedJTI)
	_, err = cache.ParseAccess(capRaw)
	if err == nil || !strings.Contains(err.Error(), "not an access token") {
		t.Fatalf("capability token: %v", err)
	}
}

func signAccess(t *testing.T, priv ed25519.PrivateKey, kid string, exp time.Time, typ string) string {
	t.Helper()
	return signAccessJTI(t, priv, kid, exp, typ, "jti-"+typ)
}

func signAccessJTI(t *testing.T, priv ed25519.PrivateKey, kid string, exp time.Time, typ, jti string) string {
	t.Helper()
	claims := AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   "alice",
			ID:        jti,
			ExpiresAt: jwt.NewNumericDate(exp),
		},
		Username: "alice",
		Grants:   []Grant{{Permission: "files:read", Resource: "/data/team-a"}},
		Typ:      typ,
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = kid
	raw, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

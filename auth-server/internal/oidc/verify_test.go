package oidc

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestVerifierCachesAndRefreshesUnknownKID(t *testing.T) {
	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		keys := []map[string]string{okp(pub1, "k1")}
		if hits > 1 {
			keys = append(keys, okp(pub2, "k2"))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
	}))
	defer srv.Close()

	v := NewVerifier("https://idp.example", "shardfs", srv.URL)
	raw1 := signExternal(t, priv1, "k1", "user-1", v.Issuer, v.Audience)
	sub, err := v.Subject(raw1)
	if err != nil || sub != "user-1" {
		t.Fatalf("subject %q err %v", sub, err)
	}
	if hits != 1 {
		t.Fatalf("first validation fetched jwks %d times", hits)
	}
	if _, err := v.Subject(raw1); err != nil || hits != 1 {
		t.Fatalf("cached kid fetched again: hits=%d err=%v", hits, err)
	}

	raw2 := signExternal(t, priv2, "k2", "user-2", v.Issuer, v.Audience)
	sub, err = v.Subject(raw2)
	if err != nil || sub != "user-2" {
		t.Fatalf("rotated idp key: %q %v", sub, err)
	}
	if hits != 2 {
		t.Fatalf("unknown kid did not refresh once: hits=%d", hits)
	}

	badAud := signExternal(t, priv1, "k1", "user-1", v.Issuer, "other-app")
	if _, err := v.Subject(badAud); err == nil {
		t.Fatal("wrong audience was accepted")
	}
	badIss := signExternal(t, priv1, "k1", "user-1", "https://other.example", v.Audience)
	if _, err := v.Subject(badIss); err == nil {
		t.Fatal("wrong issuer was accepted")
	}
	if hits != 2 {
		t.Fatalf("rejected tokens refreshed jwks: hits=%d", hits)
	}
}

func TestVerifierDisabledWithoutSettings(t *testing.T) {
	v := NewVerifier("", "", "")
	if v.Enabled() {
		t.Fatal("empty verifier is enabled")
	}
	if _, err := v.Subject("token"); err == nil {
		t.Fatal("disabled verifier accepted a token")
	}
	partial := NewVerifier("https://idp.example", "", "")
	if partial.Enabled() {
		t.Fatal("partial verifier is enabled")
	}
}

func okp(pub ed25519.PublicKey, kid string) map[string]string {
	return map[string]string{
		"kty": "OKP",
		"crv": "Ed25519",
		"alg": "EdDSA",
		"use": "sig",
		"kid": kid,
		"x":   base64.RawURLEncoding.EncodeToString(pub),
	}
}

func signExternal(t *testing.T, priv ed25519.PrivateKey, kid, sub, issuer, audience string) string {
	t.Helper()
	claims := jwt.RegisteredClaims{
		Issuer:    issuer,
		Subject:   sub,
		Audience:  jwt.ClaimStrings{audience},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = kid
	raw, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

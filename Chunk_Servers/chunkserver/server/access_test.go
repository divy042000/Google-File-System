package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/metadata"
)

func TestCapabilityAndServiceChecks(t *testing.T) {
	if err := authorizeCapability(context.Background(), "read", "file_1", ""); err != nil {
		t.Fatalf("checks must stay off when JWKS is unset: %v", err)
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "OKP", "crv": "Ed25519", "kid": "c1", "x": base64.RawURLEncoding.EncodeToString(pub),
		}}})
	}))
	defer srv.Close()
	prev := chunkKeys
	t.Cleanup(func() { chunkKeys = prev })
	chunkKeys = &keyCache{url: srv.URL, client: srv.Client(), keys: map[string]ed25519.PublicKey{}}
	if err := chunkKeys.refresh(); err != nil {
		t.Fatal(err)
	}

	read := mint(t, priv, "capability", "read", "file_1", nil, time.Now().Add(time.Minute))
	write := mint(t, priv, "capability", "write", "file_1", nil, time.Now().Add(time.Minute))
	bound := mint(t, priv, "capability", "read", "file_1", []string{"h1", "h2"}, time.Now().Add(time.Minute))
	otherFile := mint(t, priv, "capability", "read", "file_2", nil, time.Now().Add(time.Minute))
	access := mint(t, priv, "access", "read", "file_1", nil, time.Now().Add(time.Minute))
	service := mint(t, priv, "service", "", "", nil, time.Now().Add(time.Minute))
	expired := mint(t, priv, "capability", "read", "file_1", nil, time.Now().Add(-time.Minute))

	if err := authorizeCapability(ctxWith(read, "file_1"), "read", "file_1", ""); err != nil {
		t.Fatal(err)
	}
	if err := authorizeCapability(ctxWith(write, "file_1"), "write", "file_1", "any"); err != nil {
		t.Fatal(err)
	}
	if err := authorizeCapability(ctxWith(bound, "file_1"), "read", "file_1", "h1"); err != nil {
		t.Fatal(err)
	}
	if err := authorizeCapability(ctxWith(bound, "file_1"), "read", "file_1", "h9"); err == nil {
		t.Fatal("chunk hash outside capability was accepted")
	}
	if err := authorizeCapability(ctxWith(bound, "file_1"), "read", "file_1", ""); err == nil {
		t.Fatal("empty chunk hash accepted for bound capability")
	}
	if err := authorizeCapability(ctxWith(read, "file_1"), "write", "file_1", ""); err == nil {
		t.Fatal("read capability allowed a write")
	}
	if err := authorizeCapability(ctxWith(otherFile, "file_1"), "read", "file_1", ""); err == nil {
		t.Fatal("capability for another file was accepted")
	}
	if err := authorizeCapability(ctxWith(access, "file_1"), "read", "file_1", ""); err == nil {
		t.Fatal("access token was accepted for chunk I/O")
	}
	if err := authorizeCapability(ctxWith(service, "file_1"), "read", "file_1", ""); err == nil {
		t.Fatal("service token was accepted as a capability")
	}
	if err := authorizeCapability(ctxWith(expired, "file_1"), "read", "file_1", ""); err == nil {
		t.Fatal("expired capability was accepted")
	}
	if err := authorizeCapability(context.Background(), "read", "file_1", ""); err == nil {
		t.Fatal("missing credential was accepted")
	}
	if err := authorizeCapability(ctxWith(read, ""), "read", "", ""); err == nil {
		t.Fatal("read with no request file id was accepted")
	}

	if err := authorizeService(ctxWith(service, "")); err != nil {
		t.Fatal(err)
	}
	if err := authorizeService(ctxWith(read, "file_1")); err == nil {
		t.Fatal("capability was accepted as a service token")
	}
}

func ctxWith(raw, fileID string) context.Context {
	pairs := []string{"authorization", "Bearer " + raw}
	if fileID != "" {
		pairs = append(pairs, "x-file-id", fileID)
	}
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(pairs...))
}

func mint(t *testing.T, priv ed25519.PrivateKey, typ, op, fileID string, hashes []string, exp time.Time) string {
	t.Helper()
	claims := tokenClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    tokenIssuer,
			Subject:   "alice",
			ExpiresAt: jwt.NewNumericDate(exp),
		},
		FileID:      fileID,
		Op:          op,
		ChunkHashes: hashes,
		Typ:         typ,
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = "c1"
	raw, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

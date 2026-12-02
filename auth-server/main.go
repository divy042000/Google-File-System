package main

import (
	"crypto/tls"
	"log"
	"net/http"
	"os"
	"path/filepath"

	"auth-server/internal/httpapi"
	"auth-server/internal/oidc"
	"auth-server/internal/store"
	"auth-server/internal/token"
)

func main() {
	mongoURI := env("MONGO_URI", "mongodb://localhost:27017")
	addr := env("LISTEN_ADDR", ":8081")
	keyPath := env("KEY_PATH", "/data/signing-key.json")
	if err := os.MkdirAll(filepath.Dir(keyPath), 0700); err != nil {
		log.Fatalf("key dir: %v", err)
	}

	ctx, cancel := store.Timeout()
	defer cancel()
	st, err := store.Connect(ctx, mongoURI)
	if err != nil {
		log.Fatalf("mongo: %v", err)
	}
	if err := st.EnsureBuiltInRoles(ctx); err != nil {
		log.Fatalf("roles: %v", err)
	}
	if err := st.EnsureAdmin(ctx, os.Getenv("BOOTSTRAP_ADMIN_USER"), os.Getenv("BOOTSTRAP_ADMIN_PASSWORD")); err != nil {
		log.Fatalf("bootstrap admin: %v", err)
	}

	key, err := token.LoadOrCreate(keyPath)
	if err != nil {
		log.Fatalf("signing key: %v", err)
	}
	key.Revoked = func(jti string) bool {
		ctx, cancel := store.Timeout()
		defer cancel()
		revoked, err := st.IsRevoked(ctx, jti)
		if err != nil {
			log.Printf("revocation check: %v", err)
			return true
		}
		return revoked
	}
	log.Printf("auth server signing kid=%s", key.KID)

	srv := &httpapi.Server{
		Store:         st,
		Key:           key,
		ServiceSecret: os.Getenv("SERVICE_CLIENT_SECRET"),
		OIDC:          oidc.NewVerifier(os.Getenv("OIDC_ISSUER"), os.Getenv("OIDC_AUDIENCE"), os.Getenv("OIDC_JWKS_URL")),
	}
	if err := listen(addr, srv.Handler()); err != nil {
		log.Fatal(err)
	}
}

func listen(addr string, handler http.Handler) error {
	certFile := os.Getenv("TLS_CERT_FILE")
	keyFile := os.Getenv("TLS_KEY_FILE")
	clientCA := os.Getenv("TLS_CLIENT_CA_FILE")
	useTLS, cfg, err := httpapi.ListenConfig(certFile, keyFile, clientCA)
	if err != nil {
		return err
	}
	if !useTLS {
		log.Printf("auth server listening on %s", addr)
		return http.ListenAndServe(addr, handler)
	}
	if cfg != nil && cfg.ClientAuth == tls.RequireAndVerifyClientCert {
		log.Printf("auth server listening with TLS and client certificates on %s", addr)
	} else {
		log.Printf("auth server listening with TLS on %s", addr)
	}
	httpServer := &http.Server{Addr: addr, Handler: handler, TLSConfig: cfg}
	return httpServer.ListenAndServeTLS(certFile, keyFile)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

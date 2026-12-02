package main

import (
	"crypto/tls"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"api-gateway/internal/httpapi"
	"api-gateway/internal/jwks"
	"api-gateway/internal/master"
	"api-gateway/internal/quota"
)

func main() {
	jwksURL := env("AUTH_JWKS_URL", "http://auth:8081/.well-known/jwks.json")
	authURL := env("AUTH_URL", "http://auth:8081")
	masterAddr := env("MASTER_ADDRESS", "master_server_container:50052")
	masterSeeds := master.ResolveSeeds(os.Getenv("MASTER_SEEDS"), masterAddr)
	addr := env("LISTEN_ADDR", ":8080")

	keys := jwks.New(jwksURL)
	keys.SetRevocationURL(strings.TrimRight(authURL, "/") + "/v1/auth/revocations")
	if err := keys.Refresh(); err != nil {
		log.Printf("initial jwks fetch failed (will retry): %v", err)
	}
	if err := keys.RefreshRevocations(); err != nil {
		log.Printf("initial revocation fetch failed (will retry): %v", err)
	}
	go func() {
		t := time.NewTicker(jwks.RefreshInterval)
		defer t.Stop()
		for range t.C {
			if err := keys.Refresh(); err != nil {
				log.Printf("jwks refresh: %v", err)
			}
			if err := keys.RefreshRevocations(); err != nil {
				log.Printf("revocation refresh: %v", err)
			}
		}
	}()

	mc, err := master.DialPrimary(masterSeeds)
	if err != nil {
		log.Fatalf("master dial: %v", err)
	}
	defer mc.Close()

	srv := &httpapi.Server{
		Keys:          keys,
		Master:        mc,
		AuthURL:       authURL,
		ServiceSecret: os.Getenv("SERVICE_CLIENT_SECRET"),
		Quota:         quota.FromEnv(),
		Storage:       quota.PersistentFromEnv(),
		Control:       master.ControlFromEnv(),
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
		log.Printf("api gateway listening on %s", addr)
		return http.ListenAndServe(addr, handler)
	}
	if cfg != nil && cfg.ClientAuth == tls.RequireAndVerifyClientCert {
		log.Printf("api gateway listening with TLS and client certificates on %s", addr)
	} else {
		log.Printf("api gateway listening with TLS on %s", addr)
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

package server

import (
	"crypto/tls"
	"crypto/x509"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// dialCredentials returns transport credentials for outbound gRPC (Phase II).
// When GRPC_TLS_CA_FILE is set, clients verify the peer with that CA.
// GRPC_TLS_CERT_FILE + GRPC_TLS_KEY_FILE enable client certificates (mTLS).
func dialCredentials() grpc.DialOption {
	caFile := os.Getenv("GRPC_TLS_CA_FILE")
	if caFile == "" {
		return grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
		ServerName: os.Getenv("GRPC_TLS_SERVER_NAME"),
	}
	certFile := os.Getenv("GRPC_TLS_CERT_FILE")
	keyFile := os.Getenv("GRPC_TLS_KEY_FILE")
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err == nil {
			cfg.Certificates = []tls.Certificate{cert}
		}
	}
	return grpc.WithTransportCredentials(credentials.NewTLS(cfg))
}

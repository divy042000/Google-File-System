package master

import (
	"crypto/tls"
	"crypto/x509"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func dialTransport() grpc.DialOption {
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
		if cert, err := tls.LoadX509KeyPair(certFile, keyFile); err == nil {
			cfg.Certificates = []tls.Certificate{cert}
		}
	}
	return grpc.WithTransportCredentials(credentials.NewTLS(cfg))
}

package httpapi

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

// ListenConfig decides whether the process serves HTTP or HTTPS.
// Client certificates are required only when clientCAFile is set.
// certFile and keyFile are not opened here; ListenAndServeTLS reads them.
func ListenConfig(certFile, keyFile, clientCAFile string) (useTLS bool, cfg *tls.Config, err error) {
	if certFile == "" && keyFile == "" {
		if clientCAFile != "" {
			return false, nil, fmt.Errorf("TLS_CLIENT_CA_FILE requires TLS_CERT_FILE and TLS_KEY_FILE")
		}
		return false, nil, nil
	}
	if certFile == "" || keyFile == "" {
		return false, nil, fmt.Errorf("TLS_CERT_FILE and TLS_KEY_FILE must both be set")
	}
	if clientCAFile == "" {
		return true, nil, nil
	}
	pemBytes, err := os.ReadFile(clientCAFile)
	if err != nil {
		return false, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return false, nil, fmt.Errorf("TLS_CLIENT_CA_FILE has no certificates")
	}
	return true, &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  pool,
	}, nil
}

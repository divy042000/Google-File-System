package httpapi

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestListenConfig(t *testing.T) {
	use, cfg, err := ListenConfig("", "", "")
	if err != nil || use || cfg != nil {
		t.Fatalf("plain http: use=%v cfg=%v err=%v", use, cfg, err)
	}
	if _, _, err := ListenConfig("cert.pem", "", ""); err == nil {
		t.Fatal("cert without key was accepted")
	}
	if _, _, err := ListenConfig("", "", "ca.pem"); err == nil {
		t.Fatal("client CA without a server certificate was accepted")
	}
	use, cfg, err = ListenConfig("cert.pem", "key.pem", "")
	if err != nil || !use || cfg != nil {
		t.Fatalf("server tls: use=%v cfg=%v err=%v", use, cfg, err)
	}

	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, testCAPEM(t), 0600); err != nil {
		t.Fatal(err)
	}
	use, cfg, err = ListenConfig("cert.pem", "key.pem", caPath)
	if err != nil || !use || cfg == nil || cfg.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("mtls: use=%v cfg=%v err=%v", use, cfg, err)
	}
	if cfg.ClientCAs == nil || cfg.MinVersion != tls.VersionTLS12 {
		t.Fatal("client CA pool was not installed")
	}
}

func testCAPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "shardfs-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

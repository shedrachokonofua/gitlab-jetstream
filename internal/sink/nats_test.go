package sink

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shdrch/gitlab-stream/internal/config"
)

func writeSelfSignedCert(t *testing.T, certPath, keyPath string, serial int64) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "gitlab-stream-test"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
}

func TestBuildTLSConfigReloadsRotatedClientCert(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "client.crt")
	keyPath := filepath.Join(dir, "client.key")

	// Missing files must fail fast at startup.
	if _, err := buildTLSConfig(config.NATSTLSConfig{
		Enabled:  true,
		CertFile: certPath,
		KeyFile:  keyPath,
	}); err == nil {
		t.Fatal("expected buildTLSConfig to fail fast when cert/key files are missing")
	}

	writeSelfSignedCert(t, certPath, keyPath, 1001)
	tlsCfg, err := buildTLSConfig(config.NATSTLSConfig{
		Enabled:  true,
		CertFile: certPath,
		KeyFile:  keyPath,
	})
	if err != nil {
		t.Fatalf("buildTLSConfig failed: %v", err)
	}
	if len(tlsCfg.Certificates) != 0 {
		t.Fatalf("expected static tlsCfg.Certificates to be empty when GetClientCertificate is used")
	}
	if tlsCfg.GetClientCertificate == nil {
		t.Fatal("expected GetClientCertificate callback to be configured")
	}

	// First handshake sees serial 1001.
	c1, err := tlsCfg.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("first GetClientCertificate failed: %v", err)
	}
	parsed1, err := x509.ParseCertificate(c1.Certificate[0])
	if err != nil {
		t.Fatalf("parse cert 1: %v", err)
	}
	if parsed1.SerialNumber.Int64() != 1001 {
		t.Fatalf("first cert serial = %d, want 1001", parsed1.SerialNumber.Int64())
	}

	// Rotate client certificate on disk (e.g. 24h step-ca renewal) and verify next handshake reloads it.
	writeSelfSignedCert(t, certPath, keyPath, 2002)
	c2, err := tlsCfg.GetClientCertificate(nil)
	if err != nil {
		t.Fatalf("second GetClientCertificate failed: %v", err)
	}
	parsed2, err := x509.ParseCertificate(c2.Certificate[0])
	if err != nil {
		t.Fatalf("parse cert 2: %v", err)
	}
	if parsed2.SerialNumber.Int64() != 2002 {
		t.Fatalf("rotated cert serial = %d, want 2002", parsed2.SerialNumber.Int64())
	}
}

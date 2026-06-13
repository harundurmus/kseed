package authconf

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/harundurmus/kseed/internal/config"
)

func writeTestCA(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Unix(0, 0),
		NotAfter:              time.Unix(1<<31-1, 0),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBuildTLSConfig(t *testing.T) {
	if tc, err := BuildTLSConfig(nil); err != nil || tc != nil {
		t.Errorf("nil cfg: got (%v, %v), want (nil, nil)", tc, err)
	}
	if tc, err := BuildTLSConfig(&config.TLSConfig{Enabled: false}); err != nil || tc != nil {
		t.Errorf("disabled: got (%v, %v), want (nil, nil)", tc, err)
	}
	tc, err := BuildTLSConfig(&config.TLSConfig{Enabled: true, InsecureSkipVerify: true})
	if err != nil || tc == nil || !tc.InsecureSkipVerify {
		t.Errorf("insecure: got (%+v, %v)", tc, err)
	}
	ca := writeTestCA(t)
	tc, err = BuildTLSConfig(&config.TLSConfig{Enabled: true, CAFile: ca})
	if err != nil || tc == nil || tc.RootCAs == nil {
		t.Errorf("ca: got (%+v, %v), want RootCAs set", tc, err)
	}
	if _, err := BuildTLSConfig(&config.TLSConfig{Enabled: true, CAFile: "/no/such/ca.pem"}); err == nil {
		t.Error("expected error for missing CA file")
	}
}

func TestBuildSASLMechanism(t *testing.T) {
	if m, err := BuildSASLMechanism(nil); err != nil || m != nil {
		t.Errorf("nil: got (%v, %v), want (nil, nil)", m, err)
	}
	for _, mech := range []string{"plain", "scram-sha-256", "scram-sha-512"} {
		m, err := BuildSASLMechanism(&config.SASLConfig{Mechanism: mech, Username: "u", Password: "p"})
		if err != nil || m == nil {
			t.Errorf("%s: got (%v, %v), want non-nil mechanism", mech, m, err)
		}
	}
	if _, err := BuildSASLMechanism(&config.SASLConfig{Mechanism: "bogus", Username: "u", Password: "p"}); err == nil {
		t.Error("expected error for unknown mechanism")
	}
}

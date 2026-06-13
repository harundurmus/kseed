// Package authconf turns config TLS/SASL/auth blocks into the concrete types
// the franz-go clients want. Shared by the Kafka sink and the registry client
// so the wiring lives in one tested place.
package authconf

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// BuildTLSConfig returns a *tls.Config for cfg, or (nil, nil) when TLS is not
// enabled. Loads an optional CA for server verification and an optional client
// cert/key pair for mTLS.
func BuildTLSConfig(cfg *config.TLSConfig) (*tls.Config, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}
	tc := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}
	if cfg.CAFile != "" {
		pemBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file %s: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no certificates found in CA file %s", cfg.CAFile)
		}
		tc.RootCAs = pool
	}
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	return tc, nil
}

// BuildSASLMechanism returns a sasl.Mechanism for cfg, or (nil, nil) when SASL
// is not configured. Errors on an unknown mechanism name.
func BuildSASLMechanism(cfg *config.SASLConfig) (sasl.Mechanism, error) {
	if cfg == nil || cfg.Mechanism == "" {
		return nil, nil
	}
	switch cfg.Mechanism {
	case "plain":
		return plain.Auth{User: cfg.Username, Pass: cfg.Password}.AsMechanism(), nil
	case "scram-sha-256":
		return scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha256Mechanism(), nil
	case "scram-sha-512":
		return scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("unknown SASL mechanism %q", cfg.Mechanism)
	}
}

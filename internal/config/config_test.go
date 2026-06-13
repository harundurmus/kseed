package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadValid(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid.yaml"))
	if err != nil {
		t.Fatalf("Load error: %v", err)
	}
	if len(cfg.Broker.Brokers) != 1 || cfg.Broker.Brokers[0] != "localhost:9092" {
		t.Errorf("brokers = %v", cfg.Broker.Brokers)
	}
	if cfg.Registry.URL != "http://localhost:8081" {
		t.Errorf("registry url = %q", cfg.Registry.URL)
	}
	if len(cfg.Topics) != 1 {
		t.Fatalf("topics len = %d, want 1", len(cfg.Topics))
	}
	tp := cfg.Topics[0]
	if tp.Name != "orders" || tp.Format != "json" || tp.Count != 1000 {
		t.Errorf("topic = %+v", tp)
	}
	if got := tp.Fields["amount"].Faker; got != "price" {
		t.Errorf("amount.faker = %q, want price", got)
	}
	if got := tp.Fields["currency"].Const; got != "TRY" {
		t.Errorf("currency.const = %v, want TRY", got)
	}
	if got := tp.Fields["status"].OneOf; len(got) != 2 {
		t.Errorf("status.oneof = %v, want 2 values", got)
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("testdata/nope.yaml"); err == nil {
		t.Error("expected error for missing file")
	}
}

func TestLoadExpandsEnvRefs(t *testing.T) {
	t.Setenv("KS_TEST_PASS", "fromenv")
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	yaml := `
broker:
  brokers: ["localhost:9092"]
  sasl:
    mechanism: plain
    username: alice
    password: ${KS_TEST_PASS}
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Broker.SASL.Password != "fromenv" {
		t.Errorf("password = %q, want %q", cfg.Broker.SASL.Password, "fromenv")
	}
}

func TestLoadMissingEnvRefErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	yaml := `
broker:
  brokers: ["localhost:9092"]
  sasl:
    mechanism: plain
    username: alice
    password: ${KS_DEFINITELY_UNSET_VAR}
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected error for undefined env var")
	}
}

func TestLoadAuthBlocks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.yaml")
	yaml := `
broker:
  brokers: ["localhost:9092"]
  tls:
    enabled: true
    caFile: /tmp/ca.pem
    insecureSkipVerify: true
  sasl:
    mechanism: scram-sha-256
    username: alice
    password: s3cret
registry:
  url: "http://localhost:8081"
  tls:
    enabled: true
  auth:
    username: ruser
    password: rpass
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Broker.TLS == nil || !cfg.Broker.TLS.Enabled || !cfg.Broker.TLS.InsecureSkipVerify {
		t.Errorf("broker.tls = %+v", cfg.Broker.TLS)
	}
	if cfg.Broker.TLS.CAFile != "/tmp/ca.pem" {
		t.Errorf("broker.tls.caFile = %q", cfg.Broker.TLS.CAFile)
	}
	if cfg.Broker.SASL == nil || cfg.Broker.SASL.Mechanism != "scram-sha-256" ||
		cfg.Broker.SASL.Username != "alice" || cfg.Broker.SASL.Password != "s3cret" {
		t.Errorf("broker.sasl = %+v", cfg.Broker.SASL)
	}
	if cfg.Registry.TLS == nil || !cfg.Registry.TLS.Enabled {
		t.Errorf("registry.tls = %+v", cfg.Registry.TLS)
	}
	if cfg.Registry.Auth == nil || cfg.Registry.Auth.Username != "ruser" || cfg.Registry.Auth.Password != "rpass" {
		t.Errorf("registry.auth = %+v", cfg.Registry.Auth)
	}
}

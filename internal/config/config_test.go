package config

import (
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

package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSeedAbortsOnInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "seed.yaml")
	// SASL block with empty username/password — Validate() must reject this
	// before any broker connection is attempted.
	yaml := `
broker:
  brokers: ["localhost:9092"]
  sasl:
    mechanism: plain
    username: ""
    password: ""
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := SeedCommand()
	cmd.SetArgs([]string{cfgPath})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected seed to abort on invalid config, got nil error")
	}
	if !strings.Contains(err.Error(), "username and password") && !strings.Contains(err.Error(), "config problem") {
		t.Fatalf("expected validation error mentioning username/password or config problem, got: %v", err)
	}
}

package config

import (
	"strings"
	"testing"
)

func TestValidateCollectsAllErrors(t *testing.T) {
	cfg := &Config{
		// no brokers
		Topics: []Topic{
			{Name: "", Format: "json", Schema: "x.json"},      // missing name
			{Name: "a", Format: "bogus", Schema: "x.json"},    // bad format
			{Name: "b", Format: "avro", Schema: "x.avsc"},     // avro without registry
		},
	}
	errs := cfg.Validate()
	if len(errs) < 4 {
		t.Fatalf("expected at least 4 errors, got %d: %v", len(errs), errs)
	}
	joined := strings.Join(errsToStrings(errs), "\n")
	for _, want := range []string{"brokers", "name", "format", "registry"} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected an error mentioning %q; got:\n%s", want, joined)
		}
	}
}

func errsToStrings(errs []error) []string {
	out := make([]string, len(errs))
	for i, e := range errs {
		out[i] = e.Error()
	}
	return out
}

func TestValidateAuthRules(t *testing.T) {
	cfg := &Config{
		Broker: Broker{
			Brokers: []string{"localhost:9092"},
			SASL:    &SASLConfig{Mechanism: "bogus", Username: "", Password: ""}, // bad mechanism + missing creds
			TLS:     &TLSConfig{Enabled: true, CertFile: "only-cert.pem"},        // key missing
		},
		Registry: Registry{
			URL:  "http://localhost:8081",
			Auth: &RegistryAuth{Username: "u", Password: "p", Token: "t"}, // basic + token conflict
		},
		Topics: []Topic{{Name: "a", Format: "json", Schema: "x.json"}},
	}
	joined := strings.Join(errsToStrings(cfg.Validate()), "\n")
	for _, want := range []string{"mechanism", "username", "keyFile", "token"} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected an error mentioning %q; got:\n%s", want, joined)
		}
	}
}

func TestValidateAuthValidNoErrors(t *testing.T) {
	cfg := &Config{
		Broker: Broker{
			Brokers: []string{"localhost:9092"},
			SASL:    &SASLConfig{Mechanism: "plain", Username: "u", Password: "p"},
			TLS:     &TLSConfig{Enabled: true, CertFile: "c.pem", KeyFile: "k.pem"},
		},
		Registry: Registry{URL: "http://localhost:8081", Auth: &RegistryAuth{Token: "t"}},
		Topics:   []Topic{{Name: "a", Format: "json", Schema: "x.json"}},
	}
	if errs := cfg.Validate(); len(errs) != 0 {
		t.Errorf("expected no errors, got %v", errs)
	}
}

func TestValidateRegistryPartialBasicAuth(t *testing.T) {
	cfg := &Config{
		Broker:   Broker{Brokers: []string{"localhost:9092"}},
		Registry: Registry{URL: "http://localhost:8081", Auth: &RegistryAuth{Username: "u"}}, // password missing
		Topics:   []Topic{{Name: "a", Format: "json", Schema: "x.json"}},
	}
	joined := strings.Join(errsToStrings(cfg.Validate()), "\n")
	if !strings.Contains(joined, "username and password must be set together") {
		t.Errorf("expected partial-basic-auth error; got:\n%s", joined)
	}
}

func TestValidateValidConfigNoErrors(t *testing.T) {
	min := 1.0
	cfg := &Config{
		Broker: Broker{Brokers: []string{"localhost:9092"}},
		Topics: []Topic{{Name: "a", Format: "json", Schema: "x.json", Rate: "10/s", Fields: map[string]FieldRule{"q": {Min: &min}}}},
	}
	if errs := cfg.Validate(); len(errs) != 0 {
		t.Errorf("expected no errors, got %v", errs)
	}
}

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

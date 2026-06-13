package generator

import (
	"net/mail"
	"testing"

	"github.com/google/uuid"
)

func TestInferEmail(t *testing.T) {
	g := New(1)
	v := g.inferred("email", "")
	if _, err := mail.ParseAddress(v.(string)); err != nil {
		t.Errorf("email field produced %q, not a valid address: %v", v, err)
	}
}

func TestInferUUID(t *testing.T) {
	g := New(1)
	v := g.inferred("userId", "uuid")
	if _, err := uuid.Parse(v.(string)); err != nil {
		t.Errorf("uuid field produced %q, not a valid uuid", v)
	}
}

func TestInferUnknownReturnsNil(t *testing.T) {
	g := New(1)
	if v := g.inferred("totallyrandomfield", ""); v != nil {
		t.Errorf("unknown field should return nil, got %v", v)
	}
}

func TestInferFormatIsNotDate(t *testing.T) {
	g := New(1)
	// "format" must NOT be treated as a date-time; with no matching rule it returns nil.
	if v := g.inferred("format", ""); v != nil {
		t.Errorf("field \"format\" should not infer a value, got %v", v)
	}
}

func TestInferCreatedAtIsDate(t *testing.T) {
	g := New(1)
	v := g.inferred("createdAt", "")
	s, ok := v.(string)
	if !ok || len(s) < 10 {
		t.Errorf("createdAt should infer a date-time string, got %v", v)
	}
}

func TestInferCountrynamePrefersCountry(t *testing.T) {
	g := New(1)
	v := g.inferred("countryname", "")
	if _, ok := v.(string); !ok || v == nil {
		t.Errorf("countryname should infer a (country) string, got %v", v)
	}
}

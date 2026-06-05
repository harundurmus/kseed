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

package jsonschema

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func TestParseObjectWithFormats(t *testing.T) {
	raw := []byte(`{
		"type": "object",
		"properties": {
			"id":    {"type": "integer"},
			"email": {"type": "string", "format": "email"},
			"tags":  {"type": "array", "items": {"type": "string"}}
		}
	}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	byName := map[string]*schema.Field{}
	for _, f := range ir.Root.Children {
		byName[f.Name] = f
	}
	if byName["id"].Kind != schema.KindInt {
		t.Errorf("id kind = %v, want int", byName["id"].Kind)
	}
	if byName["email"].Kind != schema.KindString || byName["email"].Format != "email" {
		t.Errorf("email = %+v, want string/email", byName["email"])
	}
	if byName["tags"].Kind != schema.KindArray || byName["tags"].Element.Kind != schema.KindString {
		t.Errorf("tags = %+v, want array of string", byName["tags"])
	}
}

func TestParseRejectsNonObjectRoot(t *testing.T) {
	if _, err := (Parser{}).Parse([]byte(`{"type":"string"}`)); err == nil {
		t.Error("expected error for non-object root schema")
	}
}

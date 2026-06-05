package generator

import (
	"strings"
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func objIR() *schema.IR {
	return &schema.IR{Root: &schema.Field{
		Kind: schema.KindObject,
		Children: []*schema.Field{
			{Name: "id", Kind: schema.KindInt},
			{Name: "name", Kind: schema.KindString},
			{Name: "active", Kind: schema.KindBool},
			{Name: "tags", Kind: schema.KindArray, Element: &schema.Field{Kind: schema.KindString}},
		},
	}}
}

func TestGenerateProducesAllFields(t *testing.T) {
	g := New(42)
	v, err := g.Generate(objIR(), nil)
	if err != nil {
		t.Fatalf("Generate error: %v", err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("expected map, got %T", v)
	}
	for _, key := range []string{"id", "name", "active", "tags"} {
		if _, present := m[key]; !present {
			t.Errorf("missing field %q", key)
		}
	}
	if _, ok := m["id"].(int64); !ok {
		t.Errorf("id type = %T, want int64", m["id"])
	}
	if _, ok := m["tags"].([]any); !ok {
		t.Errorf("tags type = %T, want []any", m["tags"])
	}
}

func TestGenerateDeterministic(t *testing.T) {
	a, _ := New(7).Generate(objIR(), nil)
	b, _ := New(7).Generate(objIR(), nil)
	if a.(map[string]any)["name"] != b.(map[string]any)["name"] {
		t.Error("same seed should produce identical values")
	}
}

func TestGenerateUsesInferenceForEmail(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{
		Kind:     schema.KindObject,
		Children: []*schema.Field{{Name: "email", Kind: schema.KindString}},
	}}
	v, _ := New(3).Generate(ir, nil)
	got := v.(map[string]any)["email"].(string)
	if !strings.Contains(got, "@") {
		t.Errorf("email field = %q, expected an address with @", got)
	}
}

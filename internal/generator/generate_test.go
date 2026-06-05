package generator

import (
	"strings"
	"testing"

	"github.com/harundurmus/kseed/internal/config"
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

func TestOverrideConst(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "currency", Kind: schema.KindString}}}}
	ov := map[string]config.FieldRule{"currency": {Const: "TRY"}}
	v, _ := New(1).Generate(ir, ov)
	if v.(map[string]any)["currency"] != "TRY" {
		t.Errorf("const override not applied: %v", v)
	}
}

func TestOverrideOneOf(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "status", Kind: schema.KindString}}}}
	ov := map[string]config.FieldRule{"status": {OneOf: []string{"NEW", "PAID"}}}
	v, _ := New(1).Generate(ir, ov)
	got := v.(map[string]any)["status"]
	if got != "NEW" && got != "PAID" {
		t.Errorf("oneof override produced %v, not in set", got)
	}
}

func TestOverrideMinMaxInt(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "qty", Kind: schema.KindInt}}}}
	min, max := 5.0, 10.0
	ov := map[string]config.FieldRule{"qty": {Min: &min, Max: &max}}
	v, _ := New(1).Generate(ir, ov)
	got := v.(map[string]any)["qty"].(int64)
	if got < 5 || got > 10 {
		t.Errorf("qty = %d, want in [5,10]", got)
	}
}

func TestOverrideInvalidFakerFallsThrough(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "city", Kind: schema.KindString}}}}
	ov := map[string]config.FieldRule{"city": {Faker: "notarealstrategy"}}
	v, _ := New(1).Generate(ir, ov)
	got := v.(map[string]any)["city"].(string)
	if got == "{notarealstrategy}" || got == "notarealstrategy" {
		t.Errorf("invalid faker tag leaked into output: %q (should fall through to inference/type default)", got)
	}
}

func TestOverrideValidFakerApplied(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "x", Kind: schema.KindString}}}}
	ov := map[string]config.FieldRule{"x": {Faker: "email"}}
	v, _ := New(1).Generate(ir, ov)
	got := v.(map[string]any)["x"].(string)
	if !strings.Contains(got, "@") {
		t.Errorf("valid faker:email should produce an email, got %q", got)
	}
}

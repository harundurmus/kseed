package runner

import "testing"

func TestRenderKey(t *testing.T) {
	kt, err := newKeyTemplate("{{ .customerId }}")
	if err != nil {
		t.Fatal(err)
	}
	got, err := kt.render(map[string]any{"customerId": "C-42"})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "C-42" {
		t.Errorf("key = %q, want C-42", got)
	}
}

func TestRenderKeyEmptyTemplateReturnsNil(t *testing.T) {
	kt, err := newKeyTemplate("")
	if err != nil {
		t.Fatal(err)
	}
	got, err := kt.render(map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Errorf("empty template should yield nil key, got %q", got)
	}
}

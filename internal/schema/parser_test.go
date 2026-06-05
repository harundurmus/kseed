package schema

import "testing"

type stubParser struct{}

func (stubParser) Parse(raw []byte) (*IR, error) {
	return &IR{Root: &Field{Kind: KindObject}}, nil
}

func TestRegisterAndGetParser(t *testing.T) {
	Register("stub", stubParser{})
	p, ok := ParserFor("stub")
	if !ok {
		t.Fatal("expected parser registered for \"stub\"")
	}
	ir, err := p.Parse([]byte("{}"))
	if err != nil {
		t.Fatalf("Parse returned error: %v", err)
	}
	if ir.Root.Kind != KindObject {
		t.Errorf("root kind = %v, want object", ir.Root.Kind)
	}
}

func TestParserForUnknown(t *testing.T) {
	if _, ok := ParserFor("does-not-exist"); ok {
		t.Error("expected ok=false for unknown format")
	}
}

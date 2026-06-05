package avro

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func TestParseRecord(t *testing.T) {
	raw := []byte(`{"type":"record","name":"Order","fields":[
		{"name":"id","type":"long"},
		{"name":"email","type":"string"},
		{"name":"paid","type":"boolean"},
		{"name":"tags","type":{"type":"array","items":"string"}}
	]}`)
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
	if byName["tags"].Kind != schema.KindArray || byName["tags"].Element.Kind != schema.KindString {
		t.Errorf("tags = %+v, want array of string", byName["tags"])
	}
}

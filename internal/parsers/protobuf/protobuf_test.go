package protobuf

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

const proto = `syntax = "proto3";
message Order {
  int64 id = 1;
  string email = 2;
  bool paid = 3;
  repeated string tags = 4;
}`

func TestParseFirstMessage(t *testing.T) {
	ir, err := Parser{}.Parse([]byte(proto))
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if ir.Root.Name != "Order" {
		t.Errorf("root name = %q, want Order (encoder needs it)", ir.Root.Name)
	}
	byName := map[string]*schema.Field{}
	for _, f := range ir.Root.Children {
		byName[f.Name] = f
	}
	if byName["id"].Kind != schema.KindInt {
		t.Errorf("id kind = %v, want int", byName["id"].Kind)
	}
	if byName["tags"].Kind != schema.KindArray {
		t.Errorf("tags kind = %v, want array", byName["tags"].Kind)
	}
}

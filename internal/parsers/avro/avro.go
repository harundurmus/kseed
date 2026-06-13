// Package avro parses an Avro record schema (.avsc) into schema.IR.
package avro

import (
	"encoding/json"
	"fmt"

	"github.com/harundurmus/kseed/internal/schema"
)

type Parser struct{}

func init() { schema.Register("avro", Parser{}) }

// avroType captures the subset of Avro we generate for: a primitive name
// ("long", "string", ...) or a nested type object.
type avroType struct {
	name   string
	object map[string]any
}

func (a *avroType) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		a.name = s
		return nil
	}
	return json.Unmarshal(b, &a.object)
}

type avroField struct {
	Name string   `json:"name"`
	Type avroType `json:"type"`
}

type avroRecord struct {
	Type   string      `json:"type"`
	Fields []avroField `json:"fields"`
}

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	var rec avroRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("invalid avro schema: %w", err)
	}
	if rec.Type != "record" {
		return nil, fmt.Errorf("top-level avro schema must be a record, got %q", rec.Type)
	}
	root := &schema.Field{Kind: schema.KindObject}
	for _, f := range rec.Fields {
		root.Children = append(root.Children, fieldFromAvro(f.Name, f.Type))
	}
	return &schema.IR{Root: root}, nil
}

func fieldFromAvro(name string, t avroType) *schema.Field {
	if t.object != nil {
		switch t.object["type"] {
		case "array":
			elem := elemType(t.object["items"])
			return &schema.Field{Name: name, Kind: schema.KindArray, Element: fieldFromAvro("", elem)}
		case "record":
			// nested record: re-marshal and recurse
			b, _ := json.Marshal(t.object)
			ir, err := Parser{}.Parse(b)
			if err == nil {
				ir.Root.Name = name
				return ir.Root
			}
		}
		return &schema.Field{Name: name, Kind: schema.KindString}
	}
	return &schema.Field{Name: name, Kind: kindForPrimitive(t.name)}
}

func elemType(items any) avroType {
	switch v := items.(type) {
	case string:
		return avroType{name: v}
	case map[string]any:
		return avroType{object: v}
	default:
		return avroType{name: "string"}
	}
}

func kindForPrimitive(name string) schema.Kind {
	switch name {
	case "long", "int":
		return schema.KindInt
	case "float", "double":
		return schema.KindFloat
	case "boolean":
		return schema.KindBool
	default: // "string", "bytes", "null", unknown
		return schema.KindString
	}
}

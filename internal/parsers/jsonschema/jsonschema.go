// Package jsonschema parses a JSON Schema document into schema.IR.
package jsonschema

import (
	"encoding/json"
	"fmt"

	"github.com/harundurmus/kseed/internal/schema"
)

type Parser struct{}

func init() { schema.Register("json-schema", Parser{}) }

type node struct {
	Type       string           `json:"type"`
	Format     string           `json:"format"`
	Properties map[string]*node `json:"properties"`
	Items      *node            `json:"items"`
}

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	var root node
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("invalid JSON Schema: %w", err)
	}
	if root.Type != "object" {
		return nil, fmt.Errorf("top-level schema type must be \"object\", got %q", root.Type)
	}
	return &schema.IR{Root: fieldFromNode("", &root)}, nil
}

func fieldFromNode(name string, n *node) *schema.Field {
	f := &schema.Field{Name: name, Format: n.Format}
	switch n.Type {
	case "object":
		f.Kind = schema.KindObject
		for k, child := range n.Properties {
			f.Children = append(f.Children, fieldFromNode(k, child))
		}
	case "array":
		f.Kind = schema.KindArray
		if n.Items != nil {
			f.Element = fieldFromNode("", n.Items)
		} else {
			f.Element = &schema.Field{Kind: schema.KindString}
		}
	case "integer":
		f.Kind = schema.KindInt
	case "number":
		f.Kind = schema.KindFloat
	case "boolean":
		f.Kind = schema.KindBool
	default: // "string" and unknowns
		f.Kind = schema.KindString
	}
	return f
}

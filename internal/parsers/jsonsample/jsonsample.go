// Package jsonsample infers a schema.IR from an example JSON document.
package jsonsample

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/harundurmus/kseed/internal/schema"
)

// Parser implements schema.Parser for the "json" format.
type Parser struct{}

func init() {
	schema.Register("json", Parser{})
}

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	var root any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	obj, ok := root.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected a JSON object at the top level, got %T", root)
	}
	field := fieldFromValue("", obj)
	return &schema.IR{Root: field}, nil
}

func fieldFromValue(name string, v any) *schema.Field {
	switch val := v.(type) {
	case map[string]any:
		f := &schema.Field{Name: name, Kind: schema.KindObject}
		for k, child := range val {
			f.Children = append(f.Children, fieldFromValue(k, child))
		}
		return f
	case []any:
		f := &schema.Field{Name: name, Kind: schema.KindArray}
		if len(val) > 0 {
			f.Element = fieldFromValue("", val[0])
		} else {
			f.Element = &schema.Field{Kind: schema.KindString}
		}
		return f
	case json.Number:
		if _, err := val.Int64(); err == nil {
			return &schema.Field{Name: name, Kind: schema.KindInt}
		}
		return &schema.Field{Name: name, Kind: schema.KindFloat}
	case string:
		return &schema.Field{Name: name, Kind: schema.KindString}
	case bool:
		return &schema.Field{Name: name, Kind: schema.KindBool}
	default: // nil
		return &schema.Field{Name: name, Kind: schema.KindNull}
	}
}

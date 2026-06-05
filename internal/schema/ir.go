// Package schema defines the internal representation (IR) that every input
// format (JSON sample, JSON Schema, Avro, Protobuf) is parsed into. The
// generator consumes only the IR, so it is format-agnostic.
package schema

// Kind is the category of a field's value.
type Kind int

const (
	KindObject Kind = iota
	KindArray
	KindString
	KindInt
	KindFloat
	KindBool
	KindNull
)

func (k Kind) String() string {
	switch k {
	case KindObject:
		return "object"
	case KindArray:
		return "array"
	case KindString:
		return "string"
	case KindInt:
		return "int"
	case KindFloat:
		return "float"
	case KindBool:
		return "bool"
	case KindNull:
		return "null"
	default:
		return "unknown"
	}
}

// Field is one node in a schema tree.
type Field struct {
	Name     string   // field name ("" for the root and for array elements)
	Kind     Kind     // value category
	Format   string   // optional semantic hint inferred from name/format, e.g. "email", "uuid", "date-time"
	Children []*Field // populated when Kind == KindObject
	Element  *Field   // populated when Kind == KindArray (the element schema)
}

// IR is a parsed message schema. Root is always an object field.
type IR struct {
	Root *Field
}

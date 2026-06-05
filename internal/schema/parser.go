package schema

// Parser turns a raw schema document (an example JSON, a JSON Schema, a .proto,
// or an .avsc) into the internal IR. Implementing this interface and calling
// Register is all that is needed to add a new input format.
type Parser interface {
	Parse(raw []byte) (*IR, error)
}

var registry = map[string]Parser{}

// Register makes a parser available under a format key used in seed.yaml
// (e.g. "json", "json-schema", "avro", "protobuf"). Call from an init() func.
func Register(format string, p Parser) {
	registry[format] = p
}

// ParserFor returns the parser registered for a format key.
func ParserFor(format string) (Parser, bool) {
	p, ok := registry[format]
	return p, ok
}

// Package encoders defines how a generated value is serialized to the wire.
package encoders

import "github.com/harundurmus/kseed/internal/schema"

// Encoder serializes a generated value. ir and schemaID are used by
// schema-registry formats (Avro/Protobuf); JSON ignores them.
type Encoder interface {
	Encode(value any, ir *schema.IR, schemaID int) ([]byte, error)
}

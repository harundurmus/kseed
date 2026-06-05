// Package avroenc encodes values as Avro with the Confluent wire format.
package avroenc

import (
	"encoding/binary"
	"fmt"

	"github.com/hamba/avro/v2"
	"github.com/harundurmus/kseed/internal/schema"
)

type Encoder struct {
	sch       avro.Schema
	int32Flds map[string]bool // field names whose Avro type is "int" (32-bit)
}

// New parses the Avro schema text once for reuse and identifies fields that
// need int64→int conversion (hamba rejects int64 for Avro "int").
func New(schemaText string) (*Encoder, error) {
	s, err := avro.Parse(schemaText)
	if err != nil {
		return nil, fmt.Errorf("parse avro schema: %w", err)
	}
	e := &Encoder{sch: s, int32Flds: map[string]bool{}}
	if rec, ok := s.(*avro.RecordSchema); ok {
		for _, f := range rec.Fields() {
			if f.Type().Type() == avro.Int {
				e.int32Flds[f.Name()] = true
			}
		}
	}
	return e, nil
}

func (e *Encoder) Encode(value any, _ *schema.IR, schemaID int) ([]byte, error) {
	if m, ok := value.(map[string]any); ok && len(e.int32Flds) > 0 {
		conv := make(map[string]any, len(m))
		for k, v := range m {
			if e.int32Flds[k] {
				if n, ok := v.(int64); ok {
					conv[k] = int(n) // hamba accepts Go int for Avro "int" (32-bit)
					continue
				}
			}
			conv[k] = v
		}
		value = conv
	}
	body, err := avro.Marshal(e.sch, value)
	if err != nil {
		return nil, fmt.Errorf("avro marshal: %w", err)
	}
	out := make([]byte, 5+len(body))
	out[0] = 0x00
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID))
	copy(out[5:], body)
	return out, nil
}

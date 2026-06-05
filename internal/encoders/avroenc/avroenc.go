// Package avroenc encodes values as Avro with the Confluent wire format.
package avroenc

import (
	"encoding/binary"
	"fmt"

	"github.com/hamba/avro/v2"
	"github.com/harundurmus/kseed/internal/schema"
)

type Encoder struct {
	sch avro.Schema
}

// New parses the Avro schema text once for reuse.
func New(schemaText string) (*Encoder, error) {
	s, err := avro.Parse(schemaText)
	if err != nil {
		return nil, fmt.Errorf("parse avro schema: %w", err)
	}
	return &Encoder{sch: s}, nil
}

func (e *Encoder) Encode(value any, _ *schema.IR, schemaID int) ([]byte, error) {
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

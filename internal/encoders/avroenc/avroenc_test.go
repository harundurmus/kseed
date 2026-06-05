package avroenc

import (
	"encoding/binary"
	"testing"
)

func TestEncodeAvroIntField(t *testing.T) {
	const s = `{"type":"record","name":"R","fields":[{"name":"small","type":"int"},{"name":"big","type":"long"}]}`
	enc, err := New(s)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// generator supplies int64 for both
	b, err := enc.Encode(map[string]any{"small": int64(7), "big": int64(8)}, nil, 1)
	if err != nil {
		t.Fatalf("Encode (avro int should be handled): %v", err)
	}
	if len(b) < 5 {
		t.Fatalf("short output: %v", b)
	}
}

const avroSchema = `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}`

func TestEncodeWireFormat(t *testing.T) {
	enc, err := New(avroSchema)
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	val := map[string]any{"id": int64(7), "name": "ada"}
	b, err := enc.Encode(val, nil, 42)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	if len(b) < 5 {
		t.Fatalf("encoded too short: %d bytes", len(b))
	}
	if b[0] != 0x00 {
		t.Errorf("magic byte = %#x, want 0x00", b[0])
	}
	if id := binary.BigEndian.Uint32(b[1:5]); id != 42 {
		t.Errorf("schema id = %d, want 42", id)
	}
}

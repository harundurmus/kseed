package protobufenc

import "testing"

const proto = `syntax = "proto3";
message Order {
  int64 id = 1;
  string name = 2;
}`

func TestEncodeWireFormatPrefix(t *testing.T) {
	enc, err := New(proto, "Order")
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	b, err := enc.Encode(map[string]any{"id": int64(9), "name": "ada"}, nil, 7)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	if len(b) < 6 || b[0] != 0x00 {
		t.Fatalf("bad prefix: %v", b)
	}
	// bytes 1..4 schema id big-endian = 7
	if b[1] != 0 || b[2] != 0 || b[3] != 0 || b[4] != 7 {
		t.Errorf("schema id bytes = %v, want 0,0,0,7", b[1:5])
	}
	// byte 5 is the message-index varint 0x00 for the first message
	if b[5] != 0x00 {
		t.Errorf("message index byte = %#x, want 0x00", b[5])
	}
}

func TestEncodeIntegerWidths(t *testing.T) {
	const p = `syntax = "proto3";
message Nums {
  int32 a = 1;
  uint32 b = 2;
  uint64 c = 3;
  sint32 d = 4;
  int64 e = 5;
}`
	enc, err := New(p, "Nums")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// generator always supplies int64 values
	v := map[string]any{"a": int64(1), "b": int64(2), "c": int64(3), "d": int64(4), "e": int64(5)}
	b, err := enc.Encode(v, nil, 1)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(b) < 6 {
		t.Fatalf("short output: %v", b)
	}
}

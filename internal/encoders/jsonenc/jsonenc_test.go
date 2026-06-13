package jsonenc

import (
	"encoding/json"
	"testing"
)

func TestEncodeRoundTrip(t *testing.T) {
	in := map[string]any{"id": int64(5), "name": "ada"}
	b, err := (Encoder{}).Encode(in, nil, 0)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("produced invalid JSON: %v", err)
	}
	if out["name"] != "ada" {
		t.Errorf("name = %v, want ada", out["name"])
	}
}

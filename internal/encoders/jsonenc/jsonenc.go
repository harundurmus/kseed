// Package jsonenc encodes values as plain JSON.
package jsonenc

import (
	"encoding/json"

	"github.com/harundurmus/kseed/internal/schema"
)

type Encoder struct{}

func (Encoder) Encode(value any, _ *schema.IR, _ int) ([]byte, error) {
	return json.Marshal(value)
}

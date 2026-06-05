// Package generator produces values from a schema.IR. Field overrides and
// name-based inference layer on top in infer.go.
package generator

import (
	"fmt"

	"github.com/brianvoe/gofakeit/v7"
	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/schema"
)

type Generator struct {
	faker *gofakeit.Faker
}

// New returns a generator seeded for deterministic output.
func New(seed uint64) *Generator {
	return &Generator{faker: gofakeit.New(seed)}
}

// Generate produces one value for the IR root. overrides is keyed by top-level
// field name (nil if none). It is consumed fully here in M2; in M1 it is unused.
func (g *Generator) Generate(ir *schema.IR, overrides map[string]config.FieldRule) (any, error) {
	return g.value(ir.Root, overrides)
}

func (g *Generator) value(f *schema.Field, overrides map[string]config.FieldRule) (any, error) {
	switch f.Kind {
	case schema.KindObject:
		m := make(map[string]any, len(f.Children))
		for _, child := range f.Children {
			v, err := g.value(child, nil) // nested overrides handled in M2
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", child.Name, err)
			}
			m[child.Name] = v
		}
		return m, nil
	case schema.KindArray:
		n := g.faker.IntRange(1, 3)
		arr := make([]any, n)
		for i := range arr {
			v, err := g.value(f.Element, nil)
			if err != nil {
				return nil, err
			}
			arr[i] = v
		}
		return arr, nil
	case schema.KindString:
		if v := g.inferred(f.Name, f.Format); v != nil {
			return v, nil
		}
		return g.faker.Word(), nil
	case schema.KindInt:
		return int64(g.faker.IntRange(0, 1_000_000)), nil
	case schema.KindFloat:
		return g.faker.Float64Range(0, 10_000), nil
	case schema.KindBool:
		return g.faker.Bool(), nil
	default: // KindNull
		return nil, nil
	}
}

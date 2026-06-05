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
// field name (nil if none).
func (g *Generator) Generate(ir *schema.IR, overrides map[string]config.FieldRule) (any, error) {
	return g.valueWithRule(ir.Root, overrides, false)
}

// valueWithRule generates a value for f. When topLevel is true, an override
// rule from overrides[f.Name] (if present) takes precedence.
func (g *Generator) valueWithRule(f *schema.Field, overrides map[string]config.FieldRule, topLevel bool) (any, error) {
	if topLevel {
		if rule, ok := overrides[f.Name]; ok {
			if v, handled := g.applyRule(f, rule); handled {
				return v, nil
			}
		}
	}
	switch f.Kind {
	case schema.KindObject:
		m := make(map[string]any, len(f.Children))
		for _, child := range f.Children {
			v, err := g.valueWithRule(child, overrides, true)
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
			v, err := g.valueWithRule(f.Element, overrides, false)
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
	default:
		return nil, nil
	}
}

// applyRule returns (value, true) if the rule produced a value, else (nil, false).
func (g *Generator) applyRule(f *schema.Field, r config.FieldRule) (any, bool) {
	switch {
	case r.Const != "":
		return r.Const, true
	case len(r.OneOf) > 0:
		return r.OneOf[g.faker.IntRange(0, len(r.OneOf)-1)], true
	case r.Faker != "":
		pattern := "{" + r.Faker + "}"
		if v, err := g.faker.Generate(pattern); err == nil && v != pattern {
			return v, true
		}
		return nil, false
	case r.Min != nil && r.Max != nil:
		if f.Kind == schema.KindFloat {
			return g.faker.Float64Range(*r.Min, *r.Max), true
		}
		return int64(g.faker.IntRange(int(*r.Min), int(*r.Max))), true
	default:
		return nil, false
	}
}

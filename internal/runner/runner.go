// Package runner orchestrates a seeding run: schema -> generate -> encode -> produce.
package runner

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/encoders"
	"github.com/harundurmus/kseed/internal/encoders/avroenc"
	"github.com/harundurmus/kseed/internal/encoders/jsonenc"
	"github.com/harundurmus/kseed/internal/encoders/protobufenc"
	"github.com/harundurmus/kseed/internal/generator"
	"github.com/harundurmus/kseed/internal/schema"
	"github.com/harundurmus/kseed/internal/sink"

	// register parsers via init()
	_ "github.com/harundurmus/kseed/internal/parsers/avro"
	_ "github.com/harundurmus/kseed/internal/parsers/jsonsample"
	_ "github.com/harundurmus/kseed/internal/parsers/jsonschema"
	_ "github.com/harundurmus/kseed/internal/parsers/protobuf"
)

type Runner struct {
	sink        sink.Sink
	reg         Registry // nil when no schema registry is configured
	seed        uint64
	maxErrors   int
	dryRun      bool
	out         io.Writer        // dry-run destination; defaults to os.Stdout
	encOverride encoders.Encoder // non-nil overrides encoderFor; used in tests only
}

// Registry registers a schema and returns its wire-format ID. Implemented by
// internal/registry.Client (adapted in the seed command).
type Registry interface {
	Register(ctx context.Context, subject, schemaText string, avro bool) (int, error)
}

type Result struct {
	Topic    string
	Produced int
	Errors   int
	lastErr  error
}

// Err returns the terminal error for this topic, if any.
func (r Result) Err() error { return r.lastErr }

func New(s sink.Sink, reg Registry, seed uint64) *Runner {
	return &Runner{sink: s, reg: reg, seed: seed, out: os.Stdout}
}

func (r *Runner) WithMaxErrors(n int) *Runner { r.maxErrors = n; return r }
func (r *Runner) WithDryRun(v bool) *Runner   { r.dryRun = v; return r }

func encoderFor(format string, raw []byte, ir *schema.IR) (encoders.Encoder, error) {
	switch format {
	case "json", "json-schema":
		return jsonenc.Encoder{}, nil
	case "avro":
		return avroenc.New(string(raw))
	case "protobuf":
		return protobufenc.New(string(raw), ir.Root.Name)
	default:
		return nil, fmt.Errorf("no encoder for format %q", format)
	}
}

func (r *Runner) RunTopic(ctx context.Context, t config.Topic) (Result, error) {
	res := Result{Topic: t.Name}

	raw, err := os.ReadFile(t.Schema)
	if err != nil {
		return res, fmt.Errorf("read schema %s: %w", t.Schema, err)
	}
	parser, ok := schema.ParserFor(t.Format)
	if !ok {
		return res, fmt.Errorf("unknown format %q", t.Format)
	}
	ir, err := parser.Parse(raw)
	if err != nil {
		return res, fmt.Errorf("parse schema for topic %s: %w", t.Name, err)
	}
	enc, err := encoderFor(t.Format, raw, ir)
	if err != nil {
		return res, err
	}
	if r.encOverride != nil {
		enc = r.encOverride
	}

	if t.Create {
		if err := r.sink.EnsureTopic(ctx, t.Name, t.Partitions); err != nil {
			return res, err
		}
	}

	schemaID := 0
	if !r.dryRun && (t.Format == "avro" || t.Format == "protobuf") {
		if r.reg == nil {
			return res, fmt.Errorf("topic %s: format %q requires a schema registry", t.Name, t.Format)
		}
		id, err := r.reg.Register(ctx, t.Name+"-value", string(raw), t.Format == "avro")
		if err != nil {
			return res, err
		}
		schemaID = id
	}

	gen := generator.New(r.seed)
	kt, err := newKeyTemplate(t.Key)
	if err != nil {
		return res, fmt.Errorf("topic %s key template: %w", t.Name, err)
	}
	limiter, err := parseRate(t.Rate)
	if err != nil {
		return res, err
	}
	infinite := t.Count == 0
	for i := 0; infinite || i < t.Count; i++ {
		if err := ctx.Err(); err != nil {
			break
		}
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				break
			}
		}
		val, err := gen.Generate(ir, t.Fields)
		if err != nil {
			res.Errors++
			if res.Errors > r.maxErrors {
				return res, fmt.Errorf("generate for topic %s: %w", t.Name, err)
			}
			continue
		}
		bytes, err := enc.Encode(val, ir, schemaID)
		if err != nil {
			res.Errors++
			if res.Errors > r.maxErrors {
				return res, fmt.Errorf("encode for topic %s: %w", t.Name, err)
			}
			continue
		}
		key, err := kt.render(val)
		if err != nil {
			return res, fmt.Errorf("render key for topic %s: %w", t.Name, err)
		}
		if r.dryRun {
			_, _ = fmt.Fprintf(r.out, "%s\t%s\t%s\n", t.Name, key, bytes)
			res.Produced++
			continue
		}
		if err := r.sink.Produce(ctx, t.Name, key, bytes); err != nil {
			res.Errors++
			if res.Errors > r.maxErrors {
				return res, fmt.Errorf("produce to topic %s: %w", t.Name, err)
			}
			continue
		}
		res.Produced++
	}
	return res, r.sink.Flush(ctx)
}

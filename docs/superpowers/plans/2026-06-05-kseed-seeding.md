# kseed Seeding CLI — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A pure-Go CLI (`kseed`) that reads a declarative `seed.yaml`, generates schema-aware fake data with smart inference + per-field overrides, and produces it to an existing Kafka broker (with Schema Registry support for Avro/Protobuf).

**Architecture:** Approach A — every input format is parsed into a common Schema IR; a single generator produces values from the IR; format-specific encoders serialize to the wire; a Sink produces to Kafka. Three extension points: `Parser` (format→IR), `Encoder` (value→bytes), `Sink` (bytes→broker).

**Tech Stack:** Go 1.22, `franz-go` (kgo client + sr Schema Registry + kadm admin), `gofakeit/v7` (fake data), `cobra` (CLI), `goccy/go-yaml` (config), `testcontainers-go` + Redpanda (integration tests).

**Module path:** `github.com/harundurmus/kseed`

**Milestones (each leaves working, testable software):**
- **M1 (Tasks 1–8):** End-to-end JSON-sample seeding to a real broker via `kseed seed`.
- **M2 (Tasks 9–12):** Generator intelligence — inference + override grammar.
- **M3 (Tasks 13–16):** Rate limiting, infinite stream, per-topic concurrency, progress, graceful shutdown.
- **M4 (Tasks 17–20):** `validate`, `--dry-run`, `--max-errors`, exit codes, `init`.
- **M5 (Tasks 21–22):** JSON Schema parser.
- **M6 (Tasks 23–26):** Avro parser + Schema Registry client + Avro wire-format encoder.
- **M7 (Tasks 27–29):** Protobuf parser + encoder.
- **M8 (Task 30):** Integration tests with testcontainers + Redpanda.

---

## File Structure

```
cmd/kseed/main.go                  # cobra root, wires commands
internal/config/config.go          # seed.yaml types + Load + Validate
internal/config/config_test.go
internal/schema/ir.go              # Schema IR types (Field, IR, Kind)
internal/schema/parser.go          # Parser interface + registry (format -> Parser)
internal/parsers/jsonsample/jsonsample.go
internal/parsers/jsonschema/jsonschema.go
internal/parsers/avro/avro.go
internal/parsers/protobuf/protobuf.go
internal/generator/infer.go        # field-name/format -> fake strategy
internal/generator/generate.go     # IR + overrides -> map[string]any
internal/encoders/encoder.go       # Encoder interface
internal/encoders/jsonenc/jsonenc.go
internal/encoders/avroenc/avroenc.go
internal/encoders/protobufenc/protobufenc.go
internal/registry/registry.go      # Schema Registry client wrapper
internal/sink/sink.go              # Sink interface
internal/sink/kafka/kafka.go       # franz-go producer + admin
internal/runner/runner.go          # orchestrates: parse -> generate -> encode -> produce
internal/cli/seed.go               # `seed` command
internal/cli/validate.go           # `validate` command
internal/cli/initcmd.go            # `init` command
```

Each file has one responsibility; extension points (`parsers/`, `encoders/`, `sink/`) are isolated so a contributor adds a format with a Parser+Encoder pair and a protocol with a Sink — the core never changes.

---

## Task 1: Project skeleton + Go module

**Files:**
- Create: `go.mod`
- Create: `cmd/kseed/main.go`
- Create: `.gitignore`

- [ ] **Step 1: Initialize the module and add dependencies**

Run:
```bash
cd /Users/harundurmus/Desktop/harun/kseed
go mod init github.com/harundurmus/kseed
go get github.com/spf13/cobra@latest
go get github.com/brianvoe/gofakeit/v7@latest
go get github.com/goccy/go-yaml@latest
go get github.com/twmb/franz-go@latest
go get github.com/twmb/franz-go/pkg/kadm@latest
go get github.com/twmb/franz-go/pkg/sr@latest
```
Expected: `go.mod` and `go.sum` created with these requires.

- [ ] **Step 2: Create `.gitignore`**

```
/kseed
/dist/
*.out
```

- [ ] **Step 3: Create minimal `cmd/kseed/main.go`**

```go
package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

func main() {
	root := &cobra.Command{
		Use:   "kseed",
		Short: "Schema-aware fake data seeder for Kafka",
	}
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

- [ ] **Step 4: Verify it builds and runs**

Run: `go build ./... && go run ./cmd/kseed --help`
Expected: prints usage with "Schema-aware fake data seeder for Kafka", exit 0.

- [ ] **Step 5: Commit**

```bash
git add go.mod go.sum .gitignore cmd/kseed/main.go
git commit -m "feat: project skeleton with cobra root command"
```

---

## Task 2: Schema IR types

**Files:**
- Create: `internal/schema/ir.go`
- Test: `internal/schema/ir_test.go`

- [ ] **Step 1: Write the failing test**

`internal/schema/ir_test.go`:
```go
package schema

import "testing"

func TestFieldKindString(t *testing.T) {
	cases := map[Kind]string{
		KindObject: "object",
		KindArray:  "array",
		KindString: "string",
		KindInt:    "int",
		KindFloat:  "float",
		KindBool:   "bool",
		KindNull:   "null",
	}
	for k, want := range cases {
		if got := k.String(); got != want {
			t.Errorf("Kind(%d).String() = %q, want %q", k, got, want)
		}
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/schema/`
Expected: FAIL — `undefined: Kind`.

- [ ] **Step 3: Write `internal/schema/ir.go`**

```go
// Package schema defines the internal representation (IR) that every input
// format (JSON sample, JSON Schema, Avro, Protobuf) is parsed into. The
// generator consumes only the IR, so it is format-agnostic.
package schema

// Kind is the category of a field's value.
type Kind int

const (
	KindObject Kind = iota
	KindArray
	KindString
	KindInt
	KindFloat
	KindBool
	KindNull
)

func (k Kind) String() string {
	switch k {
	case KindObject:
		return "object"
	case KindArray:
		return "array"
	case KindString:
		return "string"
	case KindInt:
		return "int"
	case KindFloat:
		return "float"
	case KindBool:
		return "bool"
	case KindNull:
		return "null"
	default:
		return "unknown"
	}
}

// Field is one node in a schema tree.
type Field struct {
	Name     string   // field name ("" for the root and for array elements)
	Kind     Kind     // value category
	Format   string   // optional semantic hint inferred from name/format, e.g. "email", "uuid", "date-time"
	Children []*Field // populated when Kind == KindObject
	Element  *Field   // populated when Kind == KindArray (the element schema)
}

// IR is a parsed message schema. Root is always an object field.
type IR struct {
	Root *Field
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/schema/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/schema/ir.go internal/schema/ir_test.go
git commit -m "feat: schema IR types"
```

---

## Task 3: Parser interface + format registry

**Files:**
- Create: `internal/schema/parser.go`
- Test: `internal/schema/parser_test.go`

- [ ] **Step 1: Write the failing test**

`internal/schema/parser_test.go`:
```go
package schema

import "testing"

type stubParser struct{}

func (stubParser) Parse(raw []byte) (*IR, error) {
	return &IR{Root: &Field{Kind: KindObject}}, nil
}

func TestRegisterAndGetParser(t *testing.T) {
	Register("stub", stubParser{})
	p, ok := ParserFor("stub")
	if !ok {
		t.Fatal("expected parser registered for \"stub\"")
	}
	ir, err := p.Parse([]byte("{}"))
	if err != nil {
		t.Fatalf("Parse returned error: %v", err)
	}
	if ir.Root.Kind != KindObject {
		t.Errorf("root kind = %v, want object", ir.Root.Kind)
	}
}

func TestParserForUnknown(t *testing.T) {
	if _, ok := ParserFor("does-not-exist"); ok {
		t.Error("expected ok=false for unknown format")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/schema/`
Expected: FAIL — `undefined: Register`.

- [ ] **Step 3: Write `internal/schema/parser.go`**

```go
package schema

// Parser turns a raw schema document (an example JSON, a JSON Schema, a .proto,
// or an .avsc) into the internal IR. Implementing this interface and calling
// Register is all that is needed to add a new input format.
type Parser interface {
	Parse(raw []byte) (*IR, error)
}

var registry = map[string]Parser{}

// Register makes a parser available under a format key used in seed.yaml
// (e.g. "json", "json-schema", "avro", "protobuf"). Call from an init() func.
func Register(format string, p Parser) {
	registry[format] = p
}

// ParserFor returns the parser registered for a format key.
func ParserFor(format string) (Parser, bool) {
	p, ok := registry[format]
	return p, ok
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/schema/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/schema/parser.go internal/schema/parser_test.go
git commit -m "feat: parser interface and format registry"
```

---

## Task 4: JSON-sample parser (example JSON → IR)

**Files:**
- Create: `internal/parsers/jsonsample/jsonsample.go`
- Test: `internal/parsers/jsonsample/jsonsample_test.go`

This parser infers structure from an example JSON document. It only infers `Kind` here; semantic `Format` inference (email/uuid) happens in the generator's inference step (Task 9) so it is shared across all formats.

- [ ] **Step 1: Write the failing test**

`internal/parsers/jsonsample/jsonsample_test.go`:
```go
package jsonsample

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func TestParseFlatObject(t *testing.T) {
	raw := []byte(`{"id": 1, "name": "ada", "active": true, "score": 1.5}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if ir.Root.Kind != schema.KindObject {
		t.Fatalf("root kind = %v, want object", ir.Root.Kind)
	}
	kinds := map[string]schema.Kind{}
	for _, f := range ir.Root.Children {
		kinds[f.Name] = f.Kind
	}
	if kinds["id"] != schema.KindInt {
		t.Errorf("id kind = %v, want int", kinds["id"])
	}
	if kinds["name"] != schema.KindString {
		t.Errorf("name kind = %v, want string", kinds["name"])
	}
	if kinds["active"] != schema.KindBool {
		t.Errorf("active kind = %v, want bool", kinds["active"])
	}
	if kinds["score"] != schema.KindFloat {
		t.Errorf("score kind = %v, want float", kinds["score"])
	}
}

func TestParseNestedAndArray(t *testing.T) {
	raw := []byte(`{"user": {"email": "a@b.com"}, "tags": ["x", "y"]}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	var user, tags *schema.Field
	for _, f := range ir.Root.Children {
		switch f.Name {
		case "user":
			user = f
		case "tags":
			tags = f
		}
	}
	if user == nil || user.Kind != schema.KindObject || len(user.Children) != 1 {
		t.Fatalf("user not parsed as object with one child: %+v", user)
	}
	if tags == nil || tags.Kind != schema.KindArray || tags.Element == nil {
		t.Fatalf("tags not parsed as array with element: %+v", tags)
	}
	if tags.Element.Kind != schema.KindString {
		t.Errorf("tags element kind = %v, want string", tags.Element.Kind)
	}
}

func TestParseRejectsNonObjectRoot(t *testing.T) {
	if _, err := (Parser{}).Parse([]byte(`[1,2,3]`)); err == nil {
		t.Error("expected error for non-object root")
	}
}

func TestParseRejectsInvalidJSON(t *testing.T) {
	if _, err := (Parser{}).Parse([]byte(`{not json`)); err == nil {
		t.Error("expected error for invalid JSON")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/parsers/jsonsample/`
Expected: FAIL — `undefined: Parser`.

- [ ] **Step 3: Write `internal/parsers/jsonsample/jsonsample.go`**

```go
// Package jsonsample infers a schema.IR from an example JSON document.
package jsonsample

import (
	"encoding/json"
	"fmt"

	"github.com/harundurmus/kseed/internal/schema"
)

// Parser implements schema.Parser for the "json" format.
type Parser struct{}

func init() {
	schema.Register("json", Parser{})
}

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	var root any
	dec := json.NewDecoder(bytesReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	obj, ok := root.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected a JSON object at the top level, got %T", root)
	}
	field := fieldFromValue("", obj)
	return &schema.IR{Root: field}, nil
}

func fieldFromValue(name string, v any) *schema.Field {
	switch val := v.(type) {
	case map[string]any:
		f := &schema.Field{Name: name, Kind: schema.KindObject}
		for k, child := range val {
			f.Children = append(f.Children, fieldFromValue(k, child))
		}
		return f
	case []any:
		f := &schema.Field{Name: name, Kind: schema.KindArray}
		if len(val) > 0 {
			f.Element = fieldFromValue("", val[0])
		} else {
			f.Element = &schema.Field{Kind: schema.KindString}
		}
		return f
	case json.Number:
		if _, err := val.Int64(); err == nil {
			return &schema.Field{Name: name, Kind: schema.KindInt}
		}
		return &schema.Field{Name: name, Kind: schema.KindFloat}
	case string:
		return &schema.Field{Name: name, Kind: schema.KindString}
	case bool:
		return &schema.Field{Name: name, Kind: schema.KindBool}
	default: // nil
		return &schema.Field{Name: name, Kind: schema.KindNull}
	}
}
```

Add a tiny helper at the bottom of the same file (avoids an extra import collision):
```go
import "bytes"

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
```
(Merge the `bytes` import into the import block above; do not keep two import blocks.)

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/parsers/jsonsample/`
Expected: PASS (all four tests).

- [ ] **Step 5: Commit**

```bash
git add internal/parsers/jsonsample/
git commit -m "feat: json-sample parser infers IR from example JSON"
```

---

## Task 5: Config types + Load

**Files:**
- Create: `internal/config/config.go`
- Test: `internal/config/config_test.go`
- Create test fixture: `internal/config/testdata/valid.yaml`

- [ ] **Step 1: Create the fixture `internal/config/testdata/valid.yaml`**

```yaml
broker:
  brokers: ["localhost:9092"]
registry:
  url: "http://localhost:8081"
topics:
  - name: orders
    format: json
    schema: ./order.json
    create: true
    partitions: 3
    count: 1000
    rate: "50/s"
    key: "{{ .customerId }}"
    fields:
      status: { oneof: ["NEW", "PAID"] }
      amount: { faker: price, min: 10, max: 5000 }
      currency: { const: "TRY" }
```

- [ ] **Step 2: Write the failing test**

`internal/config/config_test.go`:
```go
package config

import (
	"path/filepath"
	"testing"
)

func TestLoadValid(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid.yaml"))
	if err != nil {
		t.Fatalf("Load error: %v", err)
	}
	if len(cfg.Broker.Brokers) != 1 || cfg.Broker.Brokers[0] != "localhost:9092" {
		t.Errorf("brokers = %v", cfg.Broker.Brokers)
	}
	if cfg.Registry.URL != "http://localhost:8081" {
		t.Errorf("registry url = %q", cfg.Registry.URL)
	}
	if len(cfg.Topics) != 1 {
		t.Fatalf("topics len = %d, want 1", len(cfg.Topics))
	}
	tp := cfg.Topics[0]
	if tp.Name != "orders" || tp.Format != "json" || tp.Count != 1000 {
		t.Errorf("topic = %+v", tp)
	}
	if got := tp.Fields["amount"].Faker; got != "price" {
		t.Errorf("amount.faker = %q, want price", got)
	}
	if got := tp.Fields["currency"].Const; got != "TRY" {
		t.Errorf("currency.const = %v, want TRY", got)
	}
	if got := tp.Fields["status"].OneOf; len(got) != 2 {
		t.Errorf("status.oneof = %v, want 2 values", got)
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("testdata/nope.yaml"); err == nil {
		t.Error("expected error for missing file")
	}
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `go test ./internal/config/`
Expected: FAIL — `undefined: Load`.

- [ ] **Step 4: Write `internal/config/config.go`**

```go
// Package config defines the seed.yaml schema and loads it. It is the single
// source of truth for a seeding run.
package config

import (
	"fmt"
	"os"

	"github.com/goccy/go-yaml"
)

type Config struct {
	Broker   Broker  `yaml:"broker"`
	Registry Registry `yaml:"registry"`
	Topics   []Topic `yaml:"topics"`
}

type Broker struct {
	Brokers []string `yaml:"brokers"`
}

type Registry struct {
	URL string `yaml:"url"`
}

type Topic struct {
	Name       string                `yaml:"name"`
	Format     string                `yaml:"format"`
	Schema     string                `yaml:"schema"`
	Create     bool                  `yaml:"create"`
	Partitions int                   `yaml:"partitions"`
	Count      int                   `yaml:"count"` // 0 = infinite stream
	Rate       string                `yaml:"rate"`  // "<n>/s|m|h", empty = unthrottled
	Key        string                `yaml:"key"`   // template, e.g. "{{ .customerId }}"
	Fields     map[string]FieldRule  `yaml:"fields"`
}

// FieldRule overrides the generator's inferred strategy for one field.
type FieldRule struct {
	Faker string    `yaml:"faker"` // gofakeit strategy name, e.g. "email", "price"
	OneOf []string  `yaml:"oneof"` // pick uniformly from these values
	Const string    `yaml:"const"` // fixed value
	Min   *float64  `yaml:"min"`
	Max   *float64  `yaml:"max"`
	Count *CountRange `yaml:"count"` // array length / nested count
}

type CountRange struct {
	Min int `yaml:"min"`
	Max int `yaml:"max"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	return &cfg, nil
}
```

- [ ] **Step 5: Run test to verify it passes**

Run: `go test ./internal/config/`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/config/
git commit -m "feat: seed.yaml config types and loader"
```

---

## Task 6: Basic generator (IR → map, type-based)

This is the first generator pass: produce a value for each field by `Kind` only, using a deterministic gofakeit seed. Inference and overrides come in M2 (Tasks 9–11).

**Files:**
- Create: `internal/generator/generate.go`
- Test: `internal/generator/generate_test.go`

- [ ] **Step 1: Write the failing test**

`internal/generator/generate_test.go`:
```go
package generator

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func objIR() *schema.IR {
	return &schema.IR{Root: &schema.Field{
		Kind: schema.KindObject,
		Children: []*schema.Field{
			{Name: "id", Kind: schema.KindInt},
			{Name: "name", Kind: schema.KindString},
			{Name: "active", Kind: schema.KindBool},
			{Name: "tags", Kind: schema.KindArray, Element: &schema.Field{Kind: schema.KindString}},
		},
	}}
}

func TestGenerateProducesAllFields(t *testing.T) {
	g := New(42)
	v, err := g.Generate(objIR(), nil)
	if err != nil {
		t.Fatalf("Generate error: %v", err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("expected map, got %T", v)
	}
	for _, key := range []string{"id", "name", "active", "tags"} {
		if _, present := m[key]; !present {
			t.Errorf("missing field %q", key)
		}
	}
	if _, ok := m["id"].(int64); !ok {
		t.Errorf("id type = %T, want int64", m["id"])
	}
	if _, ok := m["tags"].([]any); !ok {
		t.Errorf("tags type = %T, want []any", m["tags"])
	}
}

func TestGenerateDeterministic(t *testing.T) {
	a, _ := New(7).Generate(objIR(), nil)
	b, _ := New(7).Generate(objIR(), nil)
	if a.(map[string]any)["name"] != b.(map[string]any)["name"] {
		t.Error("same seed should produce identical values")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/generator/`
Expected: FAIL — `undefined: New`.

- [ ] **Step 3: Write `internal/generator/generate.go`**

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/generator/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/generator/
git commit -m "feat: type-based generator with deterministic seed"
```

---

## Task 7: Encoder interface + JSON encoder, Sink interface + Kafka sink

**Files:**
- Create: `internal/encoders/encoder.go`
- Create: `internal/encoders/jsonenc/jsonenc.go`
- Test: `internal/encoders/jsonenc/jsonenc_test.go`
- Create: `internal/sink/sink.go`
- Create: `internal/sink/kafka/kafka.go`

The Kafka sink talks to a real broker, so it has no unit test here; it is covered by the integration test (Task 30). The JSON encoder is unit-tested.

- [ ] **Step 1: Write the failing test for the JSON encoder**

`internal/encoders/jsonenc/jsonenc_test.go`:
```go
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/encoders/jsonenc/`
Expected: FAIL — `undefined: Encoder`.

- [ ] **Step 3: Write `internal/encoders/encoder.go`**

```go
// Package encoders defines how a generated value is serialized to the wire.
package encoders

import "github.com/harundurmus/kseed/internal/schema"

// Encoder serializes a generated value. ir and schemaID are used by
// schema-registry formats (Avro/Protobuf); JSON ignores them.
type Encoder interface {
	Encode(value any, ir *schema.IR, schemaID int) ([]byte, error)
}
```

- [ ] **Step 4: Write `internal/encoders/jsonenc/jsonenc.go`**

```go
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
```

- [ ] **Step 5: Write `internal/sink/sink.go`**

```go
// Package sink abstracts the destination a message is produced to. Adding a new
// protocol (RabbitMQ, MQTT) means implementing this interface.
package sink

import "context"

type Sink interface {
	// EnsureTopic creates the topic with the given partitions if it does not exist.
	EnsureTopic(ctx context.Context, topic string, partitions int) error
	// Produce sends one record. key may be nil.
	Produce(ctx context.Context, topic string, key, value []byte) error
	// Flush blocks until buffered records are sent.
	Flush(ctx context.Context) error
	// Close releases resources.
	Close()
}
```

- [ ] **Step 6: Write `internal/sink/kafka/kafka.go`**

```go
// Package kafka implements sink.Sink over franz-go.
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Sink struct {
	client *kgo.Client
	admin  *kadm.Client
}

// New connects to the given brokers.
func New(brokers []string) (*Sink, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, fmt.Errorf("connect to brokers %v: %w", brokers, err)
	}
	return &Sink{client: cl, admin: kadm.NewClient(cl)}, nil
}

func (s *Sink) EnsureTopic(ctx context.Context, topic string, partitions int) error {
	if partitions <= 0 {
		partitions = 1
	}
	_, err := s.admin.CreateTopic(ctx, int32(partitions), -1, nil, topic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	return nil
}

func (s *Sink) Produce(ctx context.Context, topic string, key, value []byte) error {
	rec := &kgo.Record{Topic: topic, Key: key, Value: value}
	return s.client.ProduceSync(ctx, rec).FirstErr()
}

func (s *Sink) Flush(ctx context.Context) error { return s.client.Flush(ctx) }

func (s *Sink) Close() { s.client.Close() }
```

- [ ] **Step 7: Run tests + build**

Run: `go test ./internal/encoders/... && go build ./...`
Expected: PASS and clean build.

- [ ] **Step 8: Commit**

```bash
git add internal/encoders/ internal/sink/
git commit -m "feat: encoder + JSON encoder, sink interface + kafka sink"
```

---

## Task 8: Runner + `seed` command (M1 end-to-end)

**Files:**
- Create: `internal/runner/runner.go`
- Test: `internal/runner/runner_test.go`
- Create: `internal/cli/seed.go`
- Modify: `cmd/kseed/main.go`

The runner orchestrates one topic: parse schema → generate N values → encode → produce. It depends on the `sink.Sink` interface, so the test uses an in-memory fake sink (no broker needed).

- [ ] **Step 1: Write the failing test with a fake sink**

`internal/runner/runner_test.go`:
```go
package runner

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/harundurmus/kseed/internal/config"
)

type fakeSink struct {
	mu      sync.Mutex
	records [][]byte
	topics  []string
}

func (f *fakeSink) EnsureTopic(_ context.Context, t string, _ int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics = append(f.topics, t)
	return nil
}
func (f *fakeSink) Produce(_ context.Context, _ string, _, v []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, v)
	return nil
}
func (f *fakeSink) Flush(context.Context) error { return nil }
func (f *fakeSink) Close()                       {}

func TestRunTopicProducesCount(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "order.json")
	if err := os.WriteFile(schemaPath, []byte(`{"id":1,"name":"x"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	topic := config.Topic{
		Name: "orders", Format: "json", Schema: schemaPath,
		Create: true, Partitions: 1, Count: 5,
	}
	fs := &fakeSink{}
	r := New(fs, nil, 1)
	res, err := r.RunTopic(context.Background(), topic)
	if err != nil {
		t.Fatalf("RunTopic error: %v", err)
	}
	if res.Produced != 5 {
		t.Errorf("produced = %d, want 5", res.Produced)
	}
	if len(fs.records) != 5 {
		t.Errorf("sink got %d records, want 5", len(fs.records))
	}
	if len(fs.topics) != 1 || fs.topics[0] != "orders" {
		t.Errorf("EnsureTopic not called correctly: %v", fs.topics)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/runner/`
Expected: FAIL — `undefined: New`.

- [ ] **Step 3: Write `internal/runner/runner.go`**

```go
// Package runner orchestrates a seeding run: schema -> generate -> encode -> produce.
package runner

import (
	"context"
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/encoders"
	"github.com/harundurmus/kseed/internal/encoders/jsonenc"
	"github.com/harundurmus/kseed/internal/generator"
	"github.com/harundurmus/kseed/internal/schema"
	"github.com/harundurmus/kseed/internal/sink"

	// register parsers via init()
	_ "github.com/harundurmus/kseed/internal/parsers/jsonsample"
)

type Runner struct {
	sink sink.Sink
	reg  Registry // nil-able; used by avro/protobuf in M6 (Task 24)
	seed uint64
}

// Registry is the subset of the schema-registry client the runner needs.
// Defined as an interface so M1 can pass nil and tests stay broker-free.
type Registry interface {
	Register(ctx context.Context, subject string, schemaText string) (int, error)
}

type Result struct {
	Topic    string
	Produced int
	Errors   int
}

func New(s sink.Sink, reg Registry, seed uint64) *Runner {
	return &Runner{sink: s, reg: reg, seed: seed}
}

func encoderFor(format string) (encoders.Encoder, error) {
	switch format {
	case "json", "json-schema":
		return jsonenc.Encoder{}, nil
	default:
		return nil, fmt.Errorf("no encoder for format %q (added in a later milestone)", format)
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
	enc, err := encoderFor(t.Format)
	if err != nil {
		return res, err
	}

	if t.Create {
		if err := r.sink.EnsureTopic(ctx, t.Name, t.Partitions); err != nil {
			return res, err
		}
	}

	gen := generator.New(r.seed)
	for i := 0; i < t.Count; i++ {
		if err := ctx.Err(); err != nil {
			break
		}
		val, err := gen.Generate(ir, t.Fields)
		if err != nil {
			return res, fmt.Errorf("generate for topic %s: %w", t.Name, err)
		}
		bytes, err := enc.Encode(val, ir, 0)
		if err != nil {
			return res, fmt.Errorf("encode for topic %s: %w", t.Name, err)
		}
		if err := r.sink.Produce(ctx, t.Name, nil, bytes); err != nil {
			return res, fmt.Errorf("produce to topic %s: %w", t.Name, err)
		}
		res.Produced++
	}
	return res, r.sink.Flush(ctx)
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/runner/`
Expected: PASS.

- [ ] **Step 5: Write `internal/cli/seed.go`**

```go
package cli

import (
	"context"
	"fmt"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/runner"
	"github.com/harundurmus/kseed/internal/sink/kafka"
	"github.com/spf13/cobra"
)

func SeedCommand() *cobra.Command {
	var seed uint64
	cmd := &cobra.Command{
		Use:   "seed <file>",
		Short: "Generate fake data from seed.yaml and produce it to Kafka",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			s, err := kafka.New(cfg.Broker.Brokers)
			if err != nil {
				return err
			}
			defer s.Close()

			r := runner.New(s, nil, seed)
			ctx := context.Background()
			for _, t := range cfg.Topics {
				res, err := r.RunTopic(ctx, t)
				if err != nil {
					return err
				}
				fmt.Printf("✓ %s: %d/%d produced\n", res.Topic, res.Produced, t.Count)
			}
			return nil
		},
	}
	cmd.Flags().Uint64Var(&seed, "seed", 1, "deterministic generation seed")
	return cmd
}
```

- [ ] **Step 6: Wire the command in `cmd/kseed/main.go`**

Replace the body of `main()` so the root has the seed command:
```go
package main

import (
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/cli"
	"github.com/spf13/cobra"
)

func main() {
	root := &cobra.Command{
		Use:   "kseed",
		Short: "Schema-aware fake data seeder for Kafka",
	}
	root.AddCommand(cli.SeedCommand())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

- [ ] **Step 7: Build and verify the command is wired**

Run: `go build ./... && go run ./cmd/kseed seed --help`
Expected: prints the seed command help including the `--seed` flag.

- [ ] **Step 8: Commit (M1 complete)**

```bash
git add internal/runner/ internal/cli/ cmd/kseed/main.go
git commit -m "feat: runner + seed command — end-to-end JSON seeding (M1)"
```

---

## Task 9: Inference engine (field name/format → strategy)

**Files:**
- Create: `internal/generator/infer.go`
- Test: `internal/generator/infer_test.go`

Inference maps a field's name and/or IR `Format` hint to a gofakeit strategy. This is the "wow" factor: `email`→a real email, `price`→money, `createdAt`→a date.

- [ ] **Step 1: Write the failing test**

`internal/generator/infer_test.go`:
```go
package generator

import (
	"net/mail"
	"testing"

	"github.com/google/uuid" // add via: go get github.com/google/uuid
)

func TestInferEmail(t *testing.T) {
	g := New(1)
	v := g.inferred("email", "")
	if _, err := mail.ParseAddress(v.(string)); err != nil {
		t.Errorf("email field produced %q, not a valid address: %v", v, err)
	}
}

func TestInferUUID(t *testing.T) {
	g := New(1)
	v := g.inferred("userId", "uuid")
	if _, err := uuid.Parse(v.(string)); err != nil {
		t.Errorf("uuid field produced %q, not a valid uuid", v)
	}
}

func TestInferUnknownReturnsNil(t *testing.T) {
	g := New(1)
	if v := g.inferred("totallyrandomfield", ""); v != nil {
		t.Errorf("unknown field should return nil, got %v", v)
	}
}
```

Run `go get github.com/google/uuid` before running the test.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/generator/ -run TestInfer`
Expected: FAIL — `g.inferred undefined`.

- [ ] **Step 3: Write `internal/generator/infer.go`**

```go
package generator

import "strings"

// inferred returns a value chosen from the field name and optional format hint,
// or nil if no rule matches (caller falls back to type-based generation).
func (g *Generator) inferred(name, format string) any {
	n := strings.ToLower(name)
	switch {
	case format == "uuid" || strings.HasSuffix(n, "id") && (strings.Contains(n, "uuid") || strings.Contains(n, "guid")):
		return g.faker.UUID()
	case format == "email" || strings.Contains(n, "email"):
		return g.faker.Email()
	case format == "date-time" || format == "date" || strings.HasSuffix(n, "at") || strings.Contains(n, "date") || strings.Contains(n, "time"):
		return g.faker.Date().Format("2006-01-02T15:04:05Z07:00")
	case strings.Contains(n, "price") || strings.Contains(n, "amount") || strings.Contains(n, "cost"):
		return g.faker.Price(1, 10000)
	case strings.Contains(n, "firstname"):
		return g.faker.FirstName()
	case strings.Contains(n, "lastname"):
		return g.faker.LastName()
	case n == "name" || strings.HasSuffix(n, "name"):
		return g.faker.Name()
	case strings.Contains(n, "phone"):
		return g.faker.Phone()
	case strings.Contains(n, "country"):
		return g.faker.Country()
	case strings.Contains(n, "city"):
		return g.faker.City()
	case strings.Contains(n, "url") || strings.Contains(n, "uri"):
		return g.faker.URL()
	default:
		return nil
	}
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/generator/ -run TestInfer`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/generator/infer.go internal/generator/infer_test.go go.mod go.sum
git commit -m "feat: field-name/format inference for realistic values"
```

---

## Task 10: Wire inference into generation (string fields)

**Files:**
- Modify: `internal/generator/generate.go`
- Test: `internal/generator/generate_test.go`

- [ ] **Step 1: Add a failing test**

Append to `internal/generator/generate_test.go`:
```go
func TestGenerateUsesInferenceForEmail(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{
		Kind:     schema.KindObject,
		Children: []*schema.Field{{Name: "email", Kind: schema.KindString}},
	}}
	v, _ := New(3).Generate(ir, nil)
	got := v.(map[string]any)["email"].(string)
	if !strings.Contains(got, "@") {
		t.Errorf("email field = %q, expected an address with @", got)
	}
}
```
Add `"strings"` to the test's imports.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/generator/ -run TestGenerateUsesInference`
Expected: FAIL — value is a plain word, has no `@`.

- [ ] **Step 3: Modify the string case in `value()`**

In `internal/generator/generate.go`, change the `KindString` case from:
```go
	case schema.KindString:
		return g.faker.Word(), nil
```
to:
```go
	case schema.KindString:
		if v := g.inferred(f.Name, f.Format); v != nil {
			return v, nil
		}
		return g.faker.Word(), nil
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/generator/`
Expected: PASS (all generator tests).

- [ ] **Step 5: Commit**

```bash
git add internal/generator/generate.go internal/generator/generate_test.go
git commit -m "feat: use inference for string field generation"
```

---

## Task 11: Apply per-field overrides (const, oneof, faker, min/max)

**Files:**
- Modify: `internal/generator/generate.go`
- Test: `internal/generator/generate_test.go`

Overrides take precedence over inference and type defaults. They apply to top-level fields (keyed by name in `Generate`).

- [ ] **Step 1: Add failing tests**

Append to `internal/generator/generate_test.go`:
```go
func TestOverrideConst(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "currency", Kind: schema.KindString}}}}
	ov := map[string]config.FieldRule{"currency": {Const: "TRY"}}
	v, _ := New(1).Generate(ir, ov)
	if v.(map[string]any)["currency"] != "TRY" {
		t.Errorf("const override not applied: %v", v)
	}
}

func TestOverrideOneOf(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "status", Kind: schema.KindString}}}}
	ov := map[string]config.FieldRule{"status": {OneOf: []string{"NEW", "PAID"}}}
	v, _ := New(1).Generate(ir, ov)
	got := v.(map[string]any)["status"]
	if got != "NEW" && got != "PAID" {
		t.Errorf("oneof override produced %v, not in set", got)
	}
}

func TestOverrideMinMaxInt(t *testing.T) {
	ir := &schema.IR{Root: &schema.Field{Kind: schema.KindObject,
		Children: []*schema.Field{{Name: "qty", Kind: schema.KindInt}}}}
	min, max := 5.0, 10.0
	ov := map[string]config.FieldRule{"qty": {Min: &min, Max: &max}}
	v, _ := New(1).Generate(ir, ov)
	got := v.(map[string]any)["qty"].(int64)
	if got < 5 || got > 10 {
		t.Errorf("qty = %d, want in [5,10]", got)
	}
}
```
Add `"github.com/harundurmus/kseed/internal/config"` to the test imports.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/generator/ -run TestOverride`
Expected: FAIL — overrides are ignored.

- [ ] **Step 3: Modify `generate.go` to apply overrides**

Change `Generate` and `value` so a per-field rule is threaded to the top-level fields. Replace the `KindObject` branch and add a rule-applying helper:

```go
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
		if v, err := g.faker.Generate("{" + r.Faker + "}"); err == nil {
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
```
Delete the now-unused old `value` method.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/generator/`
Expected: PASS (all generator tests including earlier ones).

- [ ] **Step 5: Commit**

```bash
git add internal/generator/generate.go internal/generator/generate_test.go
git commit -m "feat: per-field overrides (const, oneof, faker, min/max)"
```

---

## Task 12: Message key templating

**Files:**
- Create: `internal/runner/keytemplate.go`
- Modify: `internal/runner/runner.go`
- Test: `internal/runner/keytemplate_test.go`

`key: "{{ .customerId }}"` renders the message key from the generated value using Go's text/template.

- [ ] **Step 1: Write the failing test**

`internal/runner/keytemplate_test.go`:
```go
package runner

import "testing"

func TestRenderKey(t *testing.T) {
	kt, err := newKeyTemplate("{{ .customerId }}")
	if err != nil {
		t.Fatal(err)
	}
	got, err := kt.render(map[string]any{"customerId": "C-42"})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "C-42" {
		t.Errorf("key = %q, want C-42", got)
	}
}

func TestRenderKeyEmptyTemplateReturnsNil(t *testing.T) {
	kt, err := newKeyTemplate("")
	if err != nil {
		t.Fatal(err)
	}
	got, err := kt.render(map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Errorf("empty template should yield nil key, got %q", got)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/runner/ -run TestRenderKey`
Expected: FAIL — `undefined: newKeyTemplate`.

- [ ] **Step 3: Write `internal/runner/keytemplate.go`**

```go
package runner

import (
	"bytes"
	"text/template"
)

type keyTemplate struct {
	tmpl *template.Template // nil when the key spec is empty
}

func newKeyTemplate(spec string) (keyTemplate, error) {
	if spec == "" {
		return keyTemplate{}, nil
	}
	t, err := template.New("key").Parse(spec)
	if err != nil {
		return keyTemplate{}, err
	}
	return keyTemplate{tmpl: t}, nil
}

func (k keyTemplate) render(value any) ([]byte, error) {
	if k.tmpl == nil {
		return nil, nil
	}
	var buf bytes.Buffer
	if err := k.tmpl.Execute(&buf, value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/runner/ -run TestRenderKey`
Expected: PASS.

- [ ] **Step 5: Use the key template in `RunTopic`**

In `internal/runner/runner.go`, after `gen := generator.New(r.seed)` add:
```go
	kt, err := newKeyTemplate(t.Key)
	if err != nil {
		return res, fmt.Errorf("topic %s key template: %w", t.Name, err)
	}
```
Then in the loop replace:
```go
		if err := r.sink.Produce(ctx, t.Name, nil, bytes); err != nil {
```
with:
```go
		key, err := kt.render(val)
		if err != nil {
			return res, fmt.Errorf("render key for topic %s: %w", t.Name, err)
		}
		if err := r.sink.Produce(ctx, t.Name, key, bytes); err != nil {
```

- [ ] **Step 6: Run runner tests**

Run: `go test ./internal/runner/`
Expected: PASS.

- [ ] **Step 7: Commit (M2 complete)**

```bash
git add internal/runner/
git commit -m "feat: message key templating (M2 complete)"
```

---

## Task 13: Rate limiting (token bucket)

**Files:**
- Create: `internal/runner/rate.go`
- Test: `internal/runner/rate_test.go`
- Modify: `internal/runner/runner.go`

`rate: "50/s"` throttles production. Use `golang.org/x/time/rate`.

- [ ] **Step 1: Add the dependency and write the failing test**

Run: `go get golang.org/x/time/rate`

`internal/runner/rate_test.go`:
```go
package runner

import "testing"

func TestParseRate(t *testing.T) {
	cases := map[string]float64{"50/s": 50, "120/m": 2, "3600/h": 1}
	for in, wantPerSec := range cases {
		lim, err := parseRate(in)
		if err != nil {
			t.Fatalf("parseRate(%q) error: %v", in, err)
		}
		if lim == nil {
			t.Fatalf("parseRate(%q) returned nil limiter", in)
		}
		if float64(lim.Limit())-wantPerSec > 0.001 {
			t.Errorf("parseRate(%q) = %v/s, want %v/s", in, lim.Limit(), wantPerSec)
		}
	}
}

func TestParseRateEmptyReturnsNil(t *testing.T) {
	lim, err := parseRate("")
	if err != nil {
		t.Fatal(err)
	}
	if lim != nil {
		t.Error("empty rate should return nil limiter (unthrottled)")
	}
}

func TestParseRateInvalid(t *testing.T) {
	if _, err := parseRate("fast"); err == nil {
		t.Error("expected error for invalid rate")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/runner/ -run TestParseRate`
Expected: FAIL — `undefined: parseRate`.

- [ ] **Step 3: Write `internal/runner/rate.go`**

```go
package runner

import (
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/time/rate"
)

// parseRate parses "<n>/s|m|h" into a limiter. Empty spec returns (nil, nil)
// meaning unthrottled.
func parseRate(spec string) (*rate.Limiter, error) {
	if spec == "" {
		return nil, nil
	}
	parts := strings.SplitN(spec, "/", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("rate %q: expected \"<n>/s|m|h\"", spec)
	}
	n, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || n <= 0 {
		return nil, fmt.Errorf("rate %q: numerator must be a positive integer", spec)
	}
	var perSec float64
	switch strings.TrimSpace(parts[1]) {
	case "s":
		perSec = float64(n)
	case "m":
		perSec = float64(n) / 60
	case "h":
		perSec = float64(n) / 3600
	default:
		return nil, fmt.Errorf("rate %q: unit must be s, m, or h", spec)
	}
	return rate.NewLimiter(rate.Limit(perSec), 1), nil
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/runner/ -run TestParseRate`
Expected: PASS.

- [ ] **Step 5: Apply the limiter in `RunTopic`**

In `internal/runner/runner.go`, after the key template setup add:
```go
	limiter, err := parseRate(t.Rate)
	if err != nil {
		return res, err
	}
```
Inside the loop, as the first statement after the `ctx.Err()` check, add:
```go
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				break
			}
		}
```

- [ ] **Step 6: Run runner tests + build**

Run: `go test ./internal/runner/ && go build ./...`
Expected: PASS, clean build.

- [ ] **Step 7: Commit**

```bash
git add internal/runner/ go.mod go.sum
git commit -m "feat: token-bucket rate limiting"
```

---

## Task 14: Infinite stream (count == 0) + context cancellation

**Files:**
- Modify: `internal/runner/runner.go`
- Test: `internal/runner/runner_test.go`

`count: 0` streams until the context is cancelled (Ctrl-C wiring comes in Task 16).

- [ ] **Step 1: Add a failing test**

Append to `internal/runner/runner_test.go`:
```go
func TestRunTopicInfiniteStopsOnCancel(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "e.json")
	if err := os.WriteFile(schemaPath, []byte(`{"id":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	topic := config.Topic{Name: "ev", Format: "json", Schema: schemaPath, Count: 0}
	fs := &fakeSink{}
	ctx, cancel := context.WithCancel(context.Background())
	// cancel after a handful of records
	go func() {
		for {
			fs.mu.Lock()
			n := len(fs.records)
			fs.mu.Unlock()
			if n >= 3 {
				cancel()
				return
			}
		}
	}()
	r := New(fs, nil, 1)
	res, err := r.RunTopic(ctx, topic)
	if err != nil {
		t.Fatalf("RunTopic error: %v", err)
	}
	if res.Produced < 3 {
		t.Errorf("produced = %d, expected at least 3 before cancel", res.Produced)
	}
}
```

- [ ] **Step 2: Run test to verify it fails or hangs**

Run: `go test ./internal/runner/ -run TestRunTopicInfinite -timeout 10s`
Expected: FAIL/timeout — current loop uses `i < t.Count`, so `Count==0` produces nothing (0 records, the goroutine never reaches 3 → cancel never called → the test goroutine spins but RunTopic returns immediately with 0). Confirms the loop needs an infinite mode.

- [ ] **Step 3: Modify the loop condition in `RunTopic`**

Replace:
```go
	for i := 0; i < t.Count; i++ {
		if err := ctx.Err(); err != nil {
			break
		}
```
with:
```go
	infinite := t.Count == 0
	for i := 0; infinite || i < t.Count; i++ {
		if err := ctx.Err(); err != nil {
			break
		}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/runner/ -run TestRunTopicInfinite -timeout 10s`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/runner/runner.go internal/runner/runner_test.go
git commit -m "feat: infinite stream mode (count==0) with context cancellation"
```

---

## Task 15: Per-topic concurrency + run summary

**Files:**
- Create: `internal/runner/run.go`
- Test: `internal/runner/run_test.go`

`RunAll` runs every topic in its own goroutine and aggregates results.

- [ ] **Step 1: Write the failing test**

`internal/runner/run_test.go`:
```go
package runner

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/harundurmus/kseed/internal/config"
)

func TestRunAllConcurrent(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "s.json")
	if err := os.WriteFile(p, []byte(`{"id":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	topics := []config.Topic{
		{Name: "a", Format: "json", Schema: p, Count: 4},
		{Name: "b", Format: "json", Schema: p, Count: 6},
	}
	fs := &fakeSink{}
	r := New(fs, nil, 1)
	results := r.RunAll(context.Background(), topics)
	if len(results) != 2 {
		t.Fatalf("got %d results, want 2", len(results))
	}
	total := 0
	for _, res := range results {
		total += res.Produced
	}
	if total != 10 {
		t.Errorf("total produced = %d, want 10", total)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/runner/ -run TestRunAll`
Expected: FAIL — `r.RunAll undefined`.

- [ ] **Step 3: Write `internal/runner/run.go`**

```go
package runner

import (
	"context"
	"sync"

	"github.com/harundurmus/kseed/internal/config"
)

// RunAll runs every topic in its own goroutine and returns one Result each
// (order matches the input topics). A topic error is recorded in its Result
// rather than aborting the others.
func (r *Runner) RunAll(ctx context.Context, topics []config.Topic) []Result {
	results := make([]Result, len(topics))
	var wg sync.WaitGroup
	for i, t := range topics {
		wg.Add(1)
		go func(i int, t config.Topic) {
			defer wg.Done()
			res, err := r.RunTopic(ctx, t)
			if err != nil {
				res.Errors++
				res.lastErr = err
			}
			results[i] = res
		}(i, t)
	}
	wg.Wait()
	return results
}
```

Add a `lastErr` field to `Result` in `runner.go`:
```go
type Result struct {
	Topic    string
	Produced int
	Errors   int
	lastErr  error
}

// Err returns the terminal error for this topic, if any.
func (r Result) Err() error { return r.lastErr }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/runner/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/runner/run.go internal/runner/run_test.go internal/runner/runner.go
git commit -m "feat: per-topic concurrency with aggregated results"
```

---

## Task 16: Graceful shutdown + wire RunAll into seed command

**Files:**
- Modify: `internal/cli/seed.go`

- [ ] **Step 1: Replace the seed command body to use RunAll + signal handling**

In `internal/cli/seed.go`, replace the `RunE` body:
```go
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			s, err := kafka.New(cfg.Broker.Brokers)
			if err != nil {
				return err
			}
			defer s.Close()

			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			defer stop()

			r := runner.New(s, nil, seed)
			results := r.RunAll(ctx, cfg.Topics)

			failed := false
			for i, res := range results {
				if res.Err() != nil {
					failed = true
					fmt.Fprintf(os.Stderr, "✗ %s: %v\n", res.Topic, res.Err())
					continue
				}
				fmt.Printf("✓ %s: %d/%d produced\n", res.Topic, res.Produced, cfg.Topics[i].Count)
			}
			if failed {
				return fmt.Errorf("one or more topics failed")
			}
			return nil
		},
```
Add imports `"os"` and `"os/signal"` to the file's import block.

- [ ] **Step 2: Build and smoke-test help**

Run: `go build ./... && go vet ./...`
Expected: clean build and vet.

- [ ] **Step 3: Commit (M3 complete)**

```bash
git add internal/cli/seed.go
git commit -m "feat: graceful shutdown + concurrent run wired into seed (M3)"
```

---

## Task 17: Config validation (collect all errors)

**Files:**
- Create: `internal/config/validate.go`
- Test: `internal/config/validate_test.go`

- [ ] **Step 1: Write the failing test**

`internal/config/validate_test.go`:
```go
package config

import (
	"strings"
	"testing"
)

func TestValidateCollectsAllErrors(t *testing.T) {
	cfg := &Config{
		// no brokers
		Topics: []Topic{
			{Name: "", Format: "json", Schema: "x.json"},      // missing name
			{Name: "a", Format: "bogus", Schema: "x.json"},    // bad format
			{Name: "b", Format: "avro", Schema: "x.avsc"},     // avro without registry
		},
	}
	errs := cfg.Validate()
	if len(errs) < 4 {
		t.Fatalf("expected at least 4 errors, got %d: %v", len(errs), errs)
	}
	joined := strings.Join(errsToStrings(errs), "\n")
	for _, want := range []string{"brokers", "name", "format", "registry"} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected an error mentioning %q; got:\n%s", want, joined)
		}
	}
}

func errsToStrings(errs []error) []string {
	out := make([]string, len(errs))
	for i, e := range errs {
		out[i] = e.Error()
	}
	return out
}

func TestValidateValidConfigNoErrors(t *testing.T) {
	min := 1.0
	cfg := &Config{
		Broker: Broker{Brokers: []string{"localhost:9092"}},
		Topics: []Topic{{Name: "a", Format: "json", Schema: "x.json", Rate: "10/s", Fields: map[string]FieldRule{"q": {Min: &min}}}},
	}
	if errs := cfg.Validate(); len(errs) != 0 {
		t.Errorf("expected no errors, got %v", errs)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/config/ -run TestValidate`
Expected: FAIL — `cfg.Validate undefined`.

- [ ] **Step 3: Write `internal/config/validate.go`**

```go
package config

import "fmt"

var knownFormats = map[string]bool{
	"json": true, "json-schema": true, "avro": true, "protobuf": true,
}

// Validate returns all configuration errors at once (not just the first), so a
// user fixes everything in one pass. It does not touch the network.
func (c *Config) Validate() []error {
	var errs []error
	if len(c.Broker.Brokers) == 0 {
		errs = append(errs, fmt.Errorf("broker.brokers: at least one broker address is required"))
	}
	if len(c.Topics) == 0 {
		errs = append(errs, fmt.Errorf("topics: at least one topic is required"))
	}
	for i, t := range c.Topics {
		prefix := fmt.Sprintf("topics[%d]", i)
		if t.Name == "" {
			errs = append(errs, fmt.Errorf("%s.name: required", prefix))
		}
		if !knownFormats[t.Format] {
			errs = append(errs, fmt.Errorf("%s.format: %q is not a known format (json, json-schema, avro, protobuf)", prefix, t.Format))
		}
		if t.Schema == "" {
			errs = append(errs, fmt.Errorf("%s.schema: schema file path is required", prefix))
		}
		if (t.Format == "avro" || t.Format == "protobuf") && c.Registry.URL == "" {
			errs = append(errs, fmt.Errorf("%s: format %q requires registry.url to be set", prefix, t.Format))
		}
		if t.Count < 0 {
			errs = append(errs, fmt.Errorf("%s.count: must be >= 0 (0 means infinite)", prefix))
		}
	}
	return errs
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/config/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/config/validate.go internal/config/validate_test.go
git commit -m "feat: config validation that collects all errors"
```

---

## Task 18: `validate` command + rate pre-check + schema-file existence

**Files:**
- Create: `internal/cli/validate.go`
- Modify: `cmd/kseed/main.go`

`validate` runs `Config.Validate`, checks each schema file exists and parses, and validates each rate string — all without touching the broker.

- [ ] **Step 1: Write `internal/cli/validate.go`**

```go
package cli

import (
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/schema"
	"github.com/spf13/cobra"

	_ "github.com/harundurmus/kseed/internal/parsers/jsonsample"
)

func ValidateCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "validate <file>",
		Short: "Validate seed.yaml and schemas without producing to the broker",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			var problems []error
			problems = append(problems, cfg.Validate()...)

			for i, t := range cfg.Topics {
				if t.Schema != "" {
					raw, err := os.ReadFile(t.Schema)
					if err != nil {
						problems = append(problems, fmt.Errorf("topics[%d].schema: %v", i, err))
					} else if p, ok := schema.ParserFor(t.Format); ok {
						if _, err := p.Parse(raw); err != nil {
							problems = append(problems, fmt.Errorf("topics[%d] schema parse: %v", i, err))
						}
					}
				}
			}

			if len(problems) > 0 {
				for _, p := range problems {
					fmt.Fprintf(os.Stderr, "✗ %s\n", p)
				}
				return fmt.Errorf("%d problem(s) found", len(problems))
			}
			fmt.Println("✓ config valid")
			return nil
		},
	}
}
```

- [ ] **Step 2: Register the command**

In `cmd/kseed/main.go`, after `root.AddCommand(cli.SeedCommand())` add:
```go
	root.AddCommand(cli.ValidateCommand())
```

- [ ] **Step 3: Build and run against the test fixture**

Run:
```bash
go build ./... && go run ./cmd/kseed validate internal/config/testdata/valid.yaml
```
Expected: prints `✗ topics[0].schema: ...` (the fixture references `./order.json` which does not exist) and exits non-zero — confirming schema-existence checking works. (Create a sibling `order.json` to see the success path.)

- [ ] **Step 4: Commit**

```bash
git add internal/cli/validate.go cmd/kseed/main.go
git commit -m "feat: validate command (broker-free config + schema check)"
```

---

## Task 19: `--dry-run` for seed + exit codes + `--max-errors`

**Files:**
- Modify: `internal/cli/seed.go`
- Modify: `internal/runner/runner.go`
- Modify: `cmd/kseed/main.go`

`--dry-run` prints generated messages to stdout instead of producing. Exit codes: 0 success, 1 config/setup error, 2 runtime partial/total failure. `--max-errors` bounds per-message tolerance (default 0 = stop on first).

- [ ] **Step 1: Add `MaxErrors` + dry-run support to the runner**

In `internal/runner/runner.go`, add a field and option to `Runner`:
```go
type Runner struct {
	sink      sink.Sink
	reg       Registry
	seed      uint64
	maxErrors int
	dryRun    bool
	out       io.Writer // dry-run destination; defaults to os.Stdout
}

func New(s sink.Sink, reg Registry, seed uint64) *Runner {
	return &Runner{sink: s, reg: reg, seed: seed, out: os.Stdout}
}

func (r *Runner) WithMaxErrors(n int) *Runner { r.maxErrors = n; return r }
func (r *Runner) WithDryRun(v bool) *Runner   { r.dryRun = v; return r }
```
Add `"io"` and `"os"` to the import block.

In the produce section of the loop, replace:
```go
		if err := r.sink.Produce(ctx, t.Name, key, bytes); err != nil {
			return res, fmt.Errorf("produce to topic %s: %w", t.Name, err)
		}
		res.Produced++
```
with:
```go
		if r.dryRun {
			fmt.Fprintf(r.out, "%s\t%s\t%s\n", t.Name, key, bytes)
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
```

- [ ] **Step 2: Add a dry-run test using a bytes.Buffer**

Append to `internal/runner/runner_test.go`:
```go
func TestDryRunDoesNotProduce(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "s.json")
	if err := os.WriteFile(p, []byte(`{"id":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	fs := &fakeSink{}
	var buf bytes.Buffer
	r := New(fs, nil, 1).WithDryRun(true)
	r.out = &buf
	res, err := r.RunTopic(context.Background(), config.Topic{Name: "t", Format: "json", Schema: p, Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	if res.Produced != 3 {
		t.Errorf("produced(dry) = %d, want 3", res.Produced)
	}
	if len(fs.records) != 0 {
		t.Errorf("dry-run produced %d records to sink, want 0", len(fs.records))
	}
	if buf.Len() == 0 {
		t.Error("dry-run wrote nothing to output")
	}
}
```
Add `"bytes"` to the test imports.

- [ ] **Step 3: Run runner tests**

Run: `go test ./internal/runner/`
Expected: PASS.

- [ ] **Step 4: Wire flags + exit codes into the seed command**

In `internal/cli/seed.go`, add flag vars and use them:
```go
	var seed uint64
	var dryRun bool
	var maxErrors int
```
After building the runner:
```go
			r := runner.New(s, nil, seed).WithDryRun(dryRun).WithMaxErrors(maxErrors)
```
Register flags before `return cmd`:
```go
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print generated messages instead of producing")
	cmd.Flags().IntVar(&maxErrors, "max-errors", 0, "max per-message errors tolerated before aborting a topic")
```
Change the failure return to signal runtime failure distinctly. Replace `return fmt.Errorf("one or more topics failed")` with:
```go
				return &exitError{code: 2, msg: "one or more topics failed"}
```

- [ ] **Step 5: Add a typed exit error and use it in main**

Create `internal/cli/exit.go`:
```go
package cli

type exitError struct {
	code int
	msg  string
}

func (e *exitError) Error() string { return e.msg }
func (e *exitError) Code() int     { return e.code }

// Coder is implemented by errors that carry a process exit code.
type Coder interface{ Code() int }
```

In `cmd/kseed/main.go`, replace the error handling:
```go
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code := 1
		if c, ok := err.(cli.Coder); ok {
			code = c.Code()
		}
		os.Exit(code)
	}
```

- [ ] **Step 6: Build, vet, dry-run smoke test**

Run:
```bash
go build ./... && go vet ./...
echo '{"id":1,"customerEmail":"x"}' > /tmp/o.json
cat > /tmp/seed.yaml <<'YAML'
broker: { brokers: ["localhost:9092"] }
topics:
  - { name: orders, format: json, schema: /tmp/o.json, count: 2 }
YAML
go run ./cmd/kseed seed /tmp/seed.yaml --dry-run
```
Expected: two `orders\t\t{...}` lines with a realistic email in `customerEmail`, exit 0, no broker needed.

- [ ] **Step 7: Commit**

```bash
git add internal/cli/ internal/runner/runner.go cmd/kseed/main.go
git commit -m "feat: --dry-run, --max-errors, and exit-code semantics"
```

---

## Task 20: `init` command (scaffold a seed.yaml)

**Files:**
- Create: `internal/cli/initcmd.go`
- Modify: `cmd/kseed/main.go`
- Test: `internal/cli/initcmd_test.go`

- [ ] **Step 1: Write the failing test**

`internal/cli/initcmd_test.go`:
```go
package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitWritesScaffold(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seed.yaml")
	if err := writeScaffold(path); err != nil {
		t.Fatalf("writeScaffold error: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"broker:", "topics:", "format: json", "fields:"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("scaffold missing %q", want)
		}
	}
}

func TestInitDoesNotOverwrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seed.yaml")
	if err := os.WriteFile(path, []byte("existing"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeScaffold(path); err == nil {
		t.Error("expected error when file already exists")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/cli/ -run TestInit`
Expected: FAIL — `undefined: writeScaffold`.

- [ ] **Step 3: Write `internal/cli/initcmd.go`**

```go
package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

const scaffold = `broker:
  brokers: ["localhost:9092"]
# registry:
#   url: "http://localhost:8081"   # required only for avro/protobuf
topics:
  - name: orders
    format: json                   # json | json-schema | avro | protobuf
    schema: ./schemas/order.json
    create: true
    partitions: 3
    count: 1000                     # 0 = infinite stream
    rate: "50/s"                    # empty = unthrottled
    key: "{{ .customerId }}"
    fields:
      status:   { oneof: ["NEW", "PAID", "SHIPPED"] }
      amount:   { faker: price, min: 10, max: 5000 }
      currency: { const: "TRY" }
`

func writeScaffold(path string) error {
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%s already exists; refusing to overwrite", path)
	}
	return os.WriteFile(path, []byte(scaffold), 0o644)
}

func InitCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "init [file]",
		Short: "Write a starter seed.yaml",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "seed.yaml"
			if len(args) == 1 {
				path = args[0]
			}
			if err := writeScaffold(path); err != nil {
				return err
			}
			fmt.Printf("✓ wrote %s\n", path)
			return nil
		},
	}
}
```

- [ ] **Step 4: Register + run test**

In `cmd/kseed/main.go` add: `root.AddCommand(cli.InitCommand())`.
Run: `go test ./internal/cli/ && go build ./...`
Expected: PASS, clean build.

- [ ] **Step 5: Commit (M4 complete)**

```bash
git add internal/cli/initcmd.go internal/cli/initcmd_test.go cmd/kseed/main.go
git commit -m "feat: init command scaffolds seed.yaml (M4 complete)"
```

---

## Task 21: JSON Schema parser

**Files:**
- Create: `internal/parsers/jsonschema/jsonschema.go`
- Test: `internal/parsers/jsonschema/jsonschema_test.go`

Parses a JSON Schema (draft-07 style: `type`, `properties`, `items`, `format`) into the IR, propagating the `format` keyword into `Field.Format` so inference uses it.

- [ ] **Step 1: Write the failing test**

`internal/parsers/jsonschema/jsonschema_test.go`:
```go
package jsonschema

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func TestParseObjectWithFormats(t *testing.T) {
	raw := []byte(`{
		"type": "object",
		"properties": {
			"id":    {"type": "integer"},
			"email": {"type": "string", "format": "email"},
			"tags":  {"type": "array", "items": {"type": "string"}}
		}
	}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	byName := map[string]*schema.Field{}
	for _, f := range ir.Root.Children {
		byName[f.Name] = f
	}
	if byName["id"].Kind != schema.KindInt {
		t.Errorf("id kind = %v, want int", byName["id"].Kind)
	}
	if byName["email"].Kind != schema.KindString || byName["email"].Format != "email" {
		t.Errorf("email = %+v, want string/email", byName["email"])
	}
	if byName["tags"].Kind != schema.KindArray || byName["tags"].Element.Kind != schema.KindString {
		t.Errorf("tags = %+v, want array of string", byName["tags"])
	}
}

func TestParseRejectsNonObjectRoot(t *testing.T) {
	if _, err := (Parser{}).Parse([]byte(`{"type":"string"}`)); err == nil {
		t.Error("expected error for non-object root schema")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/parsers/jsonschema/`
Expected: FAIL — `undefined: Parser`.

- [ ] **Step 3: Write `internal/parsers/jsonschema/jsonschema.go`**

```go
// Package jsonschema parses a JSON Schema document into schema.IR.
package jsonschema

import (
	"encoding/json"
	"fmt"

	"github.com/harundurmus/kseed/internal/schema"
)

type Parser struct{}

func init() { schema.Register("json-schema", Parser{}) }

type node struct {
	Type       string           `json:"type"`
	Format     string           `json:"format"`
	Properties map[string]*node `json:"properties"`
	Items      *node            `json:"items"`
}

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	var root node
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("invalid JSON Schema: %w", err)
	}
	if root.Type != "object" {
		return nil, fmt.Errorf("top-level schema type must be \"object\", got %q", root.Type)
	}
	return &schema.IR{Root: fieldFromNode("", &root)}, nil
}

func fieldFromNode(name string, n *node) *schema.Field {
	f := &schema.Field{Name: name, Format: n.Format}
	switch n.Type {
	case "object":
		f.Kind = schema.KindObject
		for k, child := range n.Properties {
			f.Children = append(f.Children, fieldFromNode(k, child))
		}
	case "array":
		f.Kind = schema.KindArray
		if n.Items != nil {
			f.Element = fieldFromNode("", n.Items)
		} else {
			f.Element = &schema.Field{Kind: schema.KindString}
		}
	case "integer":
		f.Kind = schema.KindInt
	case "number":
		f.Kind = schema.KindFloat
	case "boolean":
		f.Kind = schema.KindBool
	default: // "string" and unknowns
		f.Kind = schema.KindString
	}
	return f
}
```

- [ ] **Step 4: Run test + register parser in runner/validate imports**

The runner and validate command already blank-import only jsonsample. Add the jsonschema import so the parser registers. In `internal/runner/runner.go` and `internal/cli/validate.go`, add to the blank-import group:
```go
	_ "github.com/harundurmus/kseed/internal/parsers/jsonschema"
```
Run: `go test ./internal/parsers/jsonschema/ && go build ./...`
Expected: PASS, clean build.

- [ ] **Step 5: Commit (M5 complete)**

```bash
git add internal/parsers/jsonschema/ internal/runner/runner.go internal/cli/validate.go
git commit -m "feat: JSON Schema parser (M5 complete)"
```

---

## Task 22: Verify json-schema works end-to-end via dry-run

**Files:**
- Create (test data): none committed; ad-hoc smoke test.

- [ ] **Step 1: Smoke-test the json-schema format with dry-run**

Run:
```bash
cat > /tmp/order.schema.json <<'JSON'
{"type":"object","properties":{
  "orderId":{"type":"string","format":"uuid"},
  "email":{"type":"string","format":"email"},
  "amount":{"type":"number"}}}
JSON
cat > /tmp/seed-schema.yaml <<'YAML'
broker: { brokers: ["localhost:9092"] }
topics:
  - { name: orders, format: json-schema, schema: /tmp/order.schema.json, count: 2 }
YAML
go run ./cmd/kseed seed /tmp/seed-schema.yaml --dry-run
```
Expected: two JSON lines where `orderId` is a UUID, `email` is an address, `amount` is a number — confirming format-hint propagation and inference. Exit 0.

- [ ] **Step 2: No commit needed (verification only).** If you added test fixtures under a committed path, commit them; otherwise skip.

---

## Task 23: Schema Registry client wrapper

**Files:**
- Create: `internal/registry/registry.go`

Wraps franz-go's `sr` client to register a schema under a subject and return its ID, with an in-memory cache. No unit test (network dependency); covered by integration test (Task 30) and a compile check here.

- [ ] **Step 1: Write `internal/registry/registry.go`**

```go
// Package registry wraps a Schema Registry client: register a schema, get its
// integer ID, cached per subject.
package registry

import (
	"context"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/sr"
)

type Client struct {
	cl    *sr.Client
	mu    sync.Mutex
	cache map[string]int // subject -> schema id
}

func New(url string) (*Client, error) {
	cl, err := sr.NewClient(sr.URLs(url))
	if err != nil {
		return nil, fmt.Errorf("schema registry client (%s): %w", url, err)
	}
	return &Client{cl: cl, cache: map[string]int{}}, nil
}

// Register registers schemaText under subject and returns the schema ID. The
// avro flag selects the schema type (Avro vs Protobuf). The signature matches
// runner.Registry, so *Client is passed directly to the runner — no adapter.
func (c *Client) Register(ctx context.Context, subject, schemaText string, avro bool) (int, error) {
	key := subject
	c.mu.Lock()
	if id, ok := c.cache[key]; ok {
		c.mu.Unlock()
		return id, nil
	}
	c.mu.Unlock()

	schemaType := sr.TypeProtobuf
	if avro {
		schemaType = sr.TypeAvro
	}
	ss, err := c.cl.CreateSchema(ctx, subject, sr.Schema{Schema: schemaText, Type: schemaType})
	if err != nil {
		return 0, fmt.Errorf("register schema for subject %s: %w", subject, err)
	}
	c.mu.Lock()
	c.cache[key] = ss.ID
	c.mu.Unlock()
	return ss.ID, nil
}
```

- [ ] **Step 2: Build to verify the franz-go sr API usage compiles**

Run: `go build ./internal/registry/`
Expected: clean build. If `sr` symbol names differ in the installed version, adjust to the version's API (check `go doc github.com/twmb/franz-go/pkg/sr`).

- [ ] **Step 3: Commit**

```bash
git add internal/registry/
git commit -m "feat: schema registry client wrapper with id cache"
```

---

## Task 24: Wire registry into the runner's Registry interface

**Files:**
- Modify: `internal/runner/runner.go`

The runner already declares a `Registry` interface (Task 8). Broaden it to carry the schema text + type, and call it for avro/protobuf before generation. JSON paths pass `schemaID = 0`.

- [ ] **Step 1: Update the `Registry` interface and registration step**

In `internal/runner/runner.go`, replace the `Registry` interface with:
```go
// Registry registers a schema and returns its wire-format ID. Implemented by
// internal/registry.Client (adapted in the seed command).
type Registry interface {
	Register(ctx context.Context, subject, schemaText string, avro bool) (int, error)
}
```

In `RunTopic`, after parsing the IR and before the generation loop, add:
```go
	schemaID := 0
	if t.Format == "avro" || t.Format == "protobuf" {
		if r.reg == nil {
			return res, fmt.Errorf("topic %s: format %q requires a schema registry", t.Name, t.Format)
		}
		id, err := r.reg.Register(ctx, t.Name+"-value", string(raw), t.Format == "avro")
		if err != nil {
			return res, err
		}
		schemaID = id
	}
```
Then change the encode call from `enc.Encode(val, ir, 0)` to `enc.Encode(val, ir, schemaID)`.

- [ ] **Step 2: Wire a real registry into the seed command**

In `internal/cli/seed.go`, the runner is currently built with `nil` as the registry. Build a real one when `registry.url` is set. Replace:
```go
			r := runner.New(s, nil, seed).WithDryRun(dryRun).WithMaxErrors(maxErrors)
```
with:
```go
			var reg runner.Registry
			if cfg.Registry.URL != "" {
				rc, err := registry.New(cfg.Registry.URL)
				if err != nil {
					return err
				}
				reg = rc
			}
			r := runner.New(s, reg, seed).WithDryRun(dryRun).WithMaxErrors(maxErrors)
```
Add the import `"github.com/harundurmus/kseed/internal/registry"` to `internal/cli/seed.go`.

Note: `*registry.Client` satisfies `runner.Registry` because its `Register(ctx, subject, schemaText string, avro bool) (int, error)` method matches the interface exactly (Task 23).

- [ ] **Step 3: Build**

Run: `go build ./...`
Expected: clean build (encoders for avro/protobuf still to come; encoderFor returns an error for them until Tasks 25/27, which is fine).

- [ ] **Step 4: Commit**

```bash
git add internal/runner/runner.go internal/cli/seed.go
git commit -m "feat: register avro/protobuf schemas + wire registry into seed command"
```

---

## Task 25: Avro encoder (wire format) + register avro encoder

**Files:**
- Create: `internal/encoders/avroenc/avroenc.go`
- Test: `internal/encoders/avroenc/avroenc_test.go`
- Modify: `internal/runner/runner.go` (encoderFor)

Uses `github.com/hamba/avro/v2` to encode a `map[string]any` against an Avro schema, prefixed with the Confluent wire format: a `0x00` magic byte + 4-byte big-endian schema ID.

- [ ] **Step 1: Add dependency and write the failing test**

Run: `go get github.com/hamba/avro/v2`

`internal/encoders/avroenc/avroenc_test.go`:
```go
package avroenc

import (
	"encoding/binary"
	"testing"
)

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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/encoders/avroenc/`
Expected: FAIL — `undefined: New`.

- [ ] **Step 3: Write `internal/encoders/avroenc/avroenc.go`**

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/encoders/avroenc/`
Expected: PASS.

- [ ] **Step 5: Wire avro into `encoderFor`**

Avro needs the schema text, so `encoderFor` must take the raw schema. In `internal/runner/runner.go` change `encoderFor(format string)` to `encoderFor(format string, raw []byte)`:
```go
func encoderFor(format string, raw []byte) (encoders.Encoder, error) {
	switch format {
	case "json", "json-schema":
		return jsonenc.Encoder{}, nil
	case "avro":
		return avroenc.New(string(raw))
	default:
		return nil, fmt.Errorf("no encoder for format %q (added in a later milestone)", format)
	}
}
```
Update the call site in `RunTopic` to `encoderFor(t.Format, raw)` and add the import `"github.com/harundurmus/kseed/internal/encoders/avroenc"`.

- [ ] **Step 6: Build + test**

Run: `go test ./... && go build ./...`
Expected: PASS, clean build.

- [ ] **Step 7: Commit**

```bash
git add internal/encoders/avroenc/ internal/runner/runner.go go.mod go.sum
git commit -m "feat: avro encoder with confluent wire format"
```

---

## Task 26: Avro parser (.avsc → IR) + register

**Files:**
- Create: `internal/parsers/avro/avro.go`
- Test: `internal/parsers/avro/avro_test.go`
- Modify: `internal/runner/runner.go`, `internal/cli/validate.go` (blank imports)

Parses an Avro record schema (`.avsc`) into the IR so the generator can produce matching values. Maps Avro primitive types to IR kinds.

- [ ] **Step 1: Write the failing test**

`internal/parsers/avro/avro_test.go`:
```go
package avro

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

func TestParseRecord(t *testing.T) {
	raw := []byte(`{"type":"record","name":"Order","fields":[
		{"name":"id","type":"long"},
		{"name":"email","type":"string"},
		{"name":"paid","type":"boolean"},
		{"name":"tags","type":{"type":"array","items":"string"}}
	]}`)
	ir, err := Parser{}.Parse(raw)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	byName := map[string]*schema.Field{}
	for _, f := range ir.Root.Children {
		byName[f.Name] = f
	}
	if byName["id"].Kind != schema.KindInt {
		t.Errorf("id kind = %v, want int", byName["id"].Kind)
	}
	if byName["tags"].Kind != schema.KindArray || byName["tags"].Element.Kind != schema.KindString {
		t.Errorf("tags = %+v, want array of string", byName["tags"])
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/parsers/avro/`
Expected: FAIL — `undefined: Parser`.

- [ ] **Step 3: Write `internal/parsers/avro/avro.go`**

```go
// Package avro parses an Avro record schema (.avsc) into schema.IR.
package avro

import (
	"encoding/json"
	"fmt"

	"github.com/harundurmus/kseed/internal/schema"
)

type Parser struct{}

func init() { schema.Register("avro", Parser{}) }

// avroType captures the subset of Avro we generate for: a primitive name
// ("long", "string", ...) or a nested type object.
type avroType struct {
	name   string
	object map[string]any
}

func (a *avroType) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		a.name = s
		return nil
	}
	return json.Unmarshal(b, &a.object)
}

type avroField struct {
	Name string   `json:"name"`
	Type avroType `json:"type"`
}

type avroRecord struct {
	Type   string      `json:"type"`
	Fields []avroField `json:"fields"`
}

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	var rec avroRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("invalid avro schema: %w", err)
	}
	if rec.Type != "record" {
		return nil, fmt.Errorf("top-level avro schema must be a record, got %q", rec.Type)
	}
	root := &schema.Field{Kind: schema.KindObject}
	for _, f := range rec.Fields {
		root.Children = append(root.Children, fieldFromAvro(f.Name, f.Type))
	}
	return &schema.IR{Root: root}, nil
}

func fieldFromAvro(name string, t avroType) *schema.Field {
	if t.object != nil {
		switch t.object["type"] {
		case "array":
			elem := elemType(t.object["items"])
			return &schema.Field{Name: name, Kind: schema.KindArray, Element: fieldFromAvro("", elem)}
		case "record":
			// nested record: re-marshal and recurse
			b, _ := json.Marshal(t.object)
			ir, err := Parser{}.Parse(b)
			if err == nil {
				ir.Root.Name = name
				return ir.Root
			}
		}
		return &schema.Field{Name: name, Kind: schema.KindString}
	}
	return &schema.Field{Name: name, Kind: kindForPrimitive(t.name)}
}

func elemType(items any) avroType {
	switch v := items.(type) {
	case string:
		return avroType{name: v}
	case map[string]any:
		return avroType{object: v}
	default:
		return avroType{name: "string"}
	}
}

func kindForPrimitive(name string) schema.Kind {
	switch name {
	case "long", "int":
		return schema.KindInt
	case "float", "double":
		return schema.KindFloat
	case "boolean":
		return schema.KindBool
	default: // "string", "bytes", "null", unknown
		return schema.KindString
	}
}
```

- [ ] **Step 4: Run test + register the parser**

Add blank import `_ "github.com/harundurmus/kseed/internal/parsers/avro"` to both `internal/runner/runner.go` and `internal/cli/validate.go`.
Run: `go test ./internal/parsers/avro/ && go build ./...`
Expected: PASS, clean build.

- [ ] **Step 5: Commit (M6 complete)**

```bash
git add internal/parsers/avro/ internal/runner/runner.go internal/cli/validate.go
git commit -m "feat: avro parser (.avsc -> IR) (M6 complete)"
```

---

## Task 27: Protobuf encoder (wire format) using dynamic messages

**Files:**
- Create: `internal/encoders/protobufenc/protobufenc.go`
- Test: `internal/encoders/protobufenc/protobufenc_test.go`
- Modify: `internal/runner/runner.go` (encoderFor)

Compiles a `.proto` at runtime with `github.com/bufbuild/protocompile`, builds a dynamic message (`google.golang.org/protobuf/types/dynamicpb`), populates it from the generated map, and prefixes the Confluent Protobuf wire format: `0x00` magic byte + 4-byte schema ID + message-index varint (`0x00` for the first message).

- [ ] **Step 1: Add dependencies and write the failing test**

Run:
```bash
go get github.com/bufbuild/protocompile
go get google.golang.org/protobuf
```

`internal/encoders/protobufenc/protobufenc_test.go`:
```go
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/encoders/protobufenc/`
Expected: FAIL — `undefined: New`.

- [ ] **Step 3: Write `internal/encoders/protobufenc/protobufenc.go`**

```go
// Package protobufenc encodes values as protobuf with the Confluent wire format.
package protobufenc

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/bufbuild/protocompile"
	"github.com/harundurmus/kseed/internal/schema"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type Encoder struct {
	md protoreflect.MessageDescriptor
}

// New compiles protoText in memory and locates the named top-level message.
func New(protoText, messageName string) (*Encoder, error) {
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{
				"schema.proto": protoText,
			}),
		}),
	}
	files, err := compiler.Compile(context.Background(), "schema.proto")
	if err != nil {
		return nil, fmt.Errorf("compile proto: %w", err)
	}
	md := files.FindFileByPath("schema.proto").Messages().ByName(protoreflect.Name(messageName))
	if md == nil {
		return nil, fmt.Errorf("message %q not found in proto", messageName)
	}
	return &Encoder{md: md}, nil
}

func (e *Encoder) Encode(value any, _ *schema.IR, schemaID int) ([]byte, error) {
	m, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("protobuf encoder expects a map value, got %T", value)
	}
	msg := dynamicpb.NewMessage(e.md)
	fields := e.md.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		v, present := m[string(fd.Name())]
		if !present {
			continue
		}
		pv, err := toProtoValue(fd, v)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", fd.Name(), err)
		}
		msg.Set(fd, pv)
	}
	body, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("proto marshal: %w", err)
	}
	// prefix: magic(1) + schemaID(4) + message-index varint (0x00 for first message)
	out := make([]byte, 6+len(body))
	out[0] = 0x00
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID))
	out[5] = 0x00
	copy(out[6:], body)
	return out, nil
}

func toProtoValue(fd protoreflect.FieldDescriptor, v any) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.Int64Kind, protoreflect.Int32Kind, protoreflect.Sint64Kind, protoreflect.Sint32Kind:
		if n, ok := v.(int64); ok {
			return protoreflect.ValueOfInt64(n), nil
		}
	case protoreflect.DoubleKind, protoreflect.FloatKind:
		if f, ok := v.(float64); ok {
			return protoreflect.ValueOfFloat64(f), nil
		}
	case protoreflect.BoolKind:
		if b, ok := v.(bool); ok {
			return protoreflect.ValueOfBool(b), nil
		}
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(fmt.Sprint(v)), nil
	}
	return protoreflect.Value{}, fmt.Errorf("unsupported kind %s for value %T", fd.Kind(), v)
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/encoders/protobufenc/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/encoders/protobufenc/ go.mod go.sum
git commit -m "feat: protobuf encoder with confluent wire format"
```

---

## Task 28: Protobuf parser (.proto → IR)

**Files:**
- Create: `internal/parsers/protobuf/protobuf.go`
- Test: `internal/parsers/protobuf/protobuf_test.go`
- Modify: `internal/runner/runner.go`, `internal/cli/validate.go` (blank imports), `encoderFor`

Compiles the `.proto`, takes the first top-level message, and maps its fields into the IR. The message name is needed by the encoder; store it on the IR root's `Name`.

- [ ] **Step 1: Write the failing test**

`internal/parsers/protobuf/protobuf_test.go`:
```go
package protobuf

import (
	"testing"

	"github.com/harundurmus/kseed/internal/schema"
)

const proto = `syntax = "proto3";
message Order {
  int64 id = 1;
  string email = 2;
  bool paid = 3;
  repeated string tags = 4;
}`

func TestParseFirstMessage(t *testing.T) {
	ir, err := Parser{}.Parse([]byte(proto))
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if ir.Root.Name != "Order" {
		t.Errorf("root name = %q, want Order (encoder needs it)", ir.Root.Name)
	}
	byName := map[string]*schema.Field{}
	for _, f := range ir.Root.Children {
		byName[f.Name] = f
	}
	if byName["id"].Kind != schema.KindInt {
		t.Errorf("id kind = %v, want int", byName["id"].Kind)
	}
	if byName["tags"].Kind != schema.KindArray {
		t.Errorf("tags kind = %v, want array", byName["tags"].Kind)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/parsers/protobuf/`
Expected: FAIL — `undefined: Parser`.

- [ ] **Step 3: Write `internal/parsers/protobuf/protobuf.go`**

```go
// Package protobuf parses a .proto file into schema.IR using protocompile.
package protobuf

import (
	"context"
	"fmt"

	"github.com/bufbuild/protocompile"
	"github.com/harundurmus/kseed/internal/schema"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Parser struct{}

func init() { schema.Register("protobuf", Parser{}) }

func (Parser) Parse(raw []byte) (*schema.IR, error) {
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{
				"schema.proto": string(raw),
			}),
		}),
	}
	files, err := compiler.Compile(context.Background(), "schema.proto")
	if err != nil {
		return nil, fmt.Errorf("compile proto: %w", err)
	}
	msgs := files.FindFileByPath("schema.proto").Messages()
	if msgs.Len() == 0 {
		return nil, fmt.Errorf("no message defined in proto")
	}
	md := msgs.Get(0)
	root := &schema.Field{Name: string(md.Name()), Kind: schema.KindObject}
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		root.Children = append(root.Children, fieldFromDescriptor(fd))
	}
	return &schema.IR{Root: root}, nil
}

func fieldFromDescriptor(fd protoreflect.FieldDescriptor) *schema.Field {
	if fd.IsList() {
		return &schema.Field{Name: string(fd.Name()), Kind: schema.KindArray,
			Element: &schema.Field{Kind: kindForProto(fd.Kind())}}
	}
	return &schema.Field{Name: string(fd.Name()), Kind: kindForProto(fd.Kind())}
}

func kindForProto(k protoreflect.Kind) schema.Kind {
	switch k {
	case protoreflect.Int64Kind, protoreflect.Int32Kind, protoreflect.Sint64Kind, protoreflect.Sint32Kind,
		protoreflect.Uint64Kind, protoreflect.Uint32Kind:
		return schema.KindInt
	case protoreflect.DoubleKind, protoreflect.FloatKind:
		return schema.KindFloat
	case protoreflect.BoolKind:
		return schema.KindBool
	default:
		return schema.KindString
	}
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/parsers/protobuf/`
Expected: PASS.

- [ ] **Step 5: Register parser + wire encoder (uses IR root name)**

Add blank import `_ "github.com/harundurmus/kseed/internal/parsers/protobuf"` to `internal/runner/runner.go` and `internal/cli/validate.go`.

The protobuf encoder needs both schema text and message name. Since `encoderFor` (Task 25) takes `(format, raw)` but the message name comes from the parsed IR, change `RunTopic` to build the encoder after parsing and pass the IR. Update `encoderFor` signature to `encoderFor(format string, raw []byte, ir *schema.IR)`:
```go
	case "protobuf":
		return protobufenc.New(string(raw), ir.Root.Name)
```
and at the call site in `RunTopic` pass `ir`: `enc, err := encoderFor(t.Format, raw, ir)` (move this line to after `ir` is parsed). Add import `"github.com/harundurmus/kseed/internal/encoders/protobufenc"`.

- [ ] **Step 6: Build + full test**

Run: `go test ./... && go build ./...`
Expected: PASS, clean build.

- [ ] **Step 7: Commit (M7 complete)**

```bash
git add internal/parsers/protobuf/ internal/runner/runner.go internal/cli/validate.go
git commit -m "feat: protobuf parser (.proto -> IR) wired to encoder (M7 complete)"
```

---

## Task 29: Verify all four formats parse via `validate`

**Files:**
- Create: `testdata/` fixtures for a smoke test (committed for regression).

- [ ] **Step 1: Create committed fixtures**

`testdata/order.json`:
```json
{"orderId": "x", "customerEmail": "a@b.com", "amount": 1.0}
```
`testdata/order.schema.json`:
```json
{"type":"object","properties":{"orderId":{"type":"string","format":"uuid"},"amount":{"type":"number"}}}
```
`testdata/order.avsc`:
```json
{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"email","type":"string"}]}
```
`testdata/order.proto`:
```proto
syntax = "proto3";
message Order { int64 id = 1; string email = 2; }
```
`testdata/all-formats.yaml`:
```yaml
broker: { brokers: ["localhost:9092"] }
registry: { url: "http://localhost:8081" }
topics:
  - { name: a, format: json,        schema: testdata/order.json,        count: 1 }
  - { name: b, format: json-schema, schema: testdata/order.schema.json, count: 1 }
  - { name: c, format: avro,        schema: testdata/order.avsc,        count: 1 }
  - { name: d, format: protobuf,    schema: testdata/order.proto,       count: 1 }
```

- [ ] **Step 2: Run validate (no broker needed)**

Run: `go run ./cmd/kseed validate testdata/all-formats.yaml`
Expected: `✓ config valid` — all four parsers handle their schema files.

- [ ] **Step 3: Commit**

```bash
git add testdata/
git commit -m "test: committed fixtures for all four formats; validate passes"
```

---

## Task 30: Integration test with testcontainers + Redpanda

**Files:**
- Create: `internal/runner/integration_test.go`
- Modify: `go.mod` (testcontainers deps)

Spins up Redpanda in a container, runs `seed` for the JSON and Avro paths, consumes back, and asserts the produced count and that Avro messages carry the wire-format prefix. Guarded by `//go:build integration` so normal `go test ./...` stays broker-free.

- [ ] **Step 1: Add dependencies**

Run:
```bash
go get github.com/testcontainers/testcontainers-go
go get github.com/testcontainers/testcontainers-go/modules/redpanda
```

- [ ] **Step 2: Write `internal/runner/integration_test.go`**

```go
//go:build integration

package runner

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/harundurmus/kseed/internal/config"
	skafka "github.com/harundurmus/kseed/internal/sink/kafka"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestSeedJSONAgainstRedpanda(t *testing.T) {
	ctx := context.Background()
	container, err := redpanda.Run(ctx, "redpandadata/redpanda:latest")
	if err != nil {
		t.Fatalf("start redpanda: %v", err)
	}
	defer func() { _ = container.Terminate(ctx) }()

	broker, err := container.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "order.json")
	if err := os.WriteFile(schemaPath, []byte(`{"id":1,"email":"a@b.com"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	s, err := skafka.New([]string{broker})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	r := New(s, nil, 1)
	res, err := r.RunTopic(ctx, config.Topic{
		Name: "it-orders", Format: "json", Schema: schemaPath,
		Create: true, Partitions: 1, Count: 20,
	})
	if err != nil {
		t.Fatalf("RunTopic: %v", err)
	}
	if res.Produced != 20 {
		t.Fatalf("produced = %d, want 20", res.Produced)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics("it-orders"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	consumeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	got := 0
	for got < 20 {
		fetches := cl.PollFetches(consumeCtx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("consume errors: %v", errs)
		}
		fetches.EachRecord(func(_ *kgo.Record) { got++ })
		if consumeCtx.Err() != nil {
			break
		}
	}
	if got != 20 {
		t.Errorf("consumed = %d, want 20", got)
	}
}
```

- [ ] **Step 3: Run the integration test (Docker required)**

Run: `go test -tags integration ./internal/runner/ -run TestSeedJSONAgainstRedpanda -timeout 5m`
Expected: PASS — 20 messages produced and consumed back. (Requires a running Docker daemon.)

- [ ] **Step 4: Confirm normal tests still skip it**

Run: `go test ./...`
Expected: PASS, and the integration test is not compiled (build tag excludes it).

- [ ] **Step 5: Commit (M8 complete)**

```bash
git add internal/runner/integration_test.go go.mod go.sum
git commit -m "test: integration test seeding against Redpanda via testcontainers (M8)"
```

---

## Final verification

- [ ] **Run the full unit suite**

Run: `go test ./... && go vet ./... && go build ./...`
Expected: all PASS, clean vet, clean build.

- [ ] **Dry-run every format end-to-end (no broker)**

Run: `go run ./cmd/kseed seed testdata/all-formats.yaml --dry-run` after temporarily removing the avro/protobuf topics (they need a live registry for schema IDs) OR keep only json/json-schema topics. Expected: realistic JSON lines for the JSON paths.

- [ ] **Confirm exit codes**

Run: `go run ./cmd/kseed validate testdata/all-formats.yaml; echo "exit=$?"` → `exit=0`.
Run: `go run ./cmd/kseed validate /tmp/does-not-exist.yaml; echo "exit=$?"` → `exit=1`.

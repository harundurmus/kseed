package runner

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/schema"
)

// errEncoder is a fake encoder that always fails, used to test max-errors behavior.
type errEncoder struct{}

func (errEncoder) Encode(_ any, _ *schema.IR, _ int) ([]byte, error) {
	return nil, fmt.Errorf("injected encode error")
}

// countingRegistry records Register calls; used to assert dry-run skips the registry.
type countingRegistry struct{ calls int }

func (r *countingRegistry) Register(_ context.Context, _, _ string, _ bool) (int, error) {
	r.calls++
	return 1, nil
}

type fakeSink struct {
	mu      sync.Mutex
	records [][]byte
	topics  []string
	keys    [][]byte
}

func (f *fakeSink) EnsureTopic(_ context.Context, t string, _ int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics = append(f.topics, t)
	return nil
}
func (f *fakeSink) Produce(_ context.Context, _ string, k, v []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keys = append(f.keys, k)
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

func TestRunTopicRoutesKey(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "o.json")
	if err := os.WriteFile(schemaPath, []byte(`{"customerId":"x"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	topic := config.Topic{Name: "orders", Format: "json", Schema: schemaPath, Count: 1, Key: "{{ .customerId }}"}
	fs := &fakeSink{}
	r := New(fs, nil, 1)
	if _, err := r.RunTopic(context.Background(), topic); err != nil {
		t.Fatal(err)
	}
	if len(fs.keys) != 1 || len(fs.keys[0]) == 0 {
		t.Errorf("expected a non-empty key routed to Produce, got %v", fs.keys)
	}
}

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

// TestEncodeErrorHonorsMaxErrors verifies that per-message encode errors are
// counted and skipped (up to maxErrors) instead of aborting the topic immediately.
func TestEncodeErrorHonorsMaxErrors(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "s.json")
	if err := os.WriteFile(schemaPath, []byte(`{"id":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	topic := config.Topic{Name: "t", Format: "json", Schema: schemaPath, Count: 5}
	fs := &fakeSink{}
	r := New(fs, nil, 1).WithMaxErrors(10)
	r.encOverride = errEncoder{}
	// All 5 encode attempts will fail; with maxErrors=10 the loop should
	// complete without returning a fatal error (res.Errors == 5, no terminal err).
	res, err := r.RunTopic(context.Background(), topic)
	if err != nil {
		t.Fatalf("RunTopic returned error when encode errors should be tolerated: %v", err)
	}
	if res.Errors != 5 {
		t.Errorf("res.Errors = %d, want 5", res.Errors)
	}
	if res.Produced != 0 {
		t.Errorf("produced = %d, want 0 (all messages failed encode)", res.Produced)
	}
}

// TestDryRunSkipsRegistry verifies that --dry-run never calls the schema registry.
func TestDryRunSkipsRegistry(t *testing.T) {
	// Write an avro schema to a temp file.
	dir := t.TempDir()
	avroSchema := `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"email","type":"string"}]}`
	schemaPath := filepath.Join(dir, "order.avsc")
	if err := os.WriteFile(schemaPath, []byte(avroSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	topic := config.Topic{Name: "orders", Format: "avro", Schema: schemaPath, Count: 2}
	fs := &fakeSink{}
	reg := &countingRegistry{}
	var buf bytes.Buffer
	r := New(fs, reg, 1).WithDryRun(true)
	r.out = &buf
	_, err := r.RunTopic(context.Background(), topic)
	if err != nil {
		t.Fatalf("dry-run RunTopic error: %v", err)
	}
	if reg.calls != 0 {
		t.Errorf("registry was called %d times during dry-run, want 0", reg.calls)
	}
}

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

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

	s, err := skafka.New([]string{broker}, nil, nil)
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

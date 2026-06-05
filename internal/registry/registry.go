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
	c.mu.Lock()
	if id, ok := c.cache[subject]; ok {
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
	c.cache[subject] = ss.ID
	c.mu.Unlock()
	return ss.ID, nil
}

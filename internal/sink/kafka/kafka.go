// Package kafka implements sink.Sink over franz-go.
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/harundurmus/kseed/internal/authconf"
	"github.com/harundurmus/kseed/internal/config"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Sink struct {
	client *kgo.Client
	admin  *kadm.Client
}

// New connects to the given brokers with optional TLS and SASL.
func New(brokers []string, tlsCfg *config.TLSConfig, saslCfg *config.SASLConfig) (*Sink, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(brokers...)}

	tc, err := authconf.BuildTLSConfig(tlsCfg)
	if err != nil {
		return nil, err
	}
	if tc != nil {
		opts = append(opts, kgo.DialTLSConfig(tc))
	}

	mech, err := authconf.BuildSASLMechanism(saslCfg)
	if err != nil {
		return nil, err
	}
	if mech != nil {
		opts = append(opts, kgo.SASL(mech))
	}

	cl, err := kgo.NewClient(opts...)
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

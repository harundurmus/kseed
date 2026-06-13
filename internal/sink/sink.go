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

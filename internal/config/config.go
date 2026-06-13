// Package config defines the seed.yaml schema and loads it. It is the single
// source of truth for a seeding run.
package config

import (
	"fmt"
	"os"

	"github.com/goccy/go-yaml"
)

type Config struct {
	Broker   Broker   `yaml:"broker"`
	Registry Registry `yaml:"registry"`
	Topics   []Topic  `yaml:"topics"`
}

type Broker struct {
	Brokers []string    `yaml:"brokers"`
	TLS     *TLSConfig  `yaml:"tls"`
	SASL    *SASLConfig `yaml:"sasl"`
}

type Registry struct {
	URL  string        `yaml:"url"`
	TLS  *TLSConfig    `yaml:"tls"`
	Auth *RegistryAuth `yaml:"auth"`
}

// TLSConfig configures an optional TLS connection. Shared by broker and registry.
type TLSConfig struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"caFile"`             // optional: verify server cert against this CA
	CertFile           string `yaml:"certFile"`           // optional: client cert for mTLS (with KeyFile)
	KeyFile            string `yaml:"keyFile"`            // optional: client key for mTLS (with CertFile)
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify"` // skip server cert verification (unsafe)
}

// SASLConfig configures optional SASL authentication to the broker.
type SASLConfig struct {
	Mechanism string `yaml:"mechanism"` // plain | scram-sha-256 | scram-sha-512
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
}

// RegistryAuth configures optional auth to the Schema Registry: HTTP basic
// (username+password) or a bearer token. Not both.
type RegistryAuth struct {
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Token    string `yaml:"token"`
}

type Topic struct {
	Name       string               `yaml:"name"`
	Format     string               `yaml:"format"`
	Schema     string               `yaml:"schema"`
	Create     bool                 `yaml:"create"`
	Partitions int                  `yaml:"partitions"`
	Count      int                  `yaml:"count"` // 0 = infinite stream
	Rate       string               `yaml:"rate"`  // "<n>/s|m|h", empty = unthrottled
	Key        string               `yaml:"key"`   // template, e.g. "{{ .customerId }}"
	Fields     map[string]FieldRule `yaml:"fields"`
}

// FieldRule overrides the generator's inferred strategy for one field.
type FieldRule struct {
	Faker string   `yaml:"faker"` // gofakeit strategy name, e.g. "email", "price"
	OneOf []string `yaml:"oneof"` // pick uniformly from these values
	Const string   `yaml:"const"` // fixed value
	Min   *float64 `yaml:"min"`
	Max   *float64 `yaml:"max"`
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

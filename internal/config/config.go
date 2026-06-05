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
	Brokers []string `yaml:"brokers"`
}

type Registry struct {
	URL string `yaml:"url"`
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
	Faker string      `yaml:"faker"` // gofakeit strategy name, e.g. "email", "price"
	OneOf []string    `yaml:"oneof"` // pick uniformly from these values
	Const string      `yaml:"const"` // fixed value
	Min   *float64    `yaml:"min"`
	Max   *float64    `yaml:"max"`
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

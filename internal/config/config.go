// Package config defines the seed.yaml schema and loads it. It is the single
// source of truth for a seeding run.
package config

import (
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strings"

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

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expandEnvString replaces every ${VAR} with os.Getenv(VAR). Undefined
// variables are collected and reported as a single error — never silently
// substituted with empty. Only the ${VAR} form is expanded (not $VAR).
func expandEnvString(s string) (string, error) {
	var missing []string
	out := envRef.ReplaceAllStringFunc(s, func(m string) string {
		name := envRef.FindStringSubmatch(m)[1]
		if v, ok := os.LookupEnv(name); ok {
			return v
		}
		missing = append(missing, name)
		return ""
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("undefined environment variable(s): %s", strings.Join(missing, ", "))
	}
	return out, nil
}

// expandEnvValue walks v recursively and expands ${VAR} refs in every string.
// v must be settable (pass reflect.ValueOf(&cfg).Elem()).
func expandEnvValue(v reflect.Value) error {
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			s, err := expandEnvString(v.String())
			if err != nil {
				return err
			}
			v.SetString(s)
		}
	case reflect.Pointer:
		if !v.IsNil() {
			return expandEnvValue(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if err := expandEnvValue(v.Field(i)); err != nil {
				return err
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if err := expandEnvValue(v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		// map values are not addressable; expand into a copy, then write back.
		for _, key := range v.MapKeys() {
			tmp := reflect.New(v.MapIndex(key).Type()).Elem()
			tmp.Set(v.MapIndex(key))
			if err := expandEnvValue(tmp); err != nil {
				return err
			}
			v.SetMapIndex(key, tmp)
		}
	}
	return nil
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
	if err := expandEnvValue(reflect.ValueOf(&cfg).Elem()); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return &cfg, nil
}

# kseed MVP Release-Readiness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make kseed usable against authenticated/encrypted Kafka brokers and Schema Registries, add CI, and add user-facing docs.

**Architecture:** Add optional `tls`/`sasl`/`auth` blocks to the existing `seed.yaml` config (backward compatible — all optional). Resolve `${ENV_VAR}` references at config-load time so secrets never live on disk. A new `internal/authconf` package turns config blocks into `*tls.Config` and `sasl.Mechanism`, shared by the Kafka sink and the Schema Registry client. CI runs build+unit+lint by default and gates the Docker integration test behind a build tag.

**Tech Stack:** Go 1.25, franz-go (`kgo`, `sr`, `sasl/plain`, `sasl/scram`), goccy/go-yaml, cobra, GitHub Actions, golangci-lint.

---

## File Structure

- **Modify** `internal/config/config.go` — add `TLSConfig`, `SASLConfig`, `RegistryAuth` types; add fields to `Broker` and `Registry`; add `${ENV_VAR}` expansion in `Load`.
- **Modify** `internal/config/validate.go` — add auth-coherence checks.
- **Create** `internal/authconf/authconf.go` — `BuildTLSConfig`, `BuildSASLMechanism` (shared by sink + registry).
- **Create** `internal/authconf/authconf_test.go` — unit tests for the two builders.
- **Modify** `internal/sink/kafka/kafka.go` — `New` accepts TLS + SASL config.
- **Modify** `internal/registry/registry.go` — `New` accepts TLS + auth config.
- **Modify** `internal/cli/seed.go` — pass new config blocks to `kafka.New` / `registry.New`.
- **Modify** `internal/runner/integration_test.go` — update `skafka.New` call to new signature (already build-tagged `integration`).
- **Modify** `internal/cli/initcmd.go` — add commented auth blocks to the scaffold.
- **Create** `.github/workflows/ci.yml` — `test` job (build+unit+lint) and `integration` job (`-tags=integration`).
- **Create** `.golangci.yml` — linter config.
- **Modify** `README.md` — install, quick start, command + config reference, secrets.

Dependency direction: `config` depends on nothing internal; `authconf` imports `config`; `sink/kafka` and `registry` import `config` + `authconf`; `cli` imports all. No cycles.

---

## Task 1: Config auth types + fields

**Files:**
- Modify: `internal/config/config.go:12-24` (Broker/Registry structs)
- Test: `internal/config/config_test.go`

- [ ] **Step 1: Write the failing test**

Add to `internal/config/config_test.go`:

```go
func TestLoadAuthBlocks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.yaml")
	yaml := `
broker:
  brokers: ["localhost:9092"]
  tls:
    enabled: true
    caFile: /tmp/ca.pem
    insecureSkipVerify: true
  sasl:
    mechanism: scram-sha-256
    username: alice
    password: s3cret
registry:
  url: "http://localhost:8081"
  tls:
    enabled: true
  auth:
    username: ruser
    password: rpass
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Broker.TLS == nil || !cfg.Broker.TLS.Enabled || !cfg.Broker.TLS.InsecureSkipVerify {
		t.Errorf("broker.tls = %+v", cfg.Broker.TLS)
	}
	if cfg.Broker.TLS.CAFile != "/tmp/ca.pem" {
		t.Errorf("broker.tls.caFile = %q", cfg.Broker.TLS.CAFile)
	}
	if cfg.Broker.SASL == nil || cfg.Broker.SASL.Mechanism != "scram-sha-256" ||
		cfg.Broker.SASL.Username != "alice" || cfg.Broker.SASL.Password != "s3cret" {
		t.Errorf("broker.sasl = %+v", cfg.Broker.SASL)
	}
	if cfg.Registry.TLS == nil || !cfg.Registry.TLS.Enabled {
		t.Errorf("registry.tls = %+v", cfg.Registry.TLS)
	}
	if cfg.Registry.Auth == nil || cfg.Registry.Auth.Username != "ruser" || cfg.Registry.Auth.Password != "rpass" {
		t.Errorf("registry.auth = %+v", cfg.Registry.Auth)
	}
}
```

Add `"os"` to the test file's imports (it currently imports only `path/filepath` and `testing`).

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/config/ -run TestLoadAuthBlocks -v`
Expected: FAIL — compile error, `cfg.Broker.TLS` undefined.

- [ ] **Step 3: Add the types and fields**

In `internal/config/config.go`, replace the `Broker` and `Registry` structs (lines 18-24) with:

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/config/ -run TestLoadAuthBlocks -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add internal/config/config.go internal/config/config_test.go
git commit -m "feat: config types for broker/registry tls, sasl, auth"
```

---

## Task 2: `${ENV_VAR}` resolution in Load

**Files:**
- Modify: `internal/config/config.go` (add expansion; call it in `Load`)
- Test: `internal/config/config_test.go`

- [ ] **Step 1: Write the failing test**

Add to `internal/config/config_test.go`:

```go
func TestLoadExpandsEnvRefs(t *testing.T) {
	t.Setenv("KS_TEST_PASS", "fromenv")
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	yaml := `
broker:
  brokers: ["localhost:9092"]
  sasl:
    mechanism: plain
    username: alice
    password: ${KS_TEST_PASS}
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Broker.SASL.Password != "fromenv" {
		t.Errorf("password = %q, want %q", cfg.Broker.SASL.Password, "fromenv")
	}
}

func TestLoadMissingEnvRefErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	yaml := `
broker:
  brokers: ["localhost:9092"]
  sasl:
    mechanism: plain
    username: alice
    password: ${KS_DEFINITELY_UNSET_VAR}
topics:
  - name: t
    format: json
    schema: x.json
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected error for undefined env var")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/config/ -run TestLoadExpandsEnvRefs -v`
Expected: FAIL — password is the literal `${KS_TEST_PASS}`, not `fromenv`.

- [ ] **Step 3: Implement env expansion**

In `internal/config/config.go`, add these imports: `"reflect"`, `"regexp"`, `"strings"`. Then add this code (above or below `Load`):

```go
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
	case reflect.Ptr:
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
```

Then in `Load`, after the `yaml.Unmarshal` block and before `return &cfg, nil`, add:

```go
	if err := expandEnvValue(reflect.ValueOf(&cfg).Elem()); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/config/ -run 'TestLoadExpandsEnvRefs|TestLoadMissingEnvRefErrors|TestLoadValid' -v`
Expected: PASS (all three — `TestLoadValid` confirms no regression).

- [ ] **Step 5: Commit**

```bash
git add internal/config/config.go internal/config/config_test.go
git commit -m "feat: resolve \${ENV_VAR} refs in config at load time"
```

---

## Task 3: Auth-coherence validation

**Files:**
- Modify: `internal/config/validate.go`
- Test: `internal/config/validate_test.go`

- [ ] **Step 1: Write the failing test**

Add to `internal/config/validate_test.go`:

```go
func TestValidateAuthRules(t *testing.T) {
	cfg := &Config{
		Broker: Broker{
			Brokers: []string{"localhost:9092"},
			SASL:    &SASLConfig{Mechanism: "bogus", Username: "", Password: ""}, // bad mechanism + missing creds
			TLS:     &TLSConfig{Enabled: true, CertFile: "only-cert.pem"},        // key missing
		},
		Registry: Registry{
			URL:  "http://localhost:8081",
			Auth: &RegistryAuth{Username: "u", Password: "p", Token: "t"}, // basic + token conflict
		},
		Topics: []Topic{{Name: "a", Format: "json", Schema: "x.json"}},
	}
	joined := strings.Join(errsToStrings(cfg.Validate()), "\n")
	for _, want := range []string{"mechanism", "username", "keyFile", "token"} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected an error mentioning %q; got:\n%s", want, joined)
		}
	}
}

func TestValidateAuthValidNoErrors(t *testing.T) {
	cfg := &Config{
		Broker: Broker{
			Brokers: []string{"localhost:9092"},
			SASL:    &SASLConfig{Mechanism: "plain", Username: "u", Password: "p"},
			TLS:     &TLSConfig{Enabled: true, CertFile: "c.pem", KeyFile: "k.pem"},
		},
		Registry: Registry{URL: "http://localhost:8081", Auth: &RegistryAuth{Token: "t"}},
		Topics:   []Topic{{Name: "a", Format: "json", Schema: "x.json"}},
	}
	if errs := cfg.Validate(); len(errs) != 0 {
		t.Errorf("expected no errors, got %v", errs)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/config/ -run TestValidateAuthRules -v`
Expected: FAIL — none of the auth messages are produced yet.

- [ ] **Step 3: Implement the checks**

In `internal/config/validate.go`, add a package-level set and append the checks inside `Validate()`, just before `return errs`:

```go
var saslMechanisms = map[string]bool{
	"plain": true, "scram-sha-256": true, "scram-sha-512": true,
}
```

```go
	if s := c.Broker.SASL; s != nil {
		if !saslMechanisms[s.Mechanism] {
			errs = append(errs, fmt.Errorf("broker.sasl.mechanism: %q is not supported (plain, scram-sha-256, scram-sha-512)", s.Mechanism))
		}
		if s.Username == "" || s.Password == "" {
			errs = append(errs, fmt.Errorf("broker.sasl: username and password are both required"))
		}
	}
	if t := c.Broker.TLS; t != nil {
		if (t.CertFile == "") != (t.KeyFile == "") {
			errs = append(errs, fmt.Errorf("broker.tls: certFile and keyFile must be set together"))
		}
	}
	if t := c.Registry.TLS; t != nil {
		if (t.CertFile == "") != (t.KeyFile == "") {
			errs = append(errs, fmt.Errorf("registry.tls: certFile and keyFile must be set together"))
		}
	}
	if a := c.Registry.Auth; a != nil {
		hasBasic := a.Username != "" || a.Password != ""
		if hasBasic && a.Token != "" {
			errs = append(errs, fmt.Errorf("registry.auth: use either username/password or token, not both"))
		}
	}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/config/ -v`
Expected: PASS (new auth tests + all existing config tests).

- [ ] **Step 5: Commit**

```bash
git add internal/config/validate.go internal/config/validate_test.go
git commit -m "feat: validate broker/registry auth config coherence"
```

---

## Task 4: `authconf` package — TLS + SASL builders

**Files:**
- Create: `internal/authconf/authconf.go`
- Create: `internal/authconf/authconf_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/authconf/authconf_test.go`:

```go
package authconf

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/harundurmus/kseed/internal/config"
)

func writeTestCA(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Unix(0, 0),
		NotAfter:              time.Unix(1<<31-1, 0),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBuildTLSConfig(t *testing.T) {
	if tc, err := BuildTLSConfig(nil); err != nil || tc != nil {
		t.Errorf("nil cfg: got (%v, %v), want (nil, nil)", tc, err)
	}
	if tc, err := BuildTLSConfig(&config.TLSConfig{Enabled: false}); err != nil || tc != nil {
		t.Errorf("disabled: got (%v, %v), want (nil, nil)", tc, err)
	}
	tc, err := BuildTLSConfig(&config.TLSConfig{Enabled: true, InsecureSkipVerify: true})
	if err != nil || tc == nil || !tc.InsecureSkipVerify {
		t.Errorf("insecure: got (%+v, %v)", tc, err)
	}
	ca := writeTestCA(t)
	tc, err = BuildTLSConfig(&config.TLSConfig{Enabled: true, CAFile: ca})
	if err != nil || tc == nil || tc.RootCAs == nil {
		t.Errorf("ca: got (%+v, %v), want RootCAs set", tc, err)
	}
	if _, err := BuildTLSConfig(&config.TLSConfig{Enabled: true, CAFile: "/no/such/ca.pem"}); err == nil {
		t.Error("expected error for missing CA file")
	}
}

func TestBuildSASLMechanism(t *testing.T) {
	if m, err := BuildSASLMechanism(nil); err != nil || m != nil {
		t.Errorf("nil: got (%v, %v), want (nil, nil)", m, err)
	}
	for _, mech := range []string{"plain", "scram-sha-256", "scram-sha-512"} {
		m, err := BuildSASLMechanism(&config.SASLConfig{Mechanism: mech, Username: "u", Password: "p"})
		if err != nil || m == nil {
			t.Errorf("%s: got (%v, %v), want non-nil mechanism", mech, m, err)
		}
	}
	if _, err := BuildSASLMechanism(&config.SASLConfig{Mechanism: "bogus", Username: "u", Password: "p"}); err == nil {
		t.Error("expected error for unknown mechanism")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/authconf/ -v`
Expected: FAIL — package/functions do not exist.

- [ ] **Step 3: Implement the package**

Create `internal/authconf/authconf.go`:

```go
// Package authconf turns config TLS/SASL/auth blocks into the concrete types
// the franz-go clients want. Shared by the Kafka sink and the registry client
// so the wiring lives in one tested place.
package authconf

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// BuildTLSConfig returns a *tls.Config for cfg, or (nil, nil) when TLS is not
// enabled. Loads an optional CA for server verification and an optional client
// cert/key pair for mTLS.
func BuildTLSConfig(cfg *config.TLSConfig) (*tls.Config, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}
	tc := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}
	if cfg.CAFile != "" {
		pemBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file %s: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no certificates found in CA file %s", cfg.CAFile)
		}
		tc.RootCAs = pool
	}
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	return tc, nil
}

// BuildSASLMechanism returns a sasl.Mechanism for cfg, or (nil, nil) when SASL
// is not configured. Errors on an unknown mechanism name.
func BuildSASLMechanism(cfg *config.SASLConfig) (sasl.Mechanism, error) {
	if cfg == nil || cfg.Mechanism == "" {
		return nil, nil
	}
	switch cfg.Mechanism {
	case "plain":
		return plain.Auth{User: cfg.Username, Pass: cfg.Password}.AsMechanism(), nil
	case "scram-sha-256":
		return scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha256Mechanism(), nil
	case "scram-sha-512":
		return scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("unknown SASL mechanism %q", cfg.Mechanism)
	}
}
```

- [ ] **Step 4: Run test + tidy modules**

Run: `go mod tidy && go test ./internal/authconf/ -v`
Expected: PASS. (`go mod tidy` promotes `sasl/plain` and `sasl/scram` to direct deps.)

- [ ] **Step 5: Commit**

```bash
git add internal/authconf/ go.mod go.sum
git commit -m "feat: authconf package — build tls.Config and sasl.Mechanism"
```

---

## Task 5: Wire auth into the Kafka sink

**Files:**
- Modify: `internal/sink/kafka/kafka.go:19-26` (`New`)
- Modify: `internal/cli/seed.go:29`
- Modify: `internal/runner/integration_test.go:37`

- [ ] **Step 1: Update `kafka.New`**

In `internal/sink/kafka/kafka.go`, add imports `"github.com/harundurmus/kseed/internal/authconf"` and `"github.com/harundurmus/kseed/internal/config"`, then replace `New` (lines 19-26) with:

```go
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
```

- [ ] **Step 2: Update the seed command call site**

In `internal/cli/seed.go:29`, change:

```go
				s, err := kafka.New(cfg.Broker.Brokers)
```

to:

```go
				s, err := kafka.New(cfg.Broker.Brokers, cfg.Broker.TLS, cfg.Broker.SASL)
```

- [ ] **Step 3: Update the integration-test call site**

In `internal/runner/integration_test.go:37`, change:

```go
	s, err := skafka.New([]string{broker})
```

to:

```go
	s, err := skafka.New([]string{broker}, nil, nil)
```

- [ ] **Step 4: Build everything (incl. the integration tag)**

Run: `go build ./... && go vet -tags=integration ./internal/runner/`
Expected: no output (compiles cleanly, including the build-tagged integration test).

- [ ] **Step 5: Run the sink package + full unit suite**

Run: `go test ./...`
Expected: PASS (integration test is skipped — it is build-tagged `integration`).

- [ ] **Step 6: Commit**

```bash
git add internal/sink/kafka/kafka.go internal/cli/seed.go internal/runner/integration_test.go
git commit -m "feat: wire tls/sasl into kafka sink"
```

---

## Task 6: Wire auth into the registry client

**Files:**
- Modify: `internal/registry/registry.go:19-25` (`New`)
- Modify: `internal/cli/seed.go:40`

- [ ] **Step 1: Update `registry.New`**

In `internal/registry/registry.go`, add imports `"github.com/harundurmus/kseed/internal/authconf"` and `"github.com/harundurmus/kseed/internal/config"`, then replace `New` (lines 19-25) with:

```go
// New connects to the schema registry at url with optional TLS and auth.
func New(url string, tlsCfg *config.TLSConfig, auth *config.RegistryAuth) (*Client, error) {
	opts := []sr.ClientOpt{sr.URLs(url)}

	tc, err := authconf.BuildTLSConfig(tlsCfg)
	if err != nil {
		return nil, err
	}
	if tc != nil {
		opts = append(opts, sr.DialTLSConfig(tc))
	}

	if auth != nil {
		if auth.Token != "" {
			opts = append(opts, sr.BearerToken(auth.Token))
		} else if auth.Username != "" || auth.Password != "" {
			opts = append(opts, sr.BasicAuth(auth.Username, auth.Password))
		}
	}

	cl, err := sr.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("schema registry client (%s): %w", url, err)
	}
	return &Client{cl: cl, cache: map[string]int{}}, nil
}
```

- [ ] **Step 2: Update the seed command call site**

In `internal/cli/seed.go:40`, change:

```go
					rc, err := registry.New(cfg.Registry.URL)
```

to:

```go
					rc, err := registry.New(cfg.Registry.URL, cfg.Registry.TLS, cfg.Registry.Auth)
```

- [ ] **Step 3: Build + run the full unit suite**

Run: `go build ./... && go test ./...`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add internal/registry/registry.go internal/cli/seed.go
git commit -m "feat: wire tls/basic/token auth into registry client"
```

---

## Task 7: Update `init` scaffold with commented auth blocks

**Files:**
- Modify: `internal/cli/initcmd.go:10-27` (`scaffold`)
- Test: `internal/cli/initcmd_test.go`

- [ ] **Step 1: Inspect the existing scaffold test**

Run: `go test ./internal/cli/ -run Init -v`
Expected: PASS (establish the baseline before editing).

- [ ] **Step 2: Add a failing assertion for the new content**

Add to `internal/cli/initcmd_test.go` a test that the scaffold mentions the auth blocks (adapt the file-writing pattern already used in that test file — write to `t.TempDir()`, run the command, read the file):

```go
func TestInitScaffoldMentionsAuth(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seed.yaml")
	if err := writeScaffold(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"sasl:", "tls:", "${KAFKA_PASSWORD}"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("scaffold missing %q", want)
		}
	}
}
```

Ensure `initcmd_test.go` imports `"os"`, `"path/filepath"`, `"strings"`, `"testing"` (add any missing).

- [ ] **Step 3: Run test to verify it fails**

Run: `go test ./internal/cli/ -run TestInitScaffoldMentionsAuth -v`
Expected: FAIL — scaffold has no `sasl:`/`tls:` lines.

- [ ] **Step 4: Update the scaffold string**

In `internal/cli/initcmd.go`, replace the `scaffold` const (lines 10-27) with:

```go
const scaffold = `broker:
  brokers: ["localhost:9092"]
  # Authenticated/encrypted brokers (Confluent Cloud, MSK, ...): uncomment below.
  # Use ${ENV_VAR} for secrets — they are resolved at load time, never stored.
  # tls:
  #   enabled: true
  #   caFile: ./ca.pem            # optional
  #   insecureSkipVerify: false
  # sasl:
  #   mechanism: plain            # plain | scram-sha-256 | scram-sha-512
  #   username: ${KAFKA_USER}
  #   password: ${KAFKA_PASSWORD}
# registry:
#   url: "http://localhost:8081"  # required only for avro/protobuf
#   # tls: { enabled: true }
#   # auth:                        # basic OR token, not both
#   #   username: ${SR_USER}
#   #   password: ${SR_PASSWORD}
#   #   token: ${SR_TOKEN}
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
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test ./internal/cli/ -v`
Expected: PASS (new test + existing init test — the scaffold still parses; commented lines are inert YAML).

- [ ] **Step 6: Commit**

```bash
git add internal/cli/initcmd.go internal/cli/initcmd_test.go
git commit -m "feat: init scaffold documents tls/sasl/registry auth blocks"
```

---

## Task 8: CI workflow + golangci-lint config

**Files:**
- Create: `.golangci.yml`
- Create: `.github/workflows/ci.yml`

- [ ] **Step 1: Create the linter config**

Create `.golangci.yml`:

```yaml
version: "2"
linters:
  enable:
    - errcheck
    - govet
    - ineffassign
    - staticcheck
    - unused
```

- [ ] **Step 2: Verify lint passes locally**

Run: `golangci-lint run ./...`
Expected: no issues. (If `golangci-lint` is not installed: `go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest`, then re-run. If a real lint issue surfaces, fix the flagged code — do not weaken the config.)

- [ ] **Step 3: Create the CI workflow**

Create `.github/workflows/ci.yml`:

```yaml
name: CI

on:
  push:
  pull_request:

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version: "1.25"
      - name: Build
        run: go build ./...
      - name: Unit tests
        run: go test ./...
      - name: Lint
        uses: golangci/golangci-lint-action@v6
        with:
          version: latest

  integration:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version: "1.25"
      - name: Integration tests (Redpanda via testcontainers)
        run: go test -tags=integration ./internal/runner/...
```

- [ ] **Step 4: Validate the workflow YAML locally**

Run: `python3 -c "import yaml,sys; yaml.safe_load(open('.github/workflows/ci.yml')); yaml.safe_load(open('.golangci.yml')); print('yaml ok')"`
Expected: `yaml ok`

- [ ] **Step 5: Commit**

```bash
git add .golangci.yml .github/workflows/ci.yml
git commit -m "ci: github actions build+unit+lint, separate integration job"
```

---

## Task 9: README

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Write the README**

Replace `README.md` with:

````markdown
# kseed

Schema-aware fake-data seeder for Kafka. Point it at a schema (example JSON,
JSON Schema, Avro, or Protobuf), describe how many records you want in a
`seed.yaml`, and kseed generates realistic data and produces it to your broker —
registering Avro/Protobuf schemas in the Schema Registry as it goes.

## Install

```bash
go install github.com/harundurmus/kseed/cmd/kseed@latest
```

## Quick start

```bash
kseed init                 # writes a starter seed.yaml
$EDITOR seed.yaml          # point it at your broker + schema
kseed validate seed.yaml   # check config + schemas without touching the broker
kseed seed seed.yaml       # generate and produce
```

## Commands

| Command | Description |
|---------|-------------|
| `kseed init [file]` | Write a starter `seed.yaml` (default `seed.yaml`). |
| `kseed validate <file>` | Validate config and schemas offline (no broker connection). |
| `kseed seed <file>` | Generate fake data and produce it to Kafka. |

`seed` flags: `--seed <n>` (deterministic generation seed, default 1),
`--dry-run` (print messages instead of producing), `--max-errors <n>`
(per-message errors tolerated before aborting a topic).

Exit codes: `0` success, `1` config/setup error, `2` one or more topics failed.

## seed.yaml reference

```yaml
broker:
  brokers: ["localhost:9092"]
  tls:                            # optional — omit for plaintext
    enabled: true
    caFile: ./ca.pem              # optional: verify server cert against this CA
    certFile: ./client.pem        # optional: client cert for mTLS (with keyFile)
    keyFile: ./client.key
    insecureSkipVerify: false     # skip server verification (unsafe)
  sasl:                           # optional
    mechanism: plain              # plain | scram-sha-256 | scram-sha-512
    username: ${KAFKA_USER}
    password: ${KAFKA_PASSWORD}

registry:                         # required only for avro / protobuf
  url: "https://schema-registry.example.com"
  tls: { enabled: true }
  auth:                           # optional — basic OR token, not both
    username: ${SR_USER}
    password: ${SR_PASSWORD}
    # token: ${SR_TOKEN}

topics:
  - name: orders
    format: json                  # json | json-schema | avro | protobuf
    schema: ./schemas/order.json
    create: true                  # create the topic if missing
    partitions: 3
    count: 1000                   # 0 = infinite stream
    rate: "50/s"                  # "<n>/s|m|h"; empty = unthrottled
    key: "{{ .customerId }}"      # message-key template over generated fields
    fields:                       # per-field overrides
      status:   { oneof: ["NEW", "PAID", "SHIPPED"] }
      amount:   { faker: price, min: 10, max: 5000 }
      currency: { const: "TRY" }
```

### Secrets

Any string value may reference an environment variable with `${VAR}`. References
are resolved when the config loads, so secrets never live in the file. A
reference to an undefined variable is an error.

```bash
export KAFKA_USER=alice
export KAFKA_PASSWORD=...
kseed seed seed.yaml
```

## Supported schema formats

Example JSON, JSON Schema, Avro (`.avsc`), Protobuf (`.proto`). Avro and
Protobuf are produced in Confluent wire format and registered in the Schema
Registry.
````

- [ ] **Step 2: Sanity-check rendering**

Run: `head -40 README.md`
Expected: the new content prints (no leftover old text).

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs: README with install, usage, config + secrets reference"
```

---

## Final verification

- [ ] **Step 1: Full build + unit suite + lint**

Run: `go build ./... && go test ./... && golangci-lint run ./...`
Expected: build clean, all unit tests PASS, no lint issues.

- [ ] **Step 2: Integration test (requires Docker)**

Run: `go test -tags=integration ./internal/runner/...`
Expected: PASS (spins up Redpanda via testcontainers). Skip if Docker is unavailable locally — CI runs it.

- [ ] **Step 3: Smoke-test the CLI end to end**

Run:
```bash
go run ./cmd/kseed init /tmp/ks-smoke.yaml && go run ./cmd/kseed validate /tmp/ks-smoke.yaml
```
Expected: `✓ wrote /tmp/ks-smoke.yaml` then a validation result (it will report the missing `./schemas/order.json` — that is expected for the scaffold; the point is the auth blocks parse and validation runs).

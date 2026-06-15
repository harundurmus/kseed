# kseed

**Schema-aware fake-data seeder for Kafka.** Point it at a schema (example JSON,
JSON Schema, Avro, or Protobuf), describe how many records you want in a
`seed.yaml`, and kseed generates realistic data and produces it to your broker —
registering Avro/Protobuf schemas in the Schema Registry as it goes.

Use it to fill a topic with believable test data instead of hand-writing fake
JSON, so you can demo, load-test, or develop against a populated Kafka.

---

## How it works

kseed is a five-stage pipeline. Each stage is decoupled by a format-agnostic
**intermediate representation (IR)** — a normalized field tree — so the generator
never sees format-specific details.

```
  schema   →   parse   →   generate   →   encode   →   produce
 (your      (build the   (make fake    (serialize   (send to
  schema)    IR tree)     values)       to bytes)    Kafka)
```

1. **schema** — you give it a schema in one of four formats.
2. **parse** — a parser turns that schema into the IR (`internal/parsers/`).
   Whatever format comes in, the rest of the code sees the same IR.
3. **generate** — values are produced from the IR (`internal/generator`). It
   infers meaning from field *names* (a field called `email` gets a real-looking
   fake email) and applies your per-field overrides. Pass `--seed` for
   deterministic output.
4. **encode** — the value is serialized to wire bytes (`internal/encoders/`).
   JSON is plain JSON; Avro/Protobuf use Confluent wire format and register the
   schema in the Schema Registry to get an ID.
5. **produce** — the bytes are written to Kafka (`internal/sink/kafka`).

Everything about a run is driven by a single `seed.yaml` file.

---

## Getting started (step by step)

> Prerequisites: Go 1.25+ installed. Docker is only needed for the end-to-end demo.

### 1. Build it

With the included Makefile:

```bash
make build        # produces the ./kseed binary
```

Or directly with Go:

```bash
go build -o kseed ./cmd/kseed
```

### 2. Create a starter config

```bash
make run ARGS="init"      # or: ./kseed init
```

This writes a `seed.yaml` in the current directory with a commented example.

> **Heads up:** the starter `seed.yaml` points `schema:` at `./schemas/order.json`,
> which is just a placeholder path — that file doesn't exist yet. Either drop your
> own schema there, or point it at the sample schema shipped with the repo:
>
> ```yaml
> topics:
>   - name: orders
>     format: json
>     schema: ./testdata/order.json   # <- use the bundled sample to try it out
> ```

### 3. Validate (offline, no broker needed)

```bash
make run ARGS="validate seed.yaml"    # or: ./kseed validate seed.yaml
```

This checks your config and schemas **without connecting to any broker**. A clean
run prints:

```
✓ config valid
```

If something is wrong, it tells you exactly what — e.g. a missing schema file:

```
✗ topics[0].schema: open ./schemas/order.json: no such file or directory
```

Fix the path (see the heads-up above) and re-run until you see `✓ config valid`.

### 4. Seed (produce to Kafka)

This step needs a **running Kafka broker** at the address in `seed.yaml`
(`localhost:9092` by default).

```bash
make run ARGS="seed seed.yaml"        # or: ./kseed seed seed.yaml
```

No broker yet? Use the demo below — it spins one up for you.

---

## Try it end-to-end with the local demo (Docker)

Run kseed against a real (containerized) broker on your machine with zero setup.
The script builds kseed, starts a single-node Redpanda in Docker, seeds JSON,
reads a few messages back, then cleans up. **Requires Docker running.**

```bash
make demo                        # convenience wrapper, or call the script directly:
./scripts/local-demo.sh          # interactive: asks for topic/count/port (defaults provided)
./scripts/local-demo.sh -y       # no prompts, use defaults, remove the container at the end
./scripts/local-demo.sh --keep   # leave Redpanda running afterwards to poke at with rpk
```

While `--keep` is in effect, inspect the data with:

```bash
docker exec kseed-local-redpanda rpk topic consume orders --offset start --num 5
docker rm -f kseed-local-redpanda   # remove it when done
```

---

## Running from an IDE (GoLand / VS Code)

kseed is a CLI, so running the binary with **no arguments** just prints the help
screen and exits `0` — that's expected, not an error. To actually do something,
set the program arguments in your run configuration:

- **Program arguments:** `validate seed.yaml` (or `seed seed.yaml`, `init`, …)
- **Working directory:** the project root, so relative paths like
  `./testdata/order.json` resolve correctly.

---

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

---

## Make targets

| Target | What it does |
|--------|--------------|
| `make build` | Build the `./kseed` binary. |
| `make run ARGS="…"` | Build, then run the CLI with the given arguments. |
| `make init` | Write a starter `seed.yaml`. |
| `make validate FILE=seed.yaml` | Validate a config offline. |
| `make seed FILE=seed.yaml` | Generate and produce to Kafka. |
| `make demo` | End-to-end demo (Redpanda in Docker). |
| `make test` | Unit tests. |
| `make test-integration` | Integration tests (needs Docker). |
| `make lint` | Run `golangci-lint`. |
| `make help` | List all targets. |

---

## `seed.yaml` reference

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
      status:   { oneof: ["NEW", "PAID", "SHIPPED"] }   # pick one at random
      amount:   { faker: price, min: 10, max: 5000 }    # fake price in a range
      currency: { const: "TRY" }                        # always this value
```

The `fields:` block is how you override the generator's automatic guesses:
pin a value (`const`), choose from a set (`oneof`), force a faker, or bound a
number with `min`/`max`.

### Secrets

Any string value may reference an environment variable with `${VAR}`. References
are resolved when the config loads, so secrets never live in the file. A
reference to an undefined variable is an error.

```bash
export KAFKA_USER=alice
export KAFKA_PASSWORD=...
kseed seed seed.yaml
```

---

## Install

```bash
go install github.com/harundurmus/kseed/cmd/kseed@latest
```

## Supported schema formats

Example JSON, JSON Schema, Avro (`.avsc`), Protobuf (`.proto`). Avro and
Protobuf are produced in Confluent wire format and registered in the Schema
Registry.

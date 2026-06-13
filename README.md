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

## Local demo (Docker)

Try kseed end-to-end on your machine with no real broker. Requires Docker running.
The script builds kseed from source, starts a single-node Redpanda in Docker,
seeds JSON, reads a few messages back, then cleans up.

```bash
./scripts/local-demo.sh         # interactive: asks for topic/count/port (defaults provided)
./scripts/local-demo.sh -y      # no prompts, use defaults, remove the container at the end
./scripts/local-demo.sh --keep  # leave Redpanda running afterwards to poke at with rpk
```

While `--keep` is in effect, inspect the data with:

```bash
docker exec kseed-local-redpanda rpk topic consume orders --offset start --num 5
docker rm -f kseed-local-redpanda   # remove it when done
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

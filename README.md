# benthos-custom-plugins

[![CI](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml/badge.svg)](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml)

A custom [Redpanda Connect](https://github.com/redpanda-data/connect) / Benthos input, built for a demo.

`nats_jetstream_nak_delay` is based on the upstream `nats_jetstream` input. It adds:

- **NAK delay with exponential backoff.** A message that fails processing is NAKed with a delay instead of being redelivered straight away. The delay can grow on every redelivery.
- **NAK delay until a header's timestamp.** A message can carry the unix time until which a failed delivery is held.
- **Stream auto-create.** The stream is created on start if it doesn't exist, so there's no `nats stream add`.
- **Consumer auto-update.** An existing durable consumer whose `max_ack_pending` or `ack_wait` changed is updated on start. Without this, subscribing would fail.
- **Tracing** with `extract_tracing_map`.

## Configuration

| Field | Default | Description |
|---|---|---|
| `urls` | | NATS server URLs |
| `subject` | | Subject to consume from (wildcards allowed). Optional with `bind` |
| `stream` | | Stream to consume from |
| `durable` | | Durable consumer name |
| `queue` | | Queue group to share a push consumer between instances |
| `bind` | `false` | Bind to an existing consumer. Pull consumers are detected |
| `deliver` | `all` | `all`, `last`, `last_per_subject` or `new` |
| `ack_wait` | `30s` | How long NATS waits for an ack |
| `max_ack_pending` | `1024` | Unacked messages before NATS pauses delivery |
| `create_if_not_exists` | `false` | Create `stream` on `subject` when missing |
| `num_replicas` | `1` | Replicas of a created stream |
| `storage_type` | `file` | `file` or `memory` storage for a created stream |
| `max_bytes` | `1GiB` | Size limit of a created stream (`0` or less is unlimited) |
| `max_age` | `336h` | Message age limit of a created stream (`0s` is unlimited) |
| `nak_delay` | `0s` | Delay before the first redelivery of a failed message |
| `nak_backoff_multiplier` | `1` | Delay is `nak_delay × multiplier^(nats_num_delivered-1)`. `1` is fixed, `2` doubles |
| `nak_max_delay` | `0s` | Cap on the backed off delay (`0s` is no cap) |
| `nak_delay_until_header` | `nak_delay_until` | Header holding a unix timestamp (seconds) until which a failed message is held. It overrides the backoff. A missing, invalid or past timestamp falls back to it |
| `extract_tracing_map` | | Bloblang mapping that extracts a tracing span from the message |

Each message gets `nats_subject`, `nats_sequence_stream`, `nats_sequence_consumer`, `nats_num_delivered`, `nats_num_pending`, `nats_domain` and `nats_timestamp_unix_nano` as metadata, plus every header.

## Run the demo

```sh
docker run -d --name demo-nats -p 4222:4222 nats:2.12-alpine -js

go build -o bin/benthos . && ./bin/benthos -c config.yaml
```

[`config.yaml`](config.yaml) creates the `DEMO` stream on `demo.>`. It NAKs failures after 5s, doubles the delay each time, and caps it at 1m. In another terminal:

```sh
nats pub demo.a '{"ok":1}'          # processed and acked
nats pub demo.b 'please fail'       # redelivered after 5s, 10s, 20s, 40s, 1m, 1m...
nats pub demo.c 'fail' -H "nak_delay_until:$(( $(date +%s) + 30 ))"  # held 30s, then backs off
```

The log shows each delivery with its `nats_num_delivered`.

## Tests

```sh
go test ./...                               # unit tests
go test -tags integration -v ./test/        # integration tests, needs Docker
```

[godog](https://github.com/cucumber/godog) runs the scenarios in [`test/features/nak_delay.feature`](test/features/nak_delay.feature) against the example pipeline [`test/pipelines/nak_delay.yaml`](test/pipelines/nak_delay.yaml). That pipeline uses `nak_delay: 1s` with multiplier `2`, and messages containing "fail" fail on their first three deliveries. [testcontainers](https://golang.testcontainers.org/modules/nats/) starts NATS, so nothing else needs to be set up.

| Scenario | Checks |
|---|---|
| Stream auto-create | The input creates `DEMO` on `demo.>` |
| Consumer auto-update | A consumer created with `max_ack_pending: 10` ends up with the pipeline's `100` |
| Successful message | Processed after 1 delivery |
| Exponential backoff | 4 deliveries, at least 1s, 2s and 4s apart |
| `nak_delay_until` header | The 2nd delivery comes at least 4s after the 1st, overriding the backoff |

The test builds the stream in-process. It takes the pipeline file's `input` and `processors`, then replaces the output with a function that records every delivery. That function returns the processing error, so the input NAKs the message, the same way `reject_errored` does in `config.yaml`.

To run one scenario:

```sh
go test -tags integration -v ./test/ -run 'TestFeatures/Redeliveries'
```

## CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every pull request and on every push to `main`:

- **build:** gofmt, `go mod tidy`, vet, unit tests with `-race`, the binary build, and `benthos lint` of `config.yaml`. The Linux binary is uploaded as an artifact.
- **integration:** the godog scenarios, with NATS in testcontainers.

## How a custom input works

1. Define a `service.ConfigSpec`.
2. In `init()`, call `service.MustRegisterInput` with a constructor.
3. Implement `Connect`, `Read` and `Close`. `Read` returns the message and an `AckFunc`, and the `AckFunc` is where the delayed NAK happens.
4. Blank-import the package in `main.go`, then call `service.RunCLI`.

## License

Apache 2.0. Based on `internal/impl/nats/input_jetstream.go` in redpanda-data/connect, © Redpanda Data, Inc.

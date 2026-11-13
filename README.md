# benthos-custom-plugins

[![CI](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml/badge.svg)](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml)

A custom [Redpanda Connect](https://github.com/redpanda-data/connect) / Benthos input, built for a demo.

`nats_jetstream_nak_delay` is based on the upstream `nats_jetstream` input. It adds:

- **NAK until a header's timestamp.** A failed message that carries a future `nak_delay_until` unix time is NAKed with a delay up to that time. Otherwise the input falls back to a fixed `nak_delay`.
- **Stream auto-create.** The stream is created on start if it doesn't exist, so there's no `nats stream add`.
- **Consumer auto-update.** An existing durable consumer whose `max_ack_pending` or `ack_wait` changed is updated on start. Without this, subscribing would fail.
- **Tracing** with `extract_tracing_map`.

## Retries with backoff

The input has no backoff setting: the pipeline decides the backoff. [`config/pipeline.yaml`](config/pipeline.yaml) uses the same pattern as readings-digestor:

```mermaid
flowchart LR
    pub([demo.in]) --> in[nats_jetstream_nak_delay]
    in --> due{"nak_delay_until\nreached?"}
    due -- no --> nak["reject → NAK until\nnak_delay_until"] --> in
    due -- yes --> work[process]
    work -- ok --> done([done.demo])
    work -- failed, retries left --> retry["nats_jetstream → demo.retry\nnum_retries + 1\nnak_delay_until = now + backoff"] --> in
    work -- failed, no retries left --> dead([dead.demo])
```

1. A failed message is republished to `demo.retry` with two headers: `num_retries`, and `nak_delay_until = now + backoff(num_retries)`. The original is then acked.
2. The input receives the retry straight away. The pipeline sees that the time hasn't come, skips the work, and the `reject` output NAKs it. The input turns that NAK into `NakWithDelay` until `nak_delay_until`.
3. When it's due, the work runs again. After `MAX_RETRIES` it goes to the dead letter.

The backoff is a Bloblang mapping, so linear, exponential or anything else is a config change:

| Env | Default | |
|---|---|---|
| `RETRY_BACKOFF` | `exponential` | `exponential` is `RETRY_INTERVAL × 2^(n-1)`; `linear` is `RETRY_INTERVAL × n` |
| `RETRY_INTERVAL` | `5` | First delay, in seconds |
| `MAX_RETRY_INTERVAL` | `60` | Cap, in seconds |
| `MAX_RETRIES` | `5` | Retries before the dead letter |
| `SUCCESS_RATE` | `0.3` | Chance that the simulated work succeeds, for any message other than `fail` and `flaky` |
| `LOG_LEVEL` | `DEBUG` | `DEBUG` shows each ack and delayed NAK; `INFO` only the retries |

This works for any source, Kafka included, because the retry lives in NATS rather than in the source. The retry count is a header you own, so a redelivery after an ack-wait timeout or a restart doesn't count as a retry.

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
| `nak_delay_until_header` | `nak_delay_until` | Header holding a unix timestamp (seconds) until which a failed message is held |
| `nak_delay` | `0s` | Delay used when that header is missing, invalid or in the past |
| `extract_tracing_map` | | Bloblang mapping that extracts a tracing span from the message |

Each message gets `nats_subject`, `nats_sequence_stream`, `nats_sequence_consumer`, `nats_num_delivered`, `nats_num_pending`, `nats_domain` and `nats_timestamp_unix_nano` as metadata, plus every header.

## Run the demo

```sh
docker run -d --name demo-nats -p 4222:4222 nats:2.12-alpine -js
go build -o bin/benthos ./cmd/benthos

./bin/benthos run -w config/pipeline.yaml   # -w reloads it when the file changes
# or: RETRY_BACKOFF=linear RETRY_INTERVAL=2 ./bin/benthos run -w config/pipeline.yaml
```

In a second terminal, [`config/producer.yaml`](config/producer.yaml) publishes `order 1`, `order 2`, … every 2s (`PRODUCE_INTERVAL`):

```sh
./bin/benthos run config/producer.yaml
```

Each order succeeds 30% of the time (`SUCCESS_RATE`), so the pipeline log shows retries getting slower, then a success or the dead letter:

```text
WARN  retry 1 of "order 3" in 5s: simulated failure
WARN  retry 2 of "order 3" in 10s: simulated failure
INFO  processed "order 3" after 2 retries
...
ERROR giving up on "order 7" after 5 retries: simulated failure
```

With `-w`, an edit to `config/pipeline.yaml` (say, the `.or(0.3)` default of `SUCCESS_RATE`, or the backoff mapping) is applied without a restart. Env vars are read at start, so change the defaults in the file instead.

To publish by hand, or watch the results:

```sh
nats sub '*.demo'               # watch done.demo and dead.demo
nats pub demo.in flaky          # fails 3 times, then processed after 3 retries
nats pub demo.in 'please fail'  # retried after 5s, 10s, 20s, 40s, 60s, then dead lettered
```

## Tests

```sh
go test ./...                               # unit tests
go test -tags integration -v ./test/        # integration tests, needs Docker
```

[godog](https://github.com/cucumber/godog) runs [`test/features/retries.feature`](test/features/retries.feature) against the real [`config/pipeline.yaml`](config/pipeline.yaml). The scenarios set short env values, such as `RETRY_INTERVAL=1` and `MAX_RETRIES=3`. [testcontainers](https://golang.testcontainers.org/modules/nats/) starts NATS, and the test watches `done.demo`, `dead.demo` and `demo.retry`.

| Scenario | Checks |
|---|---|
| Stream auto-create | The input creates `DEMO` on `demo.>` |
| Consumer auto-update | A consumer created with `max_ack_pending: 10` ends up with `1024` |
| Success | `hello` reaches `done.demo` with 0 retries |
| Exponential backoff | Retries scheduled 1s, 2s, 4s apart, then dead lettered after 3 |
| Linear backoff | Retries scheduled 1s, 2s, 3s apart, then dead lettered after 3 |
| Cap | With `MAX_RETRY_INTERVAL=2`: 1s, 2s, 2s |
| Flaky message | `flaky` reaches `done.demo` after 3 retries |

To run one scenario:

```sh
go test -tags integration -v ./test/ -run 'TestFeatures/Linear'
```

## CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every pull request and on every push to `main`:

- **build:** gofmt, `go mod tidy`, vet, unit tests with `-race`, the binary build, and `benthos lint` of both configs. The Linux binary is uploaded as an artifact.
- **integration:** the godog scenarios, with NATS in testcontainers.

## How a custom input works

1. Define a `service.ConfigSpec`.
2. In `init()`, call `service.MustRegisterInput` with a constructor.
3. Implement `Connect`, `Read` and `Close`. `Read` returns the message and an `AckFunc`, and the `AckFunc` is where the delayed NAK happens.
4. Blank-import the package in [`cmd/benthos/main.go`](cmd/benthos/main.go), then call `service.RunCLI`.

## License

Apache 2.0. Based on `internal/impl/nats/input_jetstream.go` in redpanda-data/connect, © Redpanda Data, Inc.

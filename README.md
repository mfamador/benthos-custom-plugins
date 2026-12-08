# benthos-custom-plugins

[![CI](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml/badge.svg)](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml)

A custom [Redpanda Connect](https://github.com/redpanda-data/connect) / Benthos input, built for a demo.

`nats_jetstream_nak_delay` is based on the upstream `nats_jetstream` input, which NAKs a failed message with no delay, so it's redelivered straight away. The core `nats` input has a `nak_delay`, but one fixed delay for every message. This input adds:

- **NAK until a header's timestamp.** A failed message that carries a future `nak_delay_until` unix time is NAKed with a delay up to that time. Otherwise the input falls back to `nak_delay`.
- **Backoff from the delivery count.** With `nak_backoff: linear` or `exponential`, that `nak_delay` grows with JetStream's delivery count, up to `nak_delay_max`. A pipeline only has to reject.
- **Backoff in Bloblang.** `nak_backoff_bloblang` returns the delay for any shape: it sees the message, its headers and `nats_num_delivered`.
- **Stream auto-create, with limits.** The stream is created on start if it doesn't exist, with `max_bytes`, `max_age`, `storage_type` and `num_replicas`. Upstream's `create_stream` (since 4.84) sets only the name and subjects, so its streams have no size or age limit.
- **Consumer auto-update.** An existing durable consumer whose `max_ack_pending` or `ack_wait` changed is updated on start. Without this, subscribing would fail.
- **Tracing** with `extract_tracing_map`.

## Retries with backoff

The input has no backoff setting: the pipeline decides the backoff. [`config/pipeline.yaml`](config/pipeline.yaml) uses the pattern our services use at Anova:

```mermaid
flowchart LR
    prod["producer.yaml<br/>order N every 2s"] --> pub([demo.in])
    pub --> in[nats_jetstream_nak_delay]
    in --> due{"nak_delay_until<br/>reached?"}
    due -- no --> nak["reject → NAK until<br/>nak_delay_until"] --> in
    due -- yes --> work["simulated work<br/>succeeds SUCCESS_RATE of the time"]
    work -- ok --> done([done.demo → DONE])
    done --> fin["done.yaml<br/>logs, then drops"]
    work -- failed, retries left --> retry["nats_jetstream → demo.retry<br/>num_retries + 1<br/>nak_delay_until = now + backoff"] --> in
    work -- failed, no retries left --> dead([dead.demo → DEAD])
    dead --> dlq["dlq.yaml<br/>nats_jetstream_nak_delay<br/>holds REDRIVE_AFTER"]
    dlq -- redrives left --> pub
    dlq -- no redrives left --> parked([parked, kept in DEAD])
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
| `REDRIVE_AFTER` | `30` | Seconds a dead letter waits before [`config/dlq.yaml`](config/dlq.yaml) redrives it |
| `MAX_REDRIVES` | `1` | Redrives before a dead letter is parked (`config/dlq.yaml`) |
| `SUCCESS_RATE` | `0.3` | Chance that the simulated work succeeds, for any message other than `fail` and `flaky` |
| `LOG_LEVEL` | `DEBUG` | `DEBUG` shows each ack and delayed NAK; `INFO` only the retries |

This works for any source, Kafka included, because the retry lives in NATS rather than in the source. The retry count is a header you own, so a redelivery after an ack-wait timeout or a restart doesn't count as a retry.

## Retries with backoff, with only the input

[`config/pipeline-reject.yaml`](config/pipeline-reject.yaml) gets the same result without republishing anything. A failed message is rejected, and the input NAKs it after `nak_delay`, grown by `nak_backoff` with JetStream's delivery count of the message (`nats_num_delivered`). The pipeline routes on that count: below `MAX_RETRIES` it rejects, then it dead letters.

```yaml
input:
  nats_jetstream_nak_delay:
    nak_delay: 5s
    nak_backoff: exponential   # 5s, 10s, 20s, …
    nak_delay_max: 60s
```

Or any shape, in Bloblang. The expression sees the message and its metadata, so the delay can depend on a header too:

```yaml
    nak_backoff_bloblang: |
      root = if @priority == "high" { 1 } else { [5 * 2.pow(@nats_num_delivered.number() - 1), 60].min() }
```

The order is: a future `nak_delay_until` header, then `nak_backoff_bloblang`, then `nak_backoff`. `nak_delay_max` caps the last two.

| | `pipeline.yaml` | `pipeline-reject.yaml` |
|---|---|---|
| Backoff | Bloblang in the pipeline: any shape, changed live with `-w` | Input config: `constant`, `linear`, `exponential`, or Bloblang in `nak_backoff_bloblang` |
| Retry count | `num_retries` header the pipeline owns | JetStream's delivery count |
| Per retry | Republish to `demo.retry` and ack | NAK with a delay |
| Counts as a retry | Only a failure | Also a redelivery after `ack_wait` or a crash |

It reads the same `demo.>` subjects, stream and durable as `pipeline.yaml`, with the same env vars, and dead letters to `dead.demo` and completes to `done.demo`. So the producer, `dlq.yaml` and `done.yaml` serve both pipelines. Run one of the two at a time.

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
| `nak_backoff` | `constant` | How `nak_delay` grows with the delivery count: `constant`, `linear` (× n) or `exponential` (× 2^(n-1)) |
| `nak_backoff_bloblang` | | Bloblang that returns the delay, in seconds or as a duration string (`"90s"`). It sees the message and its metadata, replaces `nak_backoff`, and falls back to it on an error |
| `nak_delay_max` | `0s` | Cap of that delay (`0s` is no cap) |
| `extract_tracing_map` | | Bloblang mapping that extracts a tracing span from the message |

Each message gets `nats_subject`, `nats_sequence_stream`, `nats_sequence_consumer`, `nats_num_delivered`, `nats_num_pending`, `nats_domain` and `nats_timestamp_unix_nano` as metadata, plus every header.

## Run the demo

```sh
docker run -d --name demo-nats -p 4222:4222 nats:2.12-alpine -js
go build -o bin/benthos ./cmd/benthos

./bin/benthos run -w config/pipeline.yaml   # -w reloads it when the file changes
# or: RETRY_BACKOFF=linear RETRY_INTERVAL=2 ./bin/benthos run -w config/pipeline.yaml
# or, with only the input (same stream, same producer): ./bin/benthos run config/pipeline-reject.yaml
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

With the defaults, a message is dead lettered only after 5 + 10 + 20 + 40 + 60 = 135s, and about 1 order in 8 gets there (0.7⁶), so the first one shows up after 2 to 3 minutes. `RETRY_INTERVAL=1 MAX_RETRIES=3` brings that down to about 15s.

With `-w`, an edit to `config/pipeline.yaml` (say, the `.or(0.3)` default of `SUCCESS_RATE`, or the backoff mapping) is applied without a restart. Env vars are read at start, so change the defaults in the file instead.

### Dead letters

In a third terminal, [`config/dlq.yaml`](config/dlq.yaml) redrives them. It creates the `DEAD` stream on `dead.>`, so start it before the first message is dead lettered. It uses the same input and the same trick: the main pipeline stamps each dead letter with `nak_delay_until = now + REDRIVE_AFTER`, and the input holds it until then. Then it goes back to `demo.in` without `num_retries`, for a fresh round of retries, with a `redrives` header. After `MAX_REDRIVES` it's parked: acked and logged, but kept in `DEAD`.

```sh
./bin/benthos run config/dlq.yaml
```

```text
ERROR giving up on "order 7" after 5 retries: simulated failure     # pipeline
WARN  redriving "order 7", redrive 1                                 # dlq, 30s later
...
ERROR parked "order 7" after 1 redrives                              # dlq
```

### Completed messages

[`config/done.yaml`](config/done.yaml) logs every message that reached `done.demo`, then drops it. It creates a `DONE` stream (kept 24h) and reads it with a durable consumer in a queue group: nothing is missed while it's down, and several instances share the messages.

```sh
./bin/benthos run config/done.yaml
```

```text
INFO  completed "order 4" after 1 retries, 0 redrives
INFO  completed "order 5" after 2 retries, 1 redrives
```

To publish by hand, or watch the results:

```sh
nats sub '*.demo'               # watch done.demo and dead.demo
nats stream view DEAD            # every dead letter so far, with the DEAD stream
nats stream get DEAD --last-for dead.demo   # the latest one
nats pub demo.in flaky          # fails 3 times, then processed after 3 retries
nats pub demo.in 'please fail'  # retried after 5s, 10s, 20s, 40s, 60s, then dead lettered
```

## Tests

```sh
go test ./...                               # unit tests
go test -tags integration -v ./test/        # integration tests, needs Docker
```

[godog](https://github.com/cucumber/godog) runs [`test/features/retries.feature`](test/features/retries.feature) against the real [`config/pipeline.yaml`](config/pipeline.yaml), and [`test/features/reject.feature`](test/features/reject.feature) against [`config/pipeline-reject.yaml`](config/pipeline-reject.yaml). The scenarios set short env values, such as `RETRY_INTERVAL=1` and `MAX_RETRIES=3`, and `SUCCESS_RATE=1` so only `fail` and `flaky` fail. [testcontainers](https://golang.testcontainers.org/modules/nats/) starts NATS, and the test watches the `done.*`, `dead.*` and `demo.retry` subjects.

| Scenario | Checks |
|---|---|
| Stream auto-create | The input creates `DEMO` on `demo.>` |
| Consumer auto-update | A consumer created with `max_ack_pending: 10` ends up with `1024` |
| Success | `hello` reaches `done.demo` with 0 retries |
| Exponential backoff | Retries scheduled 1s, 2s, 4s apart, then dead lettered after 3 |
| Linear backoff | Retries scheduled 1s, 2s, 3s apart, then dead lettered after 3 |
| Cap | With `MAX_RETRY_INTERVAL=2`: 1s, 2s, 2s |
| Flaky message | `flaky` reaches `done.demo` after 3 retries |
| Reject: exponential, linear, cap | `flaky` reaches `done.demo` after 3 retries, 7s, 6s or 5s after it was published |
| Reject: dead letter | `please fail` reaches `dead.demo` after 3 retries, 7s after it was published |

To run one scenario:

```sh
go test -tags integration -v ./test/ -run 'TestFeatures/Linear'
```

## CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every pull request and on every push to `main`:

- **build:** gofmt, `go mod tidy`, vet, unit tests with `-race`, the binary build, and `benthos lint` of the configs. The Linux binary is uploaded as an artifact.
- **integration:** the godog scenarios, with NATS in testcontainers.

## How a custom input works

1. Define a `service.ConfigSpec`.
2. In `init()`, call `service.MustRegisterInput` with a constructor.
3. Implement `Connect`, `Read` and `Close`. `Read` returns the message and an `AckFunc`, and the `AckFunc` is where the delayed NAK happens.
4. Blank-import the package in [`cmd/benthos/main.go`](cmd/benthos/main.go), then call `service.RunCLI`.

## Talk

[`assets/plug-in-back-off.pptx`](assets/plug-in-back-off.pptx) is the deck for *Plug in, back off: extending Redpanda Connect with Go* (BragaGo, 17 December 2026). The demo at the end runs the configs above.

## License

Apache 2.0. Based on `internal/impl/nats/input_jetstream.go` in redpanda-data/connect, © Redpanda Data, Inc.

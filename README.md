# benthos-custom-plugins

[![CI](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml/badge.svg)](https://github.com/mfamador/benthos-custom-plugins/actions/workflows/ci.yml)

A custom [Redpanda Connect](https://github.com/redpanda-data/connect) / Benthos input, built for a demo.

`nats_jetstream_nak_delay` is based on the upstream `nats_jetstream` input, which NAKs a failed message with no delay, so it's redelivered straight away. The core `nats` input has a `nak_delay`, but one fixed delay for every message. This input adds:

- **Backoff from the delivery count.** With `nak_backoff: linear` or `exponential`, `nak_delay` grows with JetStream's delivery count, up to `nak_delay_max`. The pipeline only has to reject: no retry state, no republishing.
- **Backoff in Bloblang.** `nak_backoff_bloblang` returns the delay for any shape: it sees the message, its headers and `nats_num_delivered`.
- **NAK until a header's timestamp.** A failed message that carries a future `nak_delay_until` unix time is NAKed with a delay up to that time, so a pipeline can also own the schedule.
- **Stream auto-create, with limits.** The stream is created on start if it doesn't exist, with `max_bytes`, `max_age`, `storage_type` and `num_replicas`. Upstream's `create_stream` (since 4.84) sets only the name and subjects, so its streams have no size or age limit.
- **Consumer auto-update.** An existing durable consumer whose `max_ack_pending` or `ack_wait` changed is updated on start. Without this, subscribing would fail.
- **Tracing** with `extract_tracing_map`.

## The input

The smallest useful config. A failed message waits 2s, 4s, 8s, … up to 60s before JetStream redelivers it:

```yaml
input:
  nats_jetstream_nak_delay:
    urls: ["nats://127.0.0.1:4222"]
    subject: orders.>
    stream: ORDERS
    durable: orders
    create_if_not_exists: true
    nak_delay: 2s
    nak_backoff: exponential
    nak_delay_max: 60s

output:
  reject: ${! error() }   # a failed message is NAKed with the delay above
```

### What it does with a message

- **Success:** the message is acked.
- **Failure:** the message is NAKed with a delay. With no delay (`0s`) it's a plain NAK, redelivered at once.
- **Delay, in order:** a future `nak_delay_until` header, then `nak_backoff_bloblang`, then `nak_backoff`. `nak_delay_max` caps the last two. A missing, invalid or past header, or a Bloblang error, falls back to the next one.
- **`nak_backoff`:** `constant` is `nak_delay`; `linear` is `nak_delay × n`; `exponential` is `nak_delay × 2^(n-1)`, where `n` is the delivery count, so the first failure waits `nak_delay`.
- **`nak_backoff_bloblang`:** returns seconds (`30`) or a duration string (`"90s"`). It sees the message and its metadata, so the delay can depend on a header:

```yaml
    nak_backoff_bloblang: |
      root = if @priority == "high" { 1 } else { [5 * 2.pow(@nats_num_delivered.number() - 1), 60].min() }
```

### Parameters

Advanced fields are marked with †.

| Field | Type | Default | Description |
|---|---|---|---|
| `urls` | `[]string` | | NATS server URLs |
| `subject` | `string` | | Subject to consume from (wildcards allowed). Optional with `bind` |
| `stream` | `string` | | Stream to consume from |
| `durable` | `string` | | Durable consumer name |
| `queue` | `string` | | Queue group to share a push consumer between instances |
| `bind` | `bool` | `false` | Bind to an existing consumer (needs `stream` and `durable`). Pull consumers are detected |
| `deliver` | `enum` | `all` | `all`, `last`, `last_per_subject` or `new`: where a new consumer starts |
| `ack_wait` | `duration` | `30s` | How long NATS waits for an ack before redelivering |
| `max_ack_pending` | `int` | `1024` | Unacked messages before NATS pauses delivery |
| `create_if_not_exists` | `bool` | `false` | Create `stream` on `subject` when missing (needs `stream`) |
| `num_replicas` † | `int` | `1` | Replicas of a created stream |
| `storage_type` † | `enum` | `file` | `file` or `memory`, for a created stream |
| `max_bytes` † | `int` | `1GiB` | Size limit of a created stream (`0` or less is unlimited) |
| `max_age` † | `duration` | `336h` | Message age limit of a created stream (`0s` is unlimited) |
| `nak_delay` | `duration` | `0s` | The delay, and the first step of `nak_backoff`. `0s` redelivers at once |
| `nak_backoff` | `enum` | `constant` | `constant`, `linear` (× n) or `exponential` (× 2^(n-1)) |
| `nak_backoff_bloblang` | `bloblang` | | Returns the delay. Replaces `nak_backoff`, and falls back to it on an error |
| `nak_delay_max` | `duration` | `0s` | Cap of the `nak_backoff` and `nak_backoff_bloblang` delay (`0s` is no cap) |
| `nak_delay_until_header` | `string` | `nak_delay_until` | Header with a unix timestamp (seconds) until which a failed message is held |
| `extract_tracing_map` | `bloblang` | | Bloblang mapping that extracts a tracing span from the message |

Startup fails when `bind` is set without `stream` and `durable`, when there's no `subject` and no `bind`, when `create_if_not_exists` has no `stream`, or when `deliver` or `nak_backoff` isn't one of the values above.

### Metadata

Each message gets these as metadata, plus every header. JetStream's values win over a header with the same name:

| Key | |
|---|---|
| `nats_subject` | Subject the message arrived on |
| `nats_sequence_stream` | Stream sequence number |
| `nats_sequence_consumer` | Consumer sequence number |
| `nats_num_delivered` | Delivery count, 1 on the first delivery |
| `nats_num_pending` | Messages still pending in the stream |
| `nats_domain` | JetStream domain |
| `nats_timestamp_unix_nano` | Server timestamp, in nanoseconds |

## The pipelines

Six configs in [`config/`](config), each its own Benthos process. Three of them (`pipeline.yaml`, `pipeline-reject.yaml` and `pipeline-backoff.yaml`) do the same job three ways, so run one of the three (they share the consumer `demo`, with a queue group):

| Config | Input | Output | Role |
|---|---|---|---|
| [`producer.yaml`](config/producer.yaml) | `generate`: `order N` every `PRODUCE_INTERVAL` (2s) | `nats_jetstream` to `demo.in` | Gives the pipeline something to retry |
| [`pipeline.yaml`](config/pipeline.yaml) | stock `nats_jetstream` on `demo.>`, stream `DEMO`, queue `demo` (the stock input takes no durable with a queue) | `reject` to retry; `nats` to `dead.demo` and `done.demo` | **No Go**: runs on the stock Redpanda Connect binary, retries at once, no backoff |
| [`pipeline-reject.yaml`](config/pipeline-reject.yaml) | `nats_jetstream_nak_delay` on `demo.>`, stream `DEMO`, durable and queue `demo` | `reject` to retry; `nats` to `dead.demo` and `done.demo` | Does the work, and the **input** backs off |
| [`pipeline-backoff.yaml`](config/pipeline-backoff.yaml) | `nats_jetstream_nak_delay` on `demo.>`, stream `DEMO`, durable and queue `demo` | `nats_jetstream` to `demo.retry`; `reject` until due; `nats` to `dead.demo` and `done.demo` | Does the work, and the **pipeline** owns the schedule |
| [`dlq.yaml`](config/dlq.yaml) | `nats_jetstream_nak_delay` on `dead.>`, stream `DEAD`, durable `dlq` | `nats_jetstream` back to `demo.in`; `drop` when parked; `reject` until due | Holds dead letters, redrives them, then parks them |
| [`done.yaml`](config/done.yaml) | `nats_jetstream_nak_delay` on `done.>`, stream `DONE` (24h), durable `done`, queue `done` | `drop` | Logs what reached the end, then drops it |

```mermaid
flowchart LR
    prod["producer.yaml"] --> demo[("DEMO<br/>demo.>")]
    demo --> pipe["pipeline.yaml<br/>or pipeline-reject.yaml<br/>or pipeline-backoff.yaml"]
    pipe -- ok --> doneS[("DONE<br/>done.>")] --> done["done.yaml"]
    pipe -- retries used up --> deadS[("DEAD<br/>dead.>")] --> dlq["dlq.yaml"]
    dlq -- redrive --> demo
    pipe -. retry: NAK or republish .-> demo
```

Every consumer uses `nats_jetstream_nak_delay` with `create_if_not_exists`, so each creates its stream on start. The pipelines publish to `dead.demo` and `done.demo` with the plain `nats` output, and a stream only keeps messages published after it exists, so **start `done.yaml` and `dlq.yaml` before the pipeline**, and the producer last.

## Retries with no Go

[`config/pipeline.yaml`](config/pipeline.yaml) needs no plugin. It uses the stock `nats_jetstream` input and plain YAML (`create_stream: true` creates the stream, which needs Redpanda Connect 4.84 or later): a failed message is rejected, JetStream redelivers it at once, and the pipeline counts `nats_num_delivered` and dead letters after `MAX_RETRIES`. There is no backoff, because the stock input can't delay a NAK. That's what the custom input adds.

It runs on stock Redpanda Connect 4.84 or later, no build needed: the `redpanda-connect` binary from the [releases](https://github.com/redpanda-data/connect/releases), or `rpk connect` once it's that new (the other two pipelines need `./bin/benthos`):

```sh
redpanda-connect run -w config/pipeline.yaml
```

## Retries with only the input

[`config/pipeline-reject.yaml`](config/pipeline-reject.yaml) retries without republishing anything. A failed message is rejected, and the input NAKs it after `nak_delay`, grown by `nak_backoff` with the delivery count of the message (`nats_num_delivered`). The pipeline routes on that count: below `MAX_RETRIES` it rejects, then it dead letters.

```mermaid
flowchart LR
    prod["producer.yaml<br/>order N every 2s"] --> pub([demo.in])
    pub --> in["nats_jetstream_nak_delay<br/>nak_backoff"]
    in --> work["simulated work<br/>succeeds SUCCESS_RATE of the time"]
    work -- ok --> done([done.demo → DONE])
    done --> fin["done.yaml<br/>logs, then drops"]
    work -- failed, retries left --> rej["reject<br/>NAK with a growing delay"] --> in
    work -- failed, no retries left --> dead([dead.demo → DEAD])
    dead --> dlq["dlq.yaml<br/>nats_jetstream_nak_delay<br/>holds REDRIVE_AFTER"]
    dlq -- redrives left --> pub
    dlq -- no redrives left --> parked([parked, kept in DEAD])
```

```yaml
input:
  nats_jetstream_nak_delay:
    nak_delay: 2s
    nak_backoff: exponential   # 2s, 4s, 8s, …
    nak_delay_max: 60s
```

The retry count is JetStream's, so it survives a restart. The trade-off is that a redelivery after `ack_wait` or a crash counts as a retry too.

## Retries with your own schedule

[`config/pipeline-backoff.yaml`](config/pipeline-backoff.yaml) keeps the schedule in the pipeline, the pattern our services use at Anova. A failed message is republished with a `nak_delay_until` header, and the input holds it until then:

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

The backoff is a Bloblang mapping in the pipeline, so linear, exponential or anything else is a config change, and `-w` applies it live. This works for any source, Kafka included, because the retry lives in NATS rather than in the source. The retry count is a header you own, so a redelivery after an ack-wait timeout or a restart doesn't count as a retry.

| | `pipeline-reject.yaml` | `pipeline-backoff.yaml` |
|---|---|---|
| Backoff | Input config: `constant`, `linear`, `exponential`, or Bloblang in `nak_backoff_bloblang` | Bloblang in the pipeline: any shape, changed live with `-w` |
| Retry count | JetStream's delivery count | `num_retries` header the pipeline owns |
| Per retry | NAK with a delay | Republish to `demo.retry` and ack |
| Counts as a retry | Also a redelivery after `ack_wait` or a crash | Only a failure |

All three pipelines read the same `demo.>` subjects and stream, and dead letter to `dead.demo` and complete to `done.demo`, so the producer, `dlq.yaml` and `done.yaml` serve all of them. Run one at a time for the demo. They all use `queue: demo`, so if you start two, each message goes to only one of them, instead of both processing it. A consumer created before the queue group was added has to be removed first: `nats consumer rm DEMO demo -f`.

## Run the demo

```sh
docker run -d --name demo-nats -p 4222:4222 nats:2.12-alpine -js
go build -o bin/benthos ./cmd/benthos

# Start the consumers first, then ONE of the three pipelines, then the producer.
# Each in its own terminal (-w reloads a config when the file changes):
./bin/benthos run -w config/done.yaml
./bin/benthos run -w config/dlq.yaml

# 1. no Go: the stock redpanda-connect binary, retries at once
redpanda-connect run -w config/pipeline.yaml
# 2. custom input backs off (the main demo)
./bin/benthos run -w config/pipeline-reject.yaml
#    RETRY_BACKOFF=linear RETRY_INTERVAL=2 ./bin/benthos run -w config/pipeline-reject.yaml
# 3. the pipeline owns the schedule
./bin/benthos run -w config/pipeline-backoff.yaml
```

In a second terminal, [`config/producer.yaml`](config/producer.yaml) publishes `order 1`, `order 2`, … every 2s (`PRODUCE_INTERVAL`):

```sh
./bin/benthos run config/producer.yaml
```

### Environment variables

| Env | Default | |
|---|---|---|
| `RETRY_BACKOFF` | `exponential` | `exponential` is `RETRY_INTERVAL × 2^(n-1)`; `linear` is `RETRY_INTERVAL × n` |
| `RETRY_INTERVAL` | `2` | First delay, in seconds |
| `MAX_RETRY_INTERVAL` | `60` | Cap, in seconds |
| `MAX_RETRIES` | `3` | Retries before the dead letter |
| `REDRIVE_AFTER` | `15` | Seconds a dead letter waits before [`config/dlq.yaml`](config/dlq.yaml) redrives it |
| `MAX_REDRIVES` | `1` | Redrives before a dead letter is parked (`config/dlq.yaml`; `0` never redrives) |
| `SUCCESS_RATE` | `0.3` | Chance that the simulated work succeeds, for the producer's `order N` messages. Other messages always succeed, except `fail` and `flaky` |
| `LOG_LEVEL` | `DEBUG` | `DEBUG` shows each ack and delayed NAK; `INFO` only the retries |

Each order succeeds 30% of the time (`SUCCESS_RATE`), so the pipeline log shows retries getting slower, then a success or the dead letter:

```text
WARN  retry 1 of "order 3": simulated failure
DEBU  nak demo.in "order 3", redelivery in 2s: simulated failure
WARN  retry 2 of "order 3": simulated failure
DEBU  nak demo.in "order 3", redelivery in 4s: simulated failure
INFO  processed "order 3" after 2 retries
...
ERROR giving up on "order 7" after 3 retries: simulated failure
```

With the defaults, a message is dead lettered after 2 + 4 + 8 = 14s, and about 1 order in 4 gets there (0.7⁴), so the first one shows up in about half a minute.

With `-w`, an edit to the pipeline config (say, the `.or(0.3)` default of `SUCCESS_RATE`, or the backoff mapping) is applied without a restart. Env vars are read at start, so change the defaults in the file instead.

### Dead letters

In a third terminal, [`config/dlq.yaml`](config/dlq.yaml) redrives them. It creates the `DEAD` stream on `dead.>`, so start it before the first message is dead lettered. It uses the same input and the same trick: the main pipeline stamps each dead letter with `nak_delay_until = now + REDRIVE_AFTER`, and the input holds it until then. Then it goes back to `demo.in` without `num_retries`, for a fresh round of retries, with a `redrives` header. After `MAX_REDRIVES` it's parked: acked and logged, but kept in `DEAD`.

```sh
./bin/benthos run config/dlq.yaml
```

```text
ERROR giving up on "order 7" after 3 retries: simulated failure     # pipeline
WARN  redriving "order 7", redrive 1                                 # dlq, 15s later
...
ERROR parked "order 7" after 1 redrives                              # dlq
```

### Completed messages

[`config/done.yaml`](config/done.yaml) logs every message that reached `done.demo`, then drops it. It creates a `DONE` stream (kept 24h) and reads it with a durable consumer in a queue group: nothing is missed while it's down, and several instances share the messages.

```sh
./bin/benthos run config/done.yaml
```

```text
INFO  SUCCESS "order 4" after 1 retries, 0 redrives
INFO  SUCCESS "order 5" after 2 retries, 1 redrives
```

To publish by hand, or watch the results:

```sh
nats sub '*.demo'               # watch done.demo and dead.demo
nats stream view DEAD            # every dead letter so far, with the DEAD stream
nats stream get DEAD --last-for dead.demo   # the latest one
nats pub demo.in flaky          # fails 3 times, then processed after 3 retries
nats pub demo.in 'please fail'  # retried after 2s, 4s, 8s, then dead lettered
```

## Tests

```sh
go test ./...                               # unit tests
go test -tags integration -v ./test/        # integration tests, needs Docker
```

[godog](https://github.com/cucumber/godog) runs [`test/features/retries.feature`](test/features/retries.feature) against the real [`config/pipeline-backoff.yaml`](config/pipeline-backoff.yaml), [`test/features/plain.feature`](test/features/plain.feature) against [`config/pipeline.yaml`](config/pipeline.yaml), and [`test/features/reject.feature`](test/features/reject.feature) against [`config/pipeline-reject.yaml`](config/pipeline-reject.yaml). The scenarios set short env values, such as `RETRY_INTERVAL=1` and `MAX_RETRIES=3`, and `SUCCESS_RATE=1` so only `fail` and `flaky` fail. [testcontainers](https://golang.testcontainers.org/modules/nats/) starts NATS, and the test watches the `done.*`, `dead.*` and `demo.retry` subjects.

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

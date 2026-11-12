# benthos-custom-plugins

A minimal custom [Redpanda Connect](https://github.com/redpanda-data/connect) / Benthos input, built for a demo.

`nats_jetstream_nak_delay` is a trimmed-down copy of the upstream `nats_jetstream` input. It adds one feature: a message that fails processing is NAKed **with a delay**, so it is not redelivered straight away.

| Field | Default | Description |
|---|---|---|
| `nak_delay` | `0s` | How long to wait before a failed message is redelivered |
| `create_stream` | `true` | Creates `stream` on `subject` when it doesn't exist, so no `nats stream add` is needed |
| `nak_delay_until_header` | `nak_delay_until` | Header holding a unix timestamp (in seconds). A failed message is held until that time. It takes precedence over `nak_delay`. |

## Run the demo

```sh
docker run -d --name demo-nats -p 4222:4222 nats:2.12-alpine -js

go build -o bin/benthos . && ./bin/benthos -c config.yaml
```

In another terminal:

```sh
nats pub demo.a '{"ok":1}'          # processed and acked
nats pub demo.b 'please fail'       # fails, redelivered every 10s
nats pub demo.c 'fail' -H "nak_delay_until:$(( $(date +%s) + 30 ))"  # held for 30s
```

You should see:

```text
hello / {"ok":1}   printed once
please fail        fails, redelivered 10s later, and again every 10s
fail               held for 30s, then every 10s after that
```

## Integration tests

[godog](https://github.com/cucumber/godog) runs the scenarios in [`test/features/nak_delay.feature`](test/features/nak_delay.feature) against the example pipeline [`test/pipelines/nak_delay.yaml`](test/pipelines/nak_delay.yaml). The pipeline has `nak_delay: 2s`, and messages containing "fail" fail on their first two deliveries. [testcontainers](https://golang.testcontainers.org/modules/nats/) starts NATS, so Docker must be running. Nothing else needs to be set up.

```sh
go test -tags integration -v ./test/
```

| Scenario | Checks |
|---|---|
| Stream auto-create | The input creates `DEMO` on `demo.>` |
| Successful message | Processed after 1 delivery |
| Failed message | Processed after 3 deliveries, at least 2s apart (`nak_delay`) |
| `nak_delay_until` header | The 2nd delivery comes at least 4s after the 1st, so the header overrides `nak_delay` |

The test builds the stream in-process. It takes the pipeline file's `input` and `processors`, then replaces the output with a function that records every delivery. That function returns the processing error, so the input NAKs the message, the same way `reject_errored` does in `config.yaml`.

To run one scenario:

```sh
go test -tags integration -v ./test/ -run 'TestFeatures/A_failed_message'
```

## How a custom input works

1. Define a `service.ConfigSpec`.
2. In `init()`, call `service.MustRegisterInput` with a constructor.
3. Implement `Connect`, `Read` and `Close`. `Read` returns the message and an `AckFunc`, and the `AckFunc` is where the delayed NAK happens.
4. Blank-import the package in `main.go`, then call `service.RunCLI`.

## License

Apache 2.0. Derived from `internal/impl/nats/input_jetstream.go` in redpanda-data/connect, © Redpanda Data, Inc.

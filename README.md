# benthos-custom-plugins

A minimal custom [Redpanda Connect](https://github.com/redpanda-data/connect) / Benthos input, built for a demo.

`nats_jetstream_nak_delay` is a trimmed-down copy of the upstream `nats_jetstream` input. It adds one feature: a message that fails processing is NAKed **with a delay**, so it is not redelivered straight away.

| Field | Default | Description |
|---|---|---|
| `nak_delay` | `0s` | How long to wait before a failed message is redelivered |
| `nak_delay_until_header` | `nak_delay_until` | Header holding a unix timestamp (in seconds). A failed message is held until that time. It takes precedence over `nak_delay`. |

## Run the demo

```sh
docker run -d --name demo-nats -p 4222:4222 nats:2.12-alpine -js
nats stream add DEMO --subjects 'demo.>' --defaults

go build -o bin/benthos . && ./bin/benthos -c config.yaml
```

In another terminal:

```sh
nats pub demo.a '{"ok":1}'          # processed and acked
nats pub demo.b 'please fail'       # fails, redelivered every 10s
nats pub demo.c 'fail' -H "nak_delay_until:$(( $(date +%s) + 30 ))"  # held for 30s
```

## How a custom input works

1. Define a `service.ConfigSpec`.
2. In `init()`, call `service.MustRegisterInput` with a constructor.
3. Implement `Connect`, `Read` and `Close`. `Read` returns the message and an `AckFunc`, and the `AckFunc` is where the delayed NAK happens.
4. Blank-import the package in `main.go`, then call `service.RunCLI`.

## License

Apache 2.0. Derived from `internal/impl/nats/input_jetstream.go` in redpanda-data/connect, © Redpanda Data, Inc.

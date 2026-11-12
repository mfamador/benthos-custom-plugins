// Copyright 2026 Marco Amador
//
// Based on the nats_jetstream input of Redpanda Connect
// (internal/impl/nats/input_jetstream.go), Copyright 2024 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package input holds custom Benthos inputs.
package input

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/redpanda-data/benthos/v4/public/service"
)

const inputName = "nats_jetstream_nak_delay"

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Reads messages from NATS JetStream and NAKs failed messages with a delay.").
		Description(`
On top of the upstream ` + "`nats_jetstream`" + ` input this one:

- NAKs failed messages with ` + "`nak_delay`" + `, optionally growing it exponentially per redelivery.
- Delays a failed message until the unix time in the ` + "`nak_delay_until_header`" + ` header.
- Creates the stream when it doesn't exist (` + "`create_if_not_exists`" + `).
- Updates an existing durable consumer whose ` + "`max_ack_pending`" + ` or ` + "`ack_wait`" + ` changed.

### Metadata

` + "```text" + `
- nats_subject
- nats_sequence_stream
- nats_sequence_consumer
- nats_num_delivered
- nats_num_pending
- nats_domain
- nats_timestamp_unix_nano
` + "```" + `

All message headers are added as metadata too.`).
		Field(service.NewStringListField("urls").
			Description("NATS server URLs.").
			Example([]string{"nats://127.0.0.1:4222"})).
		Field(service.NewStringField("subject").
			Description("Subject to consume from. Supports wildcards. Can be omitted when `bind` is set.").
			Optional().
			Example("orders.>")).
		Field(service.NewStringField("stream").
			Description("Stream to consume from.").
			Optional()).
		Field(service.NewStringField("durable").
			Description("Durable consumer name.").
			Optional()).
		Field(service.NewStringField("queue").
			Description("Optional queue group, to share a push consumer between instances.").
			Optional()).
		Field(service.NewBoolField("bind").
			Description("Bind to an existing consumer (`stream` and `durable`). Pull consumers are detected automatically.").
			Default(false)).
		Field(service.NewStringAnnotatedEnumField("deliver", map[string]string{
			"all":              "Deliver all available messages.",
			"last":             "Deliver starting with the last published message.",
			"last_per_subject": "Deliver starting with the last published message per subject.",
			"new":              "Deliver only messages published from now on.",
		}).
			Description("Where a new consumer starts.").
			Default("all")).
		Field(service.NewDurationField("ack_wait").
			Description("How long NATS waits for an ack before redelivering.").
			Default("30s")).
		Field(service.NewIntField("max_ack_pending").
			Description("Maximum unacked messages before NATS stops delivering.").
			Default(1024)).
		Field(service.NewBoolField("create_if_not_exists").
			Description("Create `stream` on `subject` when it doesn't exist.").
			Default(false)).
		Field(service.NewIntField("num_replicas").
			Description("Replicas of a created stream.").
			Advanced().
			Default(1)).
		Field(service.NewStringEnumField("storage_type", "memory", "file").
			Description("Storage of a created stream.").
			Advanced().
			Default("file")).
		Field(service.NewIntField("max_bytes").
			Description("Maximum size of a created stream. `0` or less is unlimited.").
			Advanced().
			Default(1024 * 1024 * 1024)).
		Field(service.NewDurationField("max_age").
			Description("Maximum message age in a created stream. `0s` is unlimited.").
			Advanced().
			Default("336h")).
		Field(service.NewDurationField("nak_delay").
			Description("How long NATS waits before redelivering a message that failed processing. `0s` redelivers immediately.").
			Default("0s").
			Example("10s")).
		Field(service.NewFloatField("nak_backoff_multiplier").
			Description("The delay is `nak_delay * nak_backoff_multiplier^(nats_num_delivered-1)`. `1` keeps it fixed, `2` doubles it on every redelivery.").
			Default(1.0).
			Example(2.0)).
		Field(service.NewDurationField("nak_max_delay").
			Description("Cap on the backed off delay. `0s` is no cap.").
			Default("0s").
			Example("10m")).
		Field(service.NewStringField("nak_delay_until_header").
			Description("Header with a unix timestamp (seconds) until which a failed message is delayed. Takes precedence over `nak_delay`; a missing, invalid or past one falls back to it.").
			Default("nak_delay_until")).
		Field(service.NewExtractTracingSpanMappingField())
}

func init() {
	service.MustRegisterInput(inputName, configSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
			r, err := newReader(conf, mgr)
			if err != nil {
				return nil, err
			}
			return conf.WrapInputExtractTracingSpanMapping(inputName, r)
		})
}

type reader struct {
	urls          []string
	subject       string
	stream        string
	durable       string
	queue         string
	bind          bool
	pull          bool
	deliver       nats.SubOpt
	ackWait       time.Duration
	maxAckPending int

	createStream bool
	numReplicas  int
	storage      nats.StorageType
	maxBytes     int64
	maxAge       time.Duration

	nakDelay       time.Duration
	nakBackoffMult float64
	nakMaxDelay    time.Duration
	nakHeader      string

	log *service.Logger

	mu   sync.Mutex
	conn *nats.Conn
	sub  *nats.Subscription
}

func newReader(conf *service.ParsedConfig, mgr *service.Resources) (*reader, error) {
	r := &reader{log: mgr.Logger()}
	var err error

	if r.urls, err = conf.FieldStringList("urls"); err != nil {
		return nil, err
	}
	for _, f := range []struct {
		name string
		dst  *string
	}{{"subject", &r.subject}, {"stream", &r.stream}, {"durable", &r.durable}, {"queue", &r.queue}} {
		if conf.Contains(f.name) {
			if *f.dst, err = conf.FieldString(f.name); err != nil {
				return nil, err
			}
		}
	}
	if r.bind, err = conf.FieldBool("bind"); err != nil {
		return nil, err
	}
	if r.bind && (r.stream == "" || r.durable == "") {
		return nil, errors.New("bind needs both stream and durable")
	}
	if !r.bind && r.subject == "" {
		return nil, errors.New("subject is required unless bind is set")
	}

	deliver, err := conf.FieldString("deliver")
	if err != nil {
		return nil, err
	}
	switch deliver {
	case "all":
		r.deliver = nats.DeliverAll()
	case "last":
		r.deliver = nats.DeliverLast()
	case "last_per_subject":
		r.deliver = nats.DeliverLastPerSubject()
	case "new":
		r.deliver = nats.DeliverNew()
	default:
		return nil, fmt.Errorf("deliver option %q not recognised", deliver)
	}

	if r.ackWait, err = conf.FieldDuration("ack_wait"); err != nil {
		return nil, err
	}
	if r.maxAckPending, err = conf.FieldInt("max_ack_pending"); err != nil {
		return nil, err
	}

	if r.createStream, err = conf.FieldBool("create_if_not_exists"); err != nil {
		return nil, err
	}
	if r.createStream && r.stream == "" {
		return nil, errors.New("create_if_not_exists needs stream")
	}
	if r.numReplicas, err = conf.FieldInt("num_replicas"); err != nil {
		return nil, err
	}
	storage, err := conf.FieldString("storage_type")
	if err != nil {
		return nil, err
	}
	r.storage = nats.FileStorage
	if storage == "memory" {
		r.storage = nats.MemoryStorage
	}
	maxBytes, err := conf.FieldInt("max_bytes")
	if err != nil {
		return nil, err
	}
	r.maxBytes = int64(maxBytes)
	if r.maxAge, err = conf.FieldDuration("max_age"); err != nil {
		return nil, err
	}

	if r.nakDelay, err = conf.FieldDuration("nak_delay"); err != nil {
		return nil, err
	}
	if r.nakBackoffMult, err = conf.FieldFloat("nak_backoff_multiplier"); err != nil {
		return nil, err
	}
	// Written so NaN fails too: every comparison with NaN is false.
	if !(r.nakBackoffMult >= 1) || math.IsInf(r.nakBackoffMult, 0) {
		return nil, errors.New("nak_backoff_multiplier must be a finite number of at least 1")
	}
	if r.nakMaxDelay, err = conf.FieldDuration("nak_max_delay"); err != nil {
		return nil, err
	}
	if r.nakHeader, err = conf.FieldString("nak_delay_until_header"); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *reader) Connect(_ context.Context) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conn != nil {
		return nil
	}

	conn, err := nats.Connect(strings.Join(r.urls, ","))
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			conn.Close()
		}
	}()

	js, err := conn.JetStream()
	if err != nil {
		return err
	}
	if err = r.ensureStream(js); err != nil {
		return err
	}
	if err = r.ensureConsumer(js); err != nil {
		return err
	}

	sub, err := r.subscribe(js)
	if err != nil {
		return err
	}
	r.conn, r.sub = conn, sub
	return nil
}

func (r *reader) ensureStream(js nats.JetStreamContext) error {
	if !r.createStream {
		return nil
	}
	_, err := js.StreamInfo(r.stream)
	if !errors.Is(err, nats.ErrStreamNotFound) {
		return err
	}
	_, err = js.AddStream(&nats.StreamConfig{
		Name:     r.stream,
		Subjects: []string{r.subject},
		Storage:  r.storage,
		Replicas: r.numReplicas,
		MaxBytes: r.maxBytes,
		MaxAge:   r.maxAge,
	})
	if err != nil {
		return fmt.Errorf("creating stream %s: %w", r.stream, err)
	}
	r.log.Infof("created stream %s on %s", r.stream, r.subject)
	return nil
}

// consumerManager is the part of nats.JetStreamContext ensureConsumer needs,
// so tests can fake it.
type consumerManager interface {
	ConsumerInfo(stream, consumer string, opts ...nats.JSOpt) (*nats.ConsumerInfo, error)
	UpdateConsumer(stream string, cfg *nats.ConsumerConfig, opts ...nats.JSOpt) (*nats.ConsumerInfo, error)
}

// ensureConsumer updates an existing durable consumer whose max_ack_pending
// or ack_wait no longer match the config: subscribing would fail otherwise.
// It also detects whether a bound consumer is a pull consumer.
func (r *reader) ensureConsumer(cm consumerManager) error {
	if r.stream == "" || r.durable == "" {
		return nil
	}
	info, err := cm.ConsumerInfo(r.stream, r.durable)
	if errors.Is(err, nats.ErrConsumerNotFound) || errors.Is(err, nats.ErrStreamNotFound) {
		if r.bind {
			return fmt.Errorf("consumer %s on stream %s does not exist: %w", r.durable, r.stream, err)
		}
		return nil
	}
	if err != nil {
		return err
	}

	if r.bind {
		r.pull = info.Config.DeliverSubject == ""
		if r.subject == "" {
			r.subject = info.Config.FilterSubject
			if info.Config.DeliverSubject != "" {
				r.subject = info.Config.DeliverSubject
			}
		}
	}

	if info.Config.MaxAckPending == r.maxAckPending && info.Config.AckWait == r.ackWait {
		return nil
	}
	cfg := info.Config
	cfg.MaxAckPending = r.maxAckPending
	cfg.AckWait = r.ackWait
	if _, err = cm.UpdateConsumer(r.stream, &cfg); err != nil {
		return fmt.Errorf("updating consumer %s: %w", r.durable, err)
	}
	r.log.Infof("updated consumer %s: max_ack_pending=%d ack_wait=%s", r.durable, r.maxAckPending, r.ackWait)
	return nil
}

func (r *reader) subscribe(js nats.JetStreamContext) (*nats.Subscription, error) {
	opts := []nats.SubOpt{nats.ManualAck()}
	if r.pull {
		return js.PullSubscribe(r.subject, r.durable, append(opts, nats.Bind(r.stream, r.durable))...)
	}

	opts = append(opts, r.deliver, nats.AckWait(r.ackWait), nats.MaxAckPending(r.maxAckPending))
	switch {
	case r.bind:
		opts = append(opts, nats.Bind(r.stream, r.durable))
	case r.stream != "":
		opts = append(opts, nats.BindStream(r.stream))
	}
	if r.durable != "" && !r.bind {
		opts = append(opts, nats.Durable(r.durable))
	}
	if r.queue != "" {
		return js.QueueSubscribeSync(r.subject, r.queue, opts...)
	}
	return js.SubscribeSync(r.subject, opts...)
}

func (r *reader) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	r.mu.Lock()
	sub := r.sub
	r.mu.Unlock()
	if sub == nil {
		return nil, nil, service.ErrNotConnected
	}

	m, err := r.next(ctx, sub)
	if err != nil {
		if errors.Is(err, nats.ErrConnectionClosed) {
			r.disconnect()
			return nil, nil, service.ErrNotConnected
		}
		return nil, nil, err
	}
	return r.convert(m)
}

func (r *reader) next(ctx context.Context, sub *nats.Subscription) (*nats.Msg, error) {
	if !r.pull {
		return sub.NextMsgWithContext(ctx)
	}
	for {
		msgs, err := sub.Fetch(1, nats.Context(ctx))
		if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
			// Fetch has its own timeout; only stop when the caller's context is done.
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if len(msgs) > 0 {
			return msgs[0], nil
		}
	}
}

func (r *reader) convert(m *nats.Msg) (*service.Message, service.AckFunc, error) {
	msg := service.NewMessage(m.Data)
	msg.MetaSet("nats_subject", m.Subject)

	var numDelivered uint64
	if md, err := m.Metadata(); err == nil {
		numDelivered = md.NumDelivered
		msg.MetaSet("nats_sequence_stream", strconv.FormatUint(md.Sequence.Stream, 10))
		msg.MetaSet("nats_sequence_consumer", strconv.FormatUint(md.Sequence.Consumer, 10))
		msg.MetaSet("nats_num_delivered", strconv.FormatUint(md.NumDelivered, 10))
		msg.MetaSet("nats_num_pending", strconv.FormatUint(md.NumPending, 10))
		msg.MetaSet("nats_domain", md.Domain)
		msg.MetaSet("nats_timestamp_unix_nano", strconv.FormatInt(md.Timestamp.UnixNano(), 10))
	}
	for k := range m.Header {
		if v := m.Header.Get(k); v != "" {
			msg.MetaSet(k, v)
		}
	}

	return msg, func(_ context.Context, res error) error {
		if res == nil {
			return m.Ack()
		}
		if d := r.nakDelayFor(m.Header, numDelivered); d > 0 {
			return m.NakWithDelay(d)
		}
		return m.Nak()
	}, nil
}

// nakDelayFor falls back to the backed off nak_delay when the header is
// missing, invalid or in the past: a non-positive delay makes NATS redeliver
// straight away.
func (r *reader) nakDelayFor(h nats.Header, numDelivered uint64) time.Duration {
	if v := h.Get(r.nakHeader); v != "" {
		until, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			if d := time.Until(time.Unix(until, 0)); d > 0 {
				return d
			}
		} else {
			r.log.Warnf("ignoring invalid %s header %q", r.nakHeader, v)
		}
	}
	return r.backoff(numDelivered)
}

// backoff returns nak_delay * multiplier^(numDelivered-1), capped at
// nak_max_delay. Computed in float64 so large attempts can't overflow.
func (r *reader) backoff(numDelivered uint64) time.Duration {
	if r.nakDelay <= 0 {
		return 0
	}
	attempt := 0.0
	if numDelivered > 1 {
		attempt = float64(numDelivered - 1)
	}
	d := float64(r.nakDelay) * math.Pow(r.nakBackoffMult, attempt)
	if r.nakMaxDelay > 0 && d > float64(r.nakMaxDelay) {
		return r.nakMaxDelay
	}
	if d >= math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(d)
}

func (r *reader) Close(_ context.Context) error {
	r.disconnect()
	return nil
}

func (r *reader) disconnect() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sub != nil {
		_ = r.sub.Drain()
		r.sub = nil
	}
	if r.conn != nil {
		r.conn.Close()
		r.conn = nil
	}
}

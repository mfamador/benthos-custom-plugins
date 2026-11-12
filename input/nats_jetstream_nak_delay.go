// Copyright 2024 Redpanda Data, Inc.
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
//
// Modified from redpanda-data/connect internal/impl/nats/input_jetstream.go:
// trimmed down for a demo and added nak_delay / nak_delay_until_header.

// Package input holds custom Benthos inputs.
package input

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/redpanda-data/benthos/v4/public/service"
)

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Reads messages from NATS JetStream and NAKs failed messages with a delay.").
		Field(service.NewStringListField("urls").
			Example([]string{"nats://127.0.0.1:4222"})).
		Field(service.NewStringField("subject").
			Example("orders.>")).
		Field(service.NewStringField("stream").Optional()).
		Field(service.NewBoolField("create_stream").
			Description("Create `stream` on `subject` if it doesn't exist yet.").
			Default(true)).
		Field(service.NewStringField("durable").Optional()).
		Field(service.NewDurationField("ack_wait").Default("30s")).
		Field(service.NewIntField("max_ack_pending").Default(1024)).
		Field(service.NewDurationField("nak_delay").
			Description("How long NATS waits before redelivering a message that failed processing. Zero redelivers immediately.").
			Default("0s").
			Example("10s")).
		Field(service.NewStringField("nak_delay_until_header").
			Description("Header with a unix timestamp (seconds) until which a failed message is delayed. Takes precedence over `nak_delay`.").
			Default("nak_delay_until"))
}

func init() {
	service.MustRegisterInput("nats_jetstream_nak_delay", configSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
			return newReader(conf, mgr)
		})
}

type reader struct {
	urls          []string
	subject       string
	stream        string
	createStream  bool
	durable       string
	ackWait       time.Duration
	maxAckPending int
	nakDelay      time.Duration
	nakHeader     string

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
	if r.subject, err = conf.FieldString("subject"); err != nil {
		return nil, err
	}
	if conf.Contains("stream") {
		if r.stream, err = conf.FieldString("stream"); err != nil {
			return nil, err
		}
	}
	if r.createStream, err = conf.FieldBool("create_stream"); err != nil {
		return nil, err
	}
	if conf.Contains("durable") {
		if r.durable, err = conf.FieldString("durable"); err != nil {
			return nil, err
		}
	}
	if r.ackWait, err = conf.FieldDuration("ack_wait"); err != nil {
		return nil, err
	}
	if r.maxAckPending, err = conf.FieldInt("max_ack_pending"); err != nil {
		return nil, err
	}
	if r.nakDelay, err = conf.FieldDuration("nak_delay"); err != nil {
		return nil, err
	}
	if r.nakHeader, err = conf.FieldString("nak_delay_until_header"); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *reader) Connect(_ context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conn != nil {
		return nil
	}

	conn, err := nats.Connect(strings.Join(r.urls, ","))
	if err != nil {
		return err
	}
	js, err := conn.JetStream()
	if err != nil {
		conn.Close()
		return err
	}

	if err := r.ensureStream(js); err != nil {
		conn.Close()
		return err
	}

	opts := []nats.SubOpt{
		nats.ManualAck(),
		nats.AckWait(r.ackWait),
		nats.MaxAckPending(r.maxAckPending),
	}
	if r.durable != "" {
		opts = append(opts, nats.Durable(r.durable))
	}
	if r.stream != "" {
		opts = append(opts, nats.BindStream(r.stream))
	}

	sub, err := js.SubscribeSync(r.subject, opts...)
	if err != nil {
		conn.Close()
		return err
	}
	r.conn, r.sub = conn, sub
	return nil
}

func (r *reader) ensureStream(js nats.JetStreamContext) error {
	if r.stream == "" || !r.createStream {
		return nil
	}
	_, err := js.StreamInfo(r.stream)
	if !errors.Is(err, nats.ErrStreamNotFound) {
		return err
	}
	if _, err = js.AddStream(&nats.StreamConfig{Name: r.stream, Subjects: []string{r.subject}}); err != nil {
		return err
	}
	r.log.Infof("created stream %s on %s", r.stream, r.subject)
	return nil
}

func (r *reader) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	r.mu.Lock()
	sub := r.sub
	r.mu.Unlock()
	if sub == nil {
		return nil, nil, service.ErrNotConnected
	}

	m, err := sub.NextMsgWithContext(ctx)
	if err != nil {
		if errors.Is(err, nats.ErrConnectionClosed) {
			r.disconnect()
			return nil, nil, service.ErrNotConnected
		}
		return nil, nil, err
	}

	msg := service.NewMessage(m.Data)
	msg.MetaSet("nats_subject", m.Subject)
	if md, err := m.Metadata(); err == nil {
		msg.MetaSet("nats_sequence_stream", strconv.FormatUint(md.Sequence.Stream, 10))
		msg.MetaSet("nats_num_delivered", strconv.FormatUint(md.NumDelivered, 10))
	}
	for k := range m.Header {
		msg.MetaSet(k, m.Header.Get(k))
	}

	return msg, func(_ context.Context, res error) error {
		if res == nil {
			return m.Ack()
		}
		return m.NakWithDelay(r.delayFor(m))
	}, nil
}

func (r *reader) delayFor(m *nats.Msg) time.Duration {
	if v := m.Header.Get(r.nakHeader); v != "" {
		until, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			if d := time.Until(time.Unix(until, 0)); d > 0 {
				return d
			}
			return r.nakDelay
		}
		r.log.Warnf("ignoring invalid %s header %q", r.nakHeader, v)
	}
	return r.nakDelay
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

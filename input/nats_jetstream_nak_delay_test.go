package input

import (
	"errors"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/redpanda-data/benthos/v4/public/bloblang"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
)

func parse(t *testing.T, yaml string) (*reader, error) {
	t.Helper()
	conf, err := configSpec().ParseYAML(yaml, nil)
	if err != nil {
		return nil, err
	}
	return newReader(conf, service.MockResources())
}

func TestConfig(t *testing.T) {
	const base = "urls: [nats://localhost:4222]\n"
	tests := []struct {
		name    string
		yaml    string
		wantErr bool
		check   func(t *testing.T, r *reader)
	}{
		{name: "defaults", yaml: base + "subject: a\n", check: func(t *testing.T, r *reader) {
			if r.maxAckPending != 1024 || r.ackWait != 30*time.Second || r.nakDelay != 0 || r.nakBackoff != "constant" || r.nakDelayMax != 0 || r.nakHeader != "nak_delay_until" {
				t.Errorf("unexpected defaults: %+v", r)
			}
			if r.storage != nats.FileStorage || r.numReplicas != 1 || r.maxAge != 336*time.Hour {
				t.Errorf("unexpected stream defaults: %+v", r)
			}
		}},
		{name: "nak delay", yaml: base + "subject: a\nnak_delay: 1s\nnak_backoff: exponential\nnak_delay_max: 1m\nnak_delay_until_header: retry_at\n", check: func(t *testing.T, r *reader) {
			if r.nakDelay != time.Second || r.nakBackoff != "exponential" || r.nakDelayMax != time.Minute || r.nakHeader != "retry_at" {
				t.Errorf("unexpected nak config: %+v", r)
			}
		}},
		{name: "memory storage", yaml: base + "subject: a\nstream: S\ncreate_if_not_exists: true\nstorage_type: memory\n", check: func(t *testing.T, r *reader) {
			if !r.createStream || r.storage != nats.MemoryStorage {
				t.Errorf("unexpected stream config: %+v", r)
			}
		}},
		{name: "bind without subject", yaml: base + "bind: true\nstream: S\ndurable: d\n"},
		{name: "missing subject", yaml: base, wantErr: true},
		{name: "bind without durable", yaml: base + "bind: true\nstream: S\n", wantErr: true},
		{name: "create without stream", yaml: base + "subject: a\ncreate_if_not_exists: true\n", wantErr: true},
		{name: "bloblang backoff", yaml: base + "subject: a\nnak_backoff_bloblang: 'root = 5'\n", check: func(t *testing.T, r *reader) {
			if r.nakExpr == nil {
				t.Error("nak_backoff_bloblang not parsed")
			}
		}},
		{name: "bad bloblang", yaml: base + "subject: a\nnak_backoff_bloblang: 'root = ('\n", wantErr: true},
		{name: "bad backoff", yaml: base + "subject: a\nnak_backoff: fibonacci\n", wantErr: true},
		{name: "bad deliver", yaml: base + "subject: a\ndeliver: nope\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := parse(t, tt.yaml)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.check != nil {
				tt.check(t, r)
			}
		})
	}
}

func TestNakDelayFor(t *testing.T) {
	unix := func(d time.Duration) string { return strconv.FormatInt(time.Now().Add(d).Unix(), 10) }
	r := &reader{log: service.MockResources().Logger(), nakDelay: 5 * time.Second, nakHeader: "nak_delay_until"}

	tests := []struct {
		name     string
		header   string
		min, max time.Duration
	}{
		{name: "no header uses nak_delay", min: 5 * time.Second, max: 5 * time.Second},
		{name: "future header wins", header: unix(time.Hour), min: 59 * time.Minute, max: time.Hour},
		{name: "past header falls back to nak_delay", header: unix(-time.Hour), min: 5 * time.Second, max: 5 * time.Second},
		{name: "invalid header falls back to nak_delay", header: "soon", min: 5 * time.Second, max: 5 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := nats.Header{}
			if tt.header != "" {
				h.Set("nak_delay_until", tt.header)
			}
			got := r.nakDelayFor(h, 1, nil)
			if got < tt.min || got > tt.max {
				t.Errorf("got %s, want between %s and %s", got, tt.min, tt.max)
			}
		})
	}
}

func TestBackoff(t *testing.T) {
	const s = time.Second
	tests := []struct {
		backoff   string
		delay     time.Duration
		max       time.Duration
		delivered uint64
		want      time.Duration
	}{
		{"constant", 5 * s, 0, 4, 5 * s},
		{"linear", 5 * s, 0, 0, 5 * s},
		{"linear", 5 * s, 0, 3, 15 * s},
		{"linear", 5 * s, 12 * s, 3, 12 * s},
		{"exponential", 5 * s, 0, 1, 5 * s},
		{"exponential", 5 * s, 0, 4, 40 * s},
		{"exponential", 5 * s, 60 * s, 5, 60 * s},
		{"exponential", 0, 60 * s, 5, 0},
		{"exponential", time.Minute, 0, 1000, math.MaxInt64},
		{"linear", time.Minute, 0, math.MaxUint64, math.MaxInt64},
		{"exponential", time.Minute, time.Hour, math.MaxUint64, time.Hour},
	}
	for _, tt := range tests {
		r := &reader{nakDelay: tt.delay, nakBackoff: tt.backoff, nakDelayMax: tt.max}
		if got := r.backoff(tt.delivered); got != tt.want {
			t.Errorf("%s %s max %s, delivery %d: got %s, want %s", tt.backoff, tt.delay, tt.max, tt.delivered, got, tt.want)
		}
	}
}

func TestNakDelayForUsesBackoff(t *testing.T) {
	r := &reader{log: service.MockResources().Logger(), nakDelay: time.Second, nakBackoff: "exponential", nakHeader: "nak_delay_until"}
	if got := r.nakDelayFor(nats.Header{}, 3, nil); got != 4*time.Second {
		t.Errorf("got %s, want 4s", got)
	}
}

func TestNakDelayForBloblang(t *testing.T) {
	unix := func(d time.Duration) string { return strconv.FormatInt(time.Now().Add(d).Unix(), 10) }
	tests := []struct {
		name   string
		expr   string
		header string
		max    time.Duration
		want   time.Duration
	}{
		{name: "seconds from the delivery count", expr: `root = 5 * 2.pow(@nats_num_delivered.number() - 1)`, want: 20 * time.Second},
		{name: "duration string", expr: `root = "1m30s"`, want: 90 * time.Second},
		{name: "fractional seconds", expr: `root = 0.5`, want: 500 * time.Millisecond},
		{name: "capped by nak_delay_max", expr: `root = 600`, max: time.Minute, want: time.Minute},
		{name: "an error falls back to nak_backoff", expr: `root = @missing.number()`, want: 5 * time.Second},
		{name: "a bad result falls back to nak_backoff", expr: `root = "soon"`, want: 5 * time.Second},
		{name: "a deleted message falls back to nak_backoff", expr: `root = deleted()`, want: 5 * time.Second},
		{name: "huge values don't overflow", expr: `root = 1000000000000`, want: math.MaxInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exe, err := bloblang.Parse(tt.expr)
			if err != nil {
				t.Fatal(err)
			}
			r := &reader{log: service.MockResources().Logger(), nakDelay: 5 * time.Second, nakBackoff: "constant",
				nakDelayMax: tt.max, nakExpr: exe, nakHeader: "nak_delay_until"}
			msg := service.NewMessage([]byte("order 1"))
			msg.MetaSet("nats_num_delivered", "3")
			if got := r.nakDelayFor(nats.Header{}, 3, msg); got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}

	t.Run("a future header still wins", func(t *testing.T) {
		exe, _ := bloblang.Parse(`root = 1`)
		r := &reader{log: service.MockResources().Logger(), nakExpr: exe, nakHeader: "nak_delay_until"}
		h := nats.Header{}
		h.Set("nak_delay_until", unix(time.Hour))
		if got := r.nakDelayFor(h, 1, service.NewMessage(nil)); got < 59*time.Minute {
			t.Errorf("got %s, want about an hour", got)
		}
	})
}

type fakeConsumers struct {
	info    *nats.ConsumerInfo
	err     error
	updated *nats.ConsumerConfig
}

func (f *fakeConsumers) ConsumerInfo(string, string, ...nats.JSOpt) (*nats.ConsumerInfo, error) {
	return f.info, f.err
}

func (f *fakeConsumers) UpdateConsumer(_ string, cfg *nats.ConsumerConfig, _ ...nats.JSOpt) (*nats.ConsumerInfo, error) {
	f.updated = cfg
	return &nats.ConsumerInfo{Config: *cfg}, nil
}

func TestEnsureConsumer(t *testing.T) {
	existing := func(maxAckPending int, ackWait time.Duration, deliverSubject string) *fakeConsumers {
		return &fakeConsumers{info: &nats.ConsumerInfo{Config: nats.ConsumerConfig{
			Durable: "d", FilterSubject: "a.>", DeliverSubject: deliverSubject,
			MaxAckPending: maxAckPending, AckWait: ackWait,
		}}}
	}
	newReader := func(bind bool) *reader {
		return &reader{log: service.MockResources().Logger(), stream: "S", durable: "d", bind: bind, maxAckPending: 100, ackWait: time.Minute}
	}

	t.Run("updates changed settings", func(t *testing.T) {
		f := existing(10, time.Second, "inbox")
		if err := newReader(false).ensureConsumer(f); err != nil {
			t.Fatal(err)
		}
		if f.updated == nil || f.updated.MaxAckPending != 100 || f.updated.AckWait != time.Minute || f.updated.FilterSubject != "a.>" {
			t.Errorf("unexpected update: %+v", f.updated)
		}
	})
	t.Run("leaves matching consumer alone", func(t *testing.T) {
		f := existing(100, time.Minute, "inbox")
		if err := newReader(false).ensureConsumer(f); err != nil {
			t.Fatal(err)
		}
		if f.updated != nil {
			t.Errorf("unexpected update: %+v", f.updated)
		}
	})
	t.Run("missing consumer is created by subscribe", func(t *testing.T) {
		if err := newReader(false).ensureConsumer(&fakeConsumers{err: nats.ErrConsumerNotFound}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("bind needs an existing consumer", func(t *testing.T) {
		if err := newReader(true).ensureConsumer(&fakeConsumers{err: nats.ErrConsumerNotFound}); err == nil {
			t.Fatal("want error")
		}
	})
	t.Run("bind detects pull consumer and subject", func(t *testing.T) {
		r := newReader(true)
		if err := r.ensureConsumer(existing(100, time.Minute, "")); err != nil {
			t.Fatal(err)
		}
		if !r.pull || r.subject != "a.>" {
			t.Errorf("pull=%v subject=%q", r.pull, r.subject)
		}
	})
	t.Run("other errors are returned", func(t *testing.T) {
		boom := errors.New("boom")
		if err := newReader(false).ensureConsumer(&fakeConsumers{err: boom}); !errors.Is(err, boom) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestConvertJetStreamMetadataWinsOverHeaders(t *testing.T) {
	r := &reader{log: service.MockResources().Logger(), nakHeader: "nak_delay_until"}
	m := &nats.Msg{
		Subject: "demo.retry",
		Reply:   "$JS.ACK.DEMO.demo.3.10.5.1700000000000000000.0",
		Sub:     &nats.Subscription{},
		Header:  nats.Header{},
	}
	m.Header.Set("nats_num_delivered", "99")
	m.Header.Set("num_retries", "2")

	msg, _, err := r.convert(m)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := msg.MetaGet("nats_num_delivered"); got != "3" {
		t.Errorf("nats_num_delivered = %q, want JetStream's 3", got)
	}
	if got, _ := msg.MetaGet("num_retries"); got != "2" {
		t.Errorf("num_retries = %q, want the header's 2", got)
	}
}

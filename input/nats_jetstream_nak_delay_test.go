package input

import (
	"errors"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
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
			if r.maxAckPending != 1024 || r.ackWait != 30*time.Second || r.nakBackoffMult != 1 || r.nakHeader != "nak_delay_until" {
				t.Errorf("unexpected defaults: %+v", r)
			}
			if r.storage != nats.FileStorage || r.numReplicas != 1 || r.maxAge != 336*time.Hour {
				t.Errorf("unexpected stream defaults: %+v", r)
			}
		}},
		{name: "backoff", yaml: base + "subject: a\nnak_delay: 1s\nnak_backoff_multiplier: 2\nnak_max_delay: 1m\n", check: func(t *testing.T, r *reader) {
			if r.nakDelay != time.Second || r.nakBackoffMult != 2 || r.nakMaxDelay != time.Minute {
				t.Errorf("unexpected backoff: %+v", r)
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
		{name: "multiplier below 1", yaml: base + "subject: a\nnak_backoff_multiplier: 0.5\n", wantErr: true},
		{name: "multiplier NaN", yaml: base + "subject: a\nnak_backoff_multiplier: .nan\n", wantErr: true},
		{name: "multiplier infinite", yaml: base + "subject: a\nnak_backoff_multiplier: .inf\n", wantErr: true},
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

func testReader(delay time.Duration, mult float64, maxDelay time.Duration) *reader {
	return &reader{
		log:            service.MockResources().Logger(),
		nakDelay:       delay,
		nakBackoffMult: mult,
		nakMaxDelay:    maxDelay,
		nakHeader:      "nak_delay_until",
	}
}

func TestBackoff(t *testing.T) {
	tests := []struct {
		name         string
		delay        time.Duration
		mult         float64
		maxDelay     time.Duration
		numDelivered uint64
		want         time.Duration
	}{
		{name: "no nak_delay", mult: 2, numDelivered: 3, want: 0},
		{name: "fixed", delay: time.Second, mult: 1, numDelivered: 5, want: time.Second},
		{name: "first delivery", delay: time.Second, mult: 2, numDelivered: 1, want: time.Second},
		{name: "unknown delivery count", delay: time.Second, mult: 2, numDelivered: 0, want: time.Second},
		{name: "doubles", delay: time.Second, mult: 2, numDelivered: 4, want: 8 * time.Second},
		{name: "fractional", delay: time.Second, mult: 1.5, numDelivered: 3, want: 2250 * time.Millisecond},
		{name: "capped", delay: time.Second, mult: 2, maxDelay: 10 * time.Second, numDelivered: 10, want: 10 * time.Second},
		{name: "no overflow", delay: time.Second, mult: 2, numDelivered: 10_000, want: time.Duration(math.MaxInt64)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := testReader(tt.delay, tt.mult, tt.maxDelay).nakDelayFor(nats.Header{}, tt.numDelivered)
			if got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestNakDelayUntilHeader(t *testing.T) {
	unix := func(d time.Duration) string { return strconv.FormatInt(time.Now().Add(d).Unix(), 10) }
	r := testReader(time.Second, 2, 0)

	tests := []struct {
		name     string
		header   string
		min, max time.Duration
	}{
		{name: "future wins over backoff", header: unix(time.Hour), min: 59 * time.Minute, max: time.Hour},
		{name: "past falls back to backoff", header: unix(-time.Hour), min: 4 * time.Second, max: 4 * time.Second},
		{name: "invalid falls back to backoff", header: "soon", min: 4 * time.Second, max: 4 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := nats.Header{}
			h.Set("nak_delay_until", tt.header)
			got := r.nakDelayFor(h, 3)
			if got < tt.min || got > tt.max {
				t.Errorf("got %s, want between %s and %s", got, tt.min, tt.max)
			}
		})
	}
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

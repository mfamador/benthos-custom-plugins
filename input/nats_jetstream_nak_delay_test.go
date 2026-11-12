package input

import (
	"errors"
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
			if r.maxAckPending != 1024 || r.ackWait != 30*time.Second || r.nakDelay != 0 || r.nakHeader != "nak_delay_until" {
				t.Errorf("unexpected defaults: %+v", r)
			}
			if r.storage != nats.FileStorage || r.numReplicas != 1 || r.maxAge != 336*time.Hour {
				t.Errorf("unexpected stream defaults: %+v", r)
			}
		}},
		{name: "nak delay", yaml: base + "subject: a\nnak_delay: 1s\nnak_delay_until_header: retry_at\n", check: func(t *testing.T, r *reader) {
			if r.nakDelay != time.Second || r.nakHeader != "retry_at" {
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
			got := r.nakDelayFor(h)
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

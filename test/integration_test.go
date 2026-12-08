//go:build integration

package test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cucumber/godog"
	"github.com/nats-io/nats.go"
	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	_ "github.com/redpanda-data/connect/v4/public/components/nats"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	_ "github.com/mfamador/benthos-custom-plugins/input"
)

const (
	backoffPipeline = "../config/pipeline-backoff.yaml"
	plainPipeline   = "../config/pipeline.yaml"
	rejectPipeline  = "../config/pipeline-reject.yaml"
	waitTimeout     = 30 * time.Second
)

// Shorter than pipeline-backoff.yaml's defaults so the scenarios run in seconds.
var testEnv = map[string]string{
	"RETRY_INTERVAL":     "1",
	"MAX_RETRY_INTERVAL": "60",
	"MAX_RETRIES":        "3",
	"RETRY_BACKOFF":      "exponential",
	"SUCCESS_RATE":       "1",
}

var natsURL string

func TestFeatures(t *testing.T) {
	ctx := context.Background()
	ctr, err := tcnats.Run(ctx, "nats:2.12-alpine")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(ctx) })
	if natsURL, err = ctr.ConnectionString(ctx); err != nil {
		t.Fatal(err)
	}

	suite := godog.TestSuite{
		ScenarioInitializer: initScenario,
		Options: &godog.Options{
			Format:   "pretty",
			Paths:    []string{"features"},
			TestingT: t,
			Strict:   true,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("feature tests failed")
	}
}

// event is a message seen on one of the pipeline's output subjects.
type event struct {
	at      time.Time
	body    string
	retries int
	until   int64
}

type world struct {
	nc     *nats.Conn
	js     nats.JetStreamContext
	stream *service.Stream

	mu        sync.Mutex
	events    map[string][]event // by subject
	published map[string]time.Time
}

func initScenario(sc *godog.ScenarioContext) {
	w := &world{events: map[string][]event{}, published: map[string]time.Time{}}

	sc.Step(`^there is no JetStream stream "([^"]*)"$`, w.noStream)
	sc.Step(`^a JetStream stream "([^"]*)" on subjects "([^"]*)"$`, w.addStream)
	sc.Step(`^a durable consumer "([^"]*)" on "([^"]*)" with max_ack_pending (\d+)$`, w.addConsumer)
	sc.Step(`^the backoff pipeline is running$`, func() error { return w.runPipeline(backoffPipeline, nil) })
	sc.Step(`^the backoff pipeline is running with:$`, func(t *godog.Table) error { return w.runPipeline(backoffPipeline, t) })
	sc.Step(`^the reject pipeline is running with:$`, func(t *godog.Table) error { return w.runPipeline(rejectPipeline, t) })
	sc.Step(`^the plain pipeline is running with:$`, func(t *godog.Table) error { return w.runPipeline(plainPipeline, t) })
	sc.Step(`^I publish "([^"]*)" to "([^"]*)"$`, w.publish)
	sc.Step(`^the stream "([^"]*)" exists on subjects "([^"]*)"$`, w.streamExists)
	sc.Step(`^the consumer "([^"]*)" on "([^"]*)" has max_ack_pending (\d+)$`, w.consumerHasMaxAckPending)
	sc.Step(`^"([^"]*)" is processed after (\d+) retries$`, func(body string, n int) error {
		return w.arrives("done.demo", body, n)
	})
	sc.Step(`^"([^"]*)" is dead lettered after (\d+) retries$`, func(body string, n int) error {
		return w.arrives("dead.demo", body, n)
	})
	sc.Step(`^"([^"]*)" is retried after ([\d, ]+) seconds$`, w.retriedAfter)
	sc.Step(`^"([^"]*)" reaches "([^"]*)" after (\d+) retries, (\d+) seconds after it was published$`, w.reachesAfter)

	sc.After(func(ctx context.Context, _ *godog.Scenario, err error) (context.Context, error) {
		if w.stream != nil {
			_ = w.stream.StopWithin(5 * time.Second)
		}
		if w.nc != nil {
			w.nc.Close()
		}
		for k := range testEnv {
			_ = os.Unsetenv(k)
		}
		return ctx, err
	})
}

// noStream connects, watches the output subjects and deletes the stream, so
// every scenario starts empty and the input has to create it.
func (w *world) noStream(name string) error {
	var err error
	if w.nc, err = nats.Connect(natsURL); err != nil {
		return err
	}
	if w.js, err = w.nc.JetStream(); err != nil {
		return err
	}
	for _, subj := range []string{"done.demo", "dead.demo", "demo.retry"} {
		if _, err = w.nc.Subscribe(subj, w.record); err != nil {
			return err
		}
	}
	if err = w.js.DeleteStream(name); err != nil && !errors.Is(err, nats.ErrStreamNotFound) {
		return err
	}
	return nil
}

func (w *world) record(m *nats.Msg) {
	retries, _ := strconv.Atoi(m.Header.Get("num_retries"))
	until, _ := strconv.ParseInt(m.Header.Get("nak_delay_until"), 10, 64)
	w.mu.Lock()
	w.events[m.Subject] = append(w.events[m.Subject], event{at: time.Now(), body: string(m.Data), retries: retries, until: until})
	w.mu.Unlock()
}

func (w *world) eventsOf(subject, body string) []event {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []event
	for _, e := range w.events[subject] {
		if e.body == body {
			out = append(out, e)
		}
	}
	return out
}

func (w *world) addStream(name, subjects string) error {
	_, err := w.js.AddStream(&nats.StreamConfig{Name: name, Subjects: []string{subjects}, Storage: nats.MemoryStorage})
	return err
}

func (w *world) addConsumer(name, stream string, maxAckPending int) error {
	_, err := w.js.AddConsumer(stream, &nats.ConsumerConfig{
		Durable:        name,
		DeliverSubject: nats.NewInbox(),
		AckPolicy:      nats.AckExplicitPolicy,
		AckWait:        30 * time.Second,
		MaxAckPending:  maxAckPending,
	})
	return err
}

// runPipeline runs a config in-process, with testEnv overridden by the step's
// table.
func (w *world) runPipeline(path string, table *godog.Table) error {
	env := map[string]string{"NATS_URL": natsURL}
	for k, v := range testEnv {
		env[k] = v
	}
	if table != nil {
		for _, row := range table.Rows {
			env[row.Cells[0].Value] = row.Cells[1].Value
		}
	}
	for k, v := range env {
		if err := os.Setenv(k, v); err != nil {
			return err
		}
	}

	conf, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	b := service.NewStreamBuilder()
	if err = b.SetYAML(string(conf)); err != nil {
		return err
	}
	if err = b.SetLoggerYAML("level: WARN"); err != nil {
		return err
	}
	if w.stream, err = b.Build(); err != nil {
		return err
	}
	go func() { _ = w.stream.Run(context.Background()) }()
	return nil
}

func (w *world) publish(body, subject string) error {
	w.mu.Lock()
	w.published[body] = time.Now()
	w.mu.Unlock()
	// The stream may not exist until the input has connected.
	return eventually(func() error {
		_, err := w.js.Publish(subject, []byte(body))
		return err
	})
}

func (w *world) streamExists(name, subjects string) error {
	return eventually(func() error {
		info, err := w.js.StreamInfo(name)
		if err != nil {
			return err
		}
		if got := info.Config.Subjects; len(got) != 1 || got[0] != subjects {
			return fmt.Errorf("stream %s has subjects %v, want [%s]", name, got, subjects)
		}
		return nil
	})
}

func (w *world) consumerHasMaxAckPending(name, stream string, want int) error {
	return eventually(func() error {
		info, err := w.js.ConsumerInfo(stream, name)
		if err != nil {
			return err
		}
		if info.Config.MaxAckPending != want {
			return fmt.Errorf("consumer %s has max_ack_pending %d, want %d", name, info.Config.MaxAckPending, want)
		}
		return nil
	})
}

func (w *world) arrives(subject, body string, retries int) error {
	return eventually(func() error {
		got := w.eventsOf(subject, body)
		if len(got) == 0 {
			return fmt.Errorf("%q not on %s", body, subject)
		}
		if got[0].retries != retries {
			return fmt.Errorf("%q on %s after %d retries, want %d", body, subject, got[0].retries, retries)
		}
		return nil
	})
}

// reachesAfter checks the total backoff: the reject pipeline republishes
// nothing, so only the arrival time shows the delays the input NAKed with.
func (w *world) reachesAfter(body, subject string, retries, seconds int) error {
	if err := w.arrives(subject, body, retries); err != nil {
		return err
	}
	arrived := w.eventsOf(subject, body)[0].at
	w.mu.Lock()
	took := arrived.Sub(w.published[body])
	w.mu.Unlock()
	if want := time.Duration(seconds) * time.Second; took < want || took > want+2*time.Second {
		return fmt.Errorf("%q reached %s %s after it was published, want about %s", body, subject, took.Round(time.Millisecond), want)
	}
	return nil
}

// retriedAfter checks each retry's nak_delay_until is the expected delay
// after it was published, and that the next retry waited for it.
func (w *world) retriedAfter(body, list string) error {
	var delays []int
	for _, s := range strings.Split(list, ",") {
		d, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			return err
		}
		delays = append(delays, d)
	}

	var retries []event
	if err := eventually(func() error {
		retries = w.eventsOf("demo.retry", body)
		if len(retries) < len(delays) {
			return fmt.Errorf("%q retried %d times, want %d", body, len(retries), len(delays))
		}
		return nil
	}); err != nil {
		return err
	}

	for i, want := range delays {
		r := retries[i]
		if r.retries != i+1 {
			return fmt.Errorf("retry %d has num_retries %d", i+1, r.retries)
		}
		// nak_delay_until has whole seconds, so allow one second of truncation.
		if got := r.until - r.at.Unix(); got < int64(want)-1 || got > int64(want) {
			return fmt.Errorf("retry %d scheduled %ds ahead, want %ds", i+1, got, want)
		}
		if i+1 < len(retries) {
			if gap := retries[i+1].at.Sub(r.at); gap < time.Duration(want-1)*time.Second {
				return fmt.Errorf("retry %d came %s after retry %d, want about %ds", i+2, gap.Round(time.Millisecond), i+1, want)
			}
		}
	}
	return nil
}

func eventually(f func() error) error {
	deadline := time.Now().Add(waitTimeout)
	for {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

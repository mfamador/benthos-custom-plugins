//go:build integration

package test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cucumber/godog"
	"github.com/nats-io/nats.go"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"gopkg.in/yaml.v3"

	_ "github.com/mfamador/benthos-custom-plugins/input"
)

const waitTimeout = 30 * time.Second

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

type delivery struct {
	at  time.Time
	err error
}

type world struct {
	nc     *nats.Conn
	js     nats.JetStreamContext
	stream *service.Stream

	mu         sync.Mutex
	deliveries map[string][]delivery
}

func initScenario(sc *godog.ScenarioContext) {
	w := &world{deliveries: map[string][]delivery{}}

	sc.Step(`^there is no JetStream stream "([^"]*)"$`, w.noStream)
	sc.Step(`^the stream "([^"]*)" exists on subjects "([^"]*)"$`, w.streamExists)
	sc.Step(`^a JetStream stream "([^"]*)" on subjects "([^"]*)"$`, w.addStream)
	sc.Step(`^a durable consumer "([^"]*)" on "([^"]*)" with max_ack_pending (\d+)$`, w.addConsumer)
	sc.Step(`^the consumer "([^"]*)" on "([^"]*)" has max_ack_pending (\d+)$`, w.consumerHasMaxAckPending)
	sc.Step(`^the pipeline "([^"]*)" is running$`, w.runPipeline)
	sc.Step(`^I publish "([^"]*)" to "([^"]*)"$`, w.publish)
	sc.Step(`^I publish "([^"]*)" to "([^"]*)" with nak_delay_until (\d+)s from now$`, w.publishWithDelayUntil)
	sc.Step(`^"([^"]*)" is processed after (\d+) deliver(?:y|ies)$`, w.processedAfter)
	sc.Step(`^the deliveries of "([^"]*)" are at least (\d+)s apart$`, w.deliveriesApart)
	sc.Step(`^delivery (\d+) of "([^"]*)" is at least (\d+)s after delivery (\d+)$`, w.deliveryAfter)

	sc.After(func(ctx context.Context, _ *godog.Scenario, err error) (context.Context, error) {
		if w.stream != nil {
			_ = w.stream.StopWithin(5 * time.Second)
		}
		if w.nc != nil {
			w.nc.Close()
		}
		return ctx, err
	})
}

// noStream deletes the stream so every scenario starts empty and the input
// has to create it.
func (w *world) noStream(name string) error {
	var err error
	if w.nc, err = nats.Connect(natsURL); err != nil {
		return err
	}
	if w.js, err = w.nc.JetStream(); err != nil {
		return err
	}
	if err = w.js.DeleteStream(name); err != nil && !errors.Is(err, nats.ErrStreamNotFound) {
		return err
	}
	return nil
}

func (w *world) streamExists(name, subjects string) error {
	deadline := time.Now().Add(waitTimeout)
	for {
		info, err := w.js.StreamInfo(name)
		if err == nil {
			if got := info.Config.Subjects; len(got) != 1 || got[0] != subjects {
				return fmt.Errorf("stream %s has subjects %v, want [%s]", name, got, subjects)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("stream %s not created: %w", name, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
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

func (w *world) consumerHasMaxAckPending(name, stream string, want int) error {
	deadline := time.Now().Add(waitTimeout)
	for {
		info, err := w.js.ConsumerInfo(stream, name)
		if err == nil && info.Config.MaxAckPending == want {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return err
			}
			return fmt.Errorf("consumer %s has max_ack_pending %d, want %d", name, info.Config.MaxAckPending, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (w *world) runPipeline(path string) error {
	conf, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	_ = os.Setenv("NATS_URL", natsURL)

	// Only the input and processors are used: SetYAML would also add the
	// default reject output next to the consumer func.
	var spec struct {
		Input    yaml.Node `yaml:"input"`
		Pipeline struct {
			Processors []yaml.Node `yaml:"processors"`
		} `yaml:"pipeline"`
	}
	if err = yaml.Unmarshal([]byte(os.ExpandEnv(string(conf))), &spec); err != nil {
		return err
	}

	b := service.NewStreamBuilder()
	if err = b.SetLoggerYAML("level: WARN"); err != nil {
		return err
	}
	if err = b.AddInputYAML(nodeYAML(&spec.Input)); err != nil {
		return err
	}
	for i := range spec.Pipeline.Processors {
		if err = b.AddProcessorYAML(nodeYAML(&spec.Pipeline.Processors[i])); err != nil {
			return err
		}
	}
	if err = b.AddConsumerFunc(w.record); err != nil {
		return err
	}
	if w.stream, err = b.Build(); err != nil {
		return err
	}
	go func() { _ = w.stream.Run(context.Background()) }()
	return nil
}

func nodeYAML(n *yaml.Node) string {
	b, _ := yaml.Marshal(n)
	return string(b)
}

// record stores every delivery and returns the processing error, so the
// input NAKs failed messages.
func (w *world) record(_ context.Context, m *service.Message) error {
	body, _ := m.AsBytes()
	w.mu.Lock()
	w.deliveries[string(body)] = append(w.deliveries[string(body)], delivery{at: time.Now(), err: m.GetError()})
	w.mu.Unlock()
	return m.GetError()
}

func (w *world) publish(body, subject string) error {
	_, err := w.js.Publish(subject, []byte(body))
	return err
}

func (w *world) publishWithDelayUntil(body, subject string, secs int) error {
	msg := nats.NewMsg(subject)
	msg.Data = []byte(body)
	// Rounded up: the header has whole seconds, so truncating could undershoot.
	until := time.Now().Add(time.Duration(secs)*time.Second + time.Second - 1).Unix()
	msg.Header.Set("nak_delay_until", strconv.FormatInt(until, 10))
	_, err := w.js.PublishMsg(msg)
	return err
}

func (w *world) get(body string) []delivery {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]delivery(nil), w.deliveries[body]...)
}

func (w *world) processedAfter(body string, n int) error {
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		d := w.get(body)
		if len(d) > 0 && d[len(d)-1].err == nil {
			if len(d) != n {
				return fmt.Errorf("%q processed after %d deliveries, want %d", body, len(d), n)
			}
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("%q not processed within %s (%d deliveries)", body, waitTimeout, len(w.get(body)))
}

func (w *world) deliveriesApart(body string, secs int) error {
	d := w.get(body)
	for i := 1; i < len(d); i++ {
		if err := w.deliveryAfter(i+1, body, secs, i); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) deliveryAfter(later int, body string, secs, earlier int) error {
	d := w.get(body)
	if later > len(d) || earlier < 1 {
		return fmt.Errorf("%q has only %d deliveries", body, len(d))
	}
	gap := d[later-1].at.Sub(d[earlier-1].at)
	if gap < time.Duration(secs)*time.Second {
		return fmt.Errorf("delivery %d of %q came %s after delivery %d, want at least %ds", later, body, gap.Round(time.Millisecond), earlier, secs)
	}
	return nil
}

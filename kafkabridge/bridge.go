// Package kafkabridge adds scheduled delivery to an existing Kafka cluster.
//
// Producers keep using their normal Kafka client in any language. To schedule
// a message they produce it to the schedule topic (default
// "chronoq.schedule") with two headers:
//
//	chronoq-target      the topic it should finally land in (required)
//	chronoq-deliver-at  when: unix milliseconds or RFC 3339
//	   or chronoq-delay   how long after the record's timestamp: "30s", "15m", or milliseconds
//
// The bridge consumes the schedule topic, holds each record in an embedded
// chronoq broker, and at the due time produces it to the target topic with
// the original key, value and headers. Consumers of the target topic need no
// changes at all.
//
// Delivery is at-least-once end to end: a Kafka offset is committed only
// after the record is durably stored, and a stored record is acknowledged
// only after Kafka has accepted it on the target topic.
package kafkabridge

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Anish241/chronoq"
)

// Header names understood (and written) by the bridge.
const (
	HeaderTarget       = "chronoq-target"
	HeaderDeliverAt    = "chronoq-deliver-at"
	HeaderDelay        = "chronoq-delay"
	HeaderScheduledFor = "chronoq-scheduled-for" // added on delivery, RFC 3339
	// HeaderSource is added on delivery: "<topic>/<partition>/<offset>" of
	// the original record on the schedule topic. Unique per scheduled record,
	// so consumers can use it to drop the rare duplicate after a crash.
	HeaderSource = "chronoq-source"
	HeaderError  = "chronoq-error" // on records sent to the invalid topic
)

// Config configures a Bridge.
type Config struct {
	// Brokers are Kafka seed brokers, e.g. []string{"localhost:9092"}.
	Brokers []string
	// ScheduleTopic is where producers send records to be scheduled.
	// Default "chronoq.schedule".
	ScheduleTopic string
	// InvalidTopic receives records that can't be scheduled (missing target,
	// bad time) or can't be delivered (e.g. the target topic doesn't exist).
	// Default "chronoq.invalid".
	InvalidTopic string
	// Group is the Kafka consumer group the bridge uses. Run several bridges
	// with the same Group and separate data dirs to share the load.
	// Default "chronoq-bridge".
	Group string
	// Store holds scheduled records. Required. Open it with a data dir that
	// survives restarts.
	Store *chronoq.Broker
	// StorePartitions for the internal chronoq topic. Default 8.
	StorePartitions int
	// KafkaOpts are extra franz-go options for both clients (TLS, SASL, ...).
	KafkaOpts []kgo.Opt
	// Logf for errors. Default log.Printf.
	Logf func(format string, args ...any)
}

const storeTopic = "kafka-bridge"

// Bridge moves records from the schedule topic to their target topics at
// their scheduled times.
type Bridge struct {
	cfg Config
	in  *kgo.Client // consumes the schedule topic
	out *kgo.Client // produces to target and invalid topics
}

// New validates cfg and connects to Kafka.
func New(cfg Config) (*Bridge, error) {
	if cfg.Store == nil {
		return nil, errors.New("kafkabridge: Config.Store is required")
	}
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafkabridge: Config.Brokers is required")
	}
	if cfg.ScheduleTopic == "" {
		cfg.ScheduleTopic = "chronoq.schedule"
	}
	if cfg.InvalidTopic == "" {
		cfg.InvalidTopic = "chronoq.invalid"
	}
	if cfg.Group == "" {
		cfg.Group = "chronoq-bridge"
	}
	if cfg.StorePartitions <= 0 {
		cfg.StorePartitions = 8
	}
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	if err := cfg.Store.CreateTopic(storeTopic, cfg.StorePartitions); err != nil {
		return nil, err
	}

	in, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.ScheduleTopic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	}, cfg.KafkaOpts...)...)
	if err != nil {
		return nil, err
	}
	out, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RecordDeliveryTimeout(30 * time.Second),
		kgo.ProducerLinger(0),
	}, cfg.KafkaOpts...)...)
	if err != nil {
		in.Close()
		return nil, err
	}
	return &Bridge{cfg: cfg, in: in, out: out}, nil
}

// Run moves records until ctx is done or a fatal error occurs.
func (b *Bridge) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, loop := range []func(context.Context) error{b.ingest, b.deliver} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := loop(ctx); err != nil && ctx.Err() == nil {
				errs <- err
				cancel()
			}
		}()
	}
	wg.Wait()
	close(errs)
	if err, ok := <-errs; ok {
		return err
	}
	return ctx.Err()
}

// Close disconnects from Kafka. The Store is not closed.
func (b *Bridge) Close() {
	b.in.Close()
	b.out.Close()
}

// ingest: schedule topic -> chronoq.
func (b *Bridge) ingest(ctx context.Context) error {
	for {
		fetches := b.in.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(t string, p int32, err error) {
			b.cfg.Logf("kafkabridge: fetch %s/%d: %v", t, p, err)
		})

		var invalid []*kgo.Record
		var storeErr error
		stored := 0
		fetches.EachRecord(func(r *kgo.Record) {
			if storeErr != nil {
				return
			}
			rec, err := toChronoq(r)
			if err != nil {
				invalid = append(invalid, invalidRecord(b.cfg.InvalidTopic, r, err))
				return
			}
			if _, err := b.cfg.Store.Produce(storeTopic, rec); err != nil {
				storeErr = err
				return
			}
			stored++
		})
		if storeErr != nil {
			return fmt.Errorf("kafkabridge: storing scheduled record: %w", storeErr)
		}
		if stored > 0 {
			// One fsync for the whole batch, before we tell Kafka we have it.
			if err := b.cfg.Store.Sync(storeTopic); err != nil {
				return fmt.Errorf("kafkabridge: sync: %w", err)
			}
		}
		if len(invalid) > 0 {
			b.cfg.Logf("kafkabridge: %d record(s) on %s could not be scheduled; sent to %s", len(invalid), b.cfg.ScheduleTopic, b.cfg.InvalidTopic)
			if err := b.out.ProduceSync(ctx, invalid...).FirstErr(); err != nil {
				return fmt.Errorf("kafkabridge: writing to %s: %w", b.cfg.InvalidTopic, err)
			}
		}
		// Commit even if we're shutting down: the batch is already stored, and
		// committing now is what keeps a normal restart free of duplicates.
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := b.in.CommitUncommittedOffsets(cctx); err != nil {
			// Not fatal: the records will be re-read and scheduled again.
			b.cfg.Logf("kafkabridge: commit: %v", err)
		}
		cancel()
		b.in.AllowRebalance()
	}
}

// deliver: chronoq (once due) -> target topics.
func (b *Bridge) deliver(ctx context.Context) error {
	cons, err := b.cfg.Store.Subscribe("kafka-bridge-out", storeTopic, chronoq.ConsumerOptions{})
	if err != nil {
		return err
	}
	defer cons.Close()
	for {
		msgs, err := cons.Poll(ctx, 1000)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		recs := make([]*kgo.Record, len(msgs))
		for i, m := range msgs {
			recs[i] = toKafka(m)
		}
		results := b.out.ProduceSync(ctx, recs...)
		if ctx.Err() != nil {
			return nil // shutting down: not acked, so redelivered after restart
		}
		var failed []*kgo.Record
		for _, r := range results {
			if r.Err != nil {
				b.cfg.Logf("kafkabridge: delivering to %s failed: %v", r.Record.Topic, r.Err)
				failed = append(failed, invalidRecord(b.cfg.InvalidTopic, r.Record, r.Err))
			}
		}
		if len(failed) > 0 {
			if err := b.out.ProduceSync(ctx, failed...).FirstErr(); err != nil {
				return fmt.Errorf("kafkabridge: writing to %s: %w", b.cfg.InvalidTopic, err)
			}
		}
		if err := cons.Commit(); err != nil && !errors.Is(err, chronoq.ErrRebalanced) {
			return err
		}
	}
}

// toChronoq turns a record from the schedule topic into a chronoq record.
// The target topic travels as a header.
func toChronoq(r *kgo.Record) (chronoq.Record, error) {
	var target, at, delay string
	headers := make([]chronoq.Header, 0, len(r.Headers))
	for _, h := range r.Headers {
		switch h.Key {
		case HeaderTarget:
			target = string(h.Value)
		case HeaderDeliverAt:
			at = string(h.Value)
		case HeaderDelay:
			delay = string(h.Value)
		default:
			headers = append(headers, chronoq.Header{Key: h.Key, Value: h.Value})
		}
	}
	if target == "" {
		return chronoq.Record{}, fmt.Errorf("missing %s header", HeaderTarget)
	}
	when, err := deliveryTime(at, delay, r.Timestamp)
	if err != nil {
		return chronoq.Record{}, err
	}
	headers = append(headers,
		chronoq.Header{Key: HeaderTarget, Value: []byte(target)},
		chronoq.Header{Key: HeaderSource, Value: []byte(fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset))},
	)
	value := r.Value
	if value == nil {
		value = []byte{}
	}
	return chronoq.Record{Key: r.Key, Value: value, Headers: headers, DeliverAt: when}, nil
}

// deliveryTime resolves the deliver-at / delay headers. Zero means now.
func deliveryTime(at, delay string, recordTime time.Time) (time.Time, error) {
	if at != "" {
		if ms, err := strconv.ParseInt(at, 10, 64); err == nil {
			return time.UnixMilli(ms), nil
		}
		t, err := time.Parse(time.RFC3339Nano, at)
		if err != nil {
			return time.Time{}, fmt.Errorf("bad %s %q: want unix milliseconds or RFC 3339", HeaderDeliverAt, at)
		}
		return t, nil
	}
	if delay != "" {
		d, err := time.ParseDuration(delay)
		if err != nil {
			ms, err2 := strconv.ParseInt(delay, 10, 64)
			if err2 != nil {
				return time.Time{}, fmt.Errorf("bad %s %q: want a duration like 30s or milliseconds", HeaderDelay, delay)
			}
			d = time.Duration(ms) * time.Millisecond
		}
		if d < 0 {
			return time.Time{}, fmt.Errorf("negative %s %q", HeaderDelay, delay)
		}
		if recordTime.IsZero() {
			recordTime = time.Now()
		}
		return recordTime.Add(d), nil
	}
	return time.Time{}, nil
}

// toKafka turns a due chronoq message back into a record for its target.
func toKafka(m chronoq.Message) *kgo.Record {
	r := &kgo.Record{Key: m.Key, Value: m.Value}
	for _, h := range m.Headers {
		if h.Key == HeaderTarget {
			r.Topic = string(h.Value)
			continue
		}
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: HeaderScheduledFor, Value: []byte(m.DeliverAt.UTC().Format(time.RFC3339Nano))})
	return r
}

func invalidRecord(topic string, r *kgo.Record, cause error) *kgo.Record {
	headers := append([]kgo.RecordHeader(nil), r.Headers...)
	if r.Topic != "" && !hasHeader(headers, HeaderTarget) {
		headers = append(headers, kgo.RecordHeader{Key: HeaderTarget, Value: []byte(r.Topic)})
	}
	headers = append(headers, kgo.RecordHeader{Key: HeaderError, Value: []byte(cause.Error())})
	return &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: headers}
}

func hasHeader(hs []kgo.RecordHeader, key string) bool {
	for _, h := range hs {
		if h.Key == key {
			return true
		}
	}
	return false
}

// ScheduleAt returns the headers that make the bridge deliver a record to
// target at the given time. For franz-go producers; other clients just set
// the same two headers.
func ScheduleAt(target string, at time.Time) []kgo.RecordHeader {
	return []kgo.RecordHeader{
		{Key: HeaderTarget, Value: []byte(target)},
		{Key: HeaderDeliverAt, Value: []byte(strconv.FormatInt(at.UnixMilli(), 10))},
	}
}

// ScheduleAfter returns headers for delivery d after the record is produced.
func ScheduleAfter(target string, d time.Duration) []kgo.RecordHeader {
	return []kgo.RecordHeader{
		{Key: HeaderTarget, Value: []byte(target)},
		{Key: HeaderDelay, Value: []byte(strings.TrimSpace(d.String()))},
	}
}

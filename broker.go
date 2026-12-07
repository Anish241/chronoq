// Package chronoq is an embeddable, Kafka-style partitioned log with
// scheduled delivery: every record carries a DeliverAt time and consumers
// only see it once that time has passed.
//
// Model:
//   - A Broker owns topics; a topic has N partitions.
//   - Producers append Records; the key picks the partition.
//   - Consumers join a consumer group; partitions are split across the
//     group's members, and each group tracks committed offsets.
//   - Delivery is at-least-once: commit after processing.
package chronoq

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrClosed        = errors.New("chronoq: broker closed")
	ErrTopicNotFound = errors.New("chronoq: topic not found")
	ErrTopicExists   = errors.New("chronoq: topic exists with a different partition count")
	ErrInvalidName   = errors.New("chronoq: names must match [A-Za-z0-9._-]{1,200}")
)

var nameRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,200}$`)

// Options configures a Broker.
type Options struct {
	// Dir is where all data lives. Required.
	Dir string
	// SegmentBytes is the log segment roll size. Default 64 MiB.
	SegmentBytes int64
	// SyncWrites fsyncs on every produce and every scheduler release.
	// Off by default (like Kafka, durability then relies on the OS page
	// cache plus periodic syncs at checkpoints).
	SyncWrites bool
	// CheckpointInterval is how often scheduler state is checkpointed and
	// fully-released delay segments are deleted. Default 5s.
	CheckpointInterval time.Duration
	// Clock overrides the time source (tests). Default: wall clock.
	Clock Clock
	// Logf receives background errors. Default: log.Printf.
	Logf func(format string, args ...any)
}

// Broker is an embedded chronoq instance. Safe for concurrent use.
type Broker struct {
	opts  Options
	clock Clock

	mu      sync.RWMutex
	topics  map[string]*topic
	groups  map[groupKey]*group
	closed  bool
	closing chan struct{}

	offsets *offsetStore
}

type topic struct {
	name  string
	parts []*partition
	rr    atomic.Uint64

	notifyMu sync.Mutex
	notify   chan struct{}
}

// signal wakes every consumer blocked on this topic.
func (t *topic) signal() {
	t.notifyMu.Lock()
	close(t.notify)
	t.notify = make(chan struct{})
	t.notifyMu.Unlock()
}

func (t *topic) waitCh() <-chan struct{} {
	t.notifyMu.Lock()
	defer t.notifyMu.Unlock()
	return t.notify
}

type topicMeta struct {
	Partitions int `json:"partitions"`
}

// Open opens or creates a broker rooted at opts.Dir, recovering all topics.
func Open(opts Options) (*Broker, error) {
	if opts.Dir == "" {
		return nil, errors.New("chronoq: Options.Dir is required")
	}
	if opts.CheckpointInterval <= 0 {
		opts.CheckpointInterval = 5 * time.Second
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	if opts.Logf == nil {
		opts.Logf = log.Printf
	}
	if err := os.MkdirAll(filepath.Join(opts.Dir, "topics"), 0o755); err != nil {
		return nil, err
	}
	offsets, err := openOffsetStore(filepath.Join(opts.Dir, "groups"))
	if err != nil {
		return nil, err
	}
	offsets.sync = opts.SyncWrites
	b := &Broker{
		opts:    opts,
		clock:   opts.Clock,
		topics:  map[string]*topic{},
		groups:  map[groupKey]*group{},
		closing: make(chan struct{}),
		offsets: offsets,
	}
	entries, err := os.ReadDir(filepath.Join(opts.Dir, "topics"))
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(opts.Dir, "topics", e.Name(), "meta.json"))
		if err != nil {
			continue // half-created topic; ignore
		}
		var m topicMeta
		if err := json.Unmarshal(data, &m); err != nil {
			b.closeTopics()
			return nil, fmt.Errorf("chronoq: topic %s: %w", e.Name(), err)
		}
		t, err := b.openTopic(e.Name(), m.Partitions)
		if err != nil {
			b.closeTopics()
			return nil, err
		}
		b.topics[e.Name()] = t
	}
	return b, nil
}

func (b *Broker) logf(format string, args ...any) { b.opts.Logf(format, args...) }

func (b *Broker) topicDir(name string) string { return filepath.Join(b.opts.Dir, "topics", name) }

func (b *Broker) openTopic(name string, n int) (*topic, error) {
	t := &topic{name: name, notify: make(chan struct{})}
	for i := 0; i < n; i++ {
		p, err := openPartition(b, t, i, filepath.Join(b.topicDir(name), strconv.Itoa(i)))
		if err != nil {
			for _, p := range t.parts {
				p.close()
			}
			return nil, fmt.Errorf("chronoq: open %s/%d: %w", name, i, err)
		}
		t.parts = append(t.parts, p)
	}
	return t, nil
}

// CreateTopic creates a topic with the given number of partitions. It is a
// no-op if the topic already exists with the same partition count.
func (b *Broker) CreateTopic(name string, partitions int) error {
	if !nameRE.MatchString(name) {
		return ErrInvalidName
	}
	if partitions < 1 {
		return errors.New("chronoq: partitions must be >= 1")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if t, ok := b.topics[name]; ok {
		if len(t.parts) != partitions {
			return ErrTopicExists
		}
		return nil
	}
	if err := os.MkdirAll(b.topicDir(name), 0o755); err != nil {
		return err
	}
	t, err := b.openTopic(name, partitions)
	if err != nil {
		return err
	}
	data, _ := json.Marshal(topicMeta{Partitions: partitions})
	if err := writeFileAtomic(filepath.Join(b.topicDir(name), "meta.json"), data); err != nil {
		for _, p := range t.parts {
			p.close()
		}
		return err
	}
	b.topics[name] = t
	return nil
}

func (b *Broker) getTopic(name string) (*topic, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, ErrClosed
	}
	t, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFound
	}
	return t, nil
}

// Receipt describes where a produced record went.
type Receipt struct {
	Partition int
	// Scheduled is true if the record is waiting in the delay log; Offset is
	// then its delay-log offset (the ready-log offset is assigned on release).
	// Otherwise Offset is its ready-log offset.
	Scheduled bool
	Offset    uint64
}

// Produce appends a record to topic. If rec.DeliverAt is in the future the
// record is held by the scheduler and becomes consumable at that time.
func (b *Broker) Produce(topicName string, rec Record) (Receipt, error) {
	t, err := b.getTopic(topicName)
	if err != nil {
		return Receipt{}, err
	}
	var pid int
	if rec.Key != nil {
		h := fnv.New32a()
		h.Write(rec.Key)
		pid = int(h.Sum32() % uint32(len(t.parts)))
	} else {
		pid = int(t.rr.Add(1) % uint64(len(t.parts)))
	}
	now := b.clock.Now().UnixNano()
	sr := &storedRecord{
		producedAt: now,
		deliverAt:  now,
		source:     -1,
		key:        rec.Key,
		value:      rec.Value,
		headers:    rec.Headers,
	}
	if !rec.DeliverAt.IsZero() {
		sr.deliverAt = rec.DeliverAt.UnixNano()
	}
	scheduled, off, err := t.parts[pid].produce(sr)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{Partition: pid, Scheduled: scheduled, Offset: off}, nil
}

// Publish is shorthand for an immediate Produce.
func (b *Broker) Publish(topic string, key, value []byte) (Receipt, error) {
	return b.Produce(topic, Record{Key: key, Value: value})
}

// Schedule is shorthand for Produce with a DeliverAt time.
func (b *Broker) Schedule(topic string, key, value []byte, at time.Time) (Receipt, error) {
	return b.Produce(topic, Record{Key: key, Value: value, DeliverAt: at})
}

// Sync fsyncs every log of topic. Produce a batch, then Sync once, to get
// durability without paying an fsync per record.
func (b *Broker) Sync(topicName string) error {
	t, err := b.getTopic(topicName)
	if err != nil {
		return err
	}
	for _, p := range t.parts {
		if err := p.delay.Sync(); err != nil {
			return err
		}
		if err := p.ready.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// PartitionStats is a point-in-time view of one partition.
type PartitionStats struct {
	Partition      int
	Scheduled      int       // records waiting for their DeliverAt
	NextDeliverAt  time.Time // zero if nothing scheduled
	ReadyEndOffset uint64    // offset the next ready record will get
}

// Stats returns per-partition stats for a topic.
func (b *Broker) Stats(topicName string) ([]PartitionStats, error) {
	t, err := b.getTopic(topicName)
	if err != nil {
		return nil, err
	}
	out := make([]PartitionStats, len(t.parts))
	for i, p := range t.parts {
		out[i] = p.stats()
	}
	return out, nil
}

// Close stops schedulers (checkpointing their state), closes consumers'
// wait loops and closes all logs.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	close(b.closing)
	b.mu.Unlock()
	return b.closeTopics()
}

func (b *Broker) closeTopics() error {
	var first error
	for _, t := range b.topics {
		for _, p := range t.parts {
			if err := p.close(); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}

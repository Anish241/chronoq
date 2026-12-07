package chronoq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/Anish241/chronoq/internal/wal"
)

var (
	// ErrRebalanced is returned by Commit when the group was rebalanced since
	// the last Poll; the uncommitted messages will be redelivered.
	ErrRebalanced = errors.New("chronoq: group rebalanced, commit rejected")
	// ErrConsumerClosed is returned after Consumer.Close.
	ErrConsumerClosed = errors.New("chronoq: consumer closed")
	// ErrNotAssigned is returned when committing a partition this consumer does not own.
	ErrNotAssigned = errors.New("chronoq: partition not assigned to this consumer")
)

// StartPosition decides where a group starts on a partition with no
// committed offset.
type StartPosition int

const (
	StartEarliest StartPosition = iota // from the oldest ready record
	StartLatest                        // only records that become ready from now on
)

// ConsumerOptions configures Subscribe.
type ConsumerOptions struct {
	Start StartPosition
}

type groupKey struct{ group, topic string }

// group is the in-process coordinator for one (group, topic) pair.
type group struct {
	key   groupKey
	topic *topic

	mu         sync.Mutex
	members    []*Consumer
	generation uint64
	assign     map[*Consumer][]int
}

// rebalance redistributes partitions round-robin over members in join order.
// Caller holds g.mu.
func (g *group) rebalance() {
	g.generation++
	g.assign = make(map[*Consumer][]int, len(g.members))
	if len(g.members) > 0 {
		for pid := range g.topic.parts {
			m := g.members[pid%len(g.members)]
			g.assign[m] = append(g.assign[m], pid)
		}
	}
	g.topic.signal() // wake blocked Polls so they pick up the new assignment
}

// Consumer reads a topic as a member of a consumer group. It is safe for
// concurrent use: e.g. one goroutine may Poll while others commit.
type Consumer struct {
	b      *Broker
	g      *group
	opts   ConsumerOptions
	id     uint64
	closed atomic.Bool
	done   chan struct{}

	mu    sync.Mutex // guards the fields below; never held while Poll waits
	gen   uint64
	parts []int
	pos   map[int]uint64
	rr    int
}

var consumerSeq atomic.Uint64

// Subscribe joins consumer group `group` on topic. Partitions are shared
// among all consumers of the same group; different groups each get every
// message.
func (b *Broker) Subscribe(groupName, topicName string, opts ConsumerOptions) (*Consumer, error) {
	if !nameRE.MatchString(groupName) {
		return nil, ErrInvalidName
	}
	t, err := b.getTopic(topicName)
	if err != nil {
		return nil, err
	}
	key := groupKey{groupName, topicName}
	b.mu.Lock()
	g, ok := b.groups[key]
	if !ok {
		g = &group{key: key, topic: t}
		b.groups[key] = g
	}
	b.mu.Unlock()

	c := &Consumer{b: b, g: g, opts: opts, id: consumerSeq.Add(1), done: make(chan struct{})}
	g.mu.Lock()
	g.members = append(g.members, c)
	g.rebalance()
	g.mu.Unlock()
	return c, nil
}

// Assignment returns the partitions currently owned by this consumer.
func (c *Consumer) Assignment() []int {
	c.g.mu.Lock()
	defer c.g.mu.Unlock()
	return append([]int(nil), c.g.assign[c]...)
}

func (c *Consumer) syncAssignment() {
	c.g.mu.Lock()
	gen := c.g.generation
	parts := append([]int(nil), c.g.assign[c]...)
	c.g.mu.Unlock()
	if gen == c.gen {
		return
	}
	c.gen = gen
	c.parts = parts
	c.pos = make(map[int]uint64, len(parts))
	for _, pid := range parts {
		p := c.g.topic.parts[pid]
		if off, ok := c.b.offsets.get(c.g.key, pid); ok {
			c.pos[pid] = off
		} else if c.opts.Start == StartLatest {
			c.pos[pid] = p.ready.Next()
		} else {
			c.pos[pid] = p.ready.Oldest()
		}
	}
}

// Poll returns up to max ready messages, blocking until at least one is
// available, ctx is done, or the consumer/broker is closed.
func (c *Consumer) Poll(ctx context.Context, max int) ([]Message, error) {
	if max <= 0 {
		max = 500
	}
	for {
		if c.closed.Load() {
			return nil, ErrConsumerClosed
		}
		select {
		case <-c.b.closing:
			return nil, ErrClosed
		default:
		}
		// Take the wait channel before reading so an append that lands
		// between the read and the wait is not missed.
		wait := c.g.topic.waitCh()
		c.mu.Lock()
		c.syncAssignment()
		msgs, err := c.fetch(max)
		c.mu.Unlock()
		if len(msgs) > 0 || err != nil {
			return msgs, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		case <-c.done:
			return nil, ErrConsumerClosed
		case <-c.b.closing:
			return nil, ErrClosed
		}
	}
}

func (c *Consumer) fetch(max int) ([]Message, error) {
	var out []Message
	n := len(c.parts)
	for i := 0; i < n && len(out) < max; i++ {
		pid := c.parts[(c.rr+i)%n]
		p := c.g.topic.parts[pid]
		for len(out) < max {
			off := c.pos[pid]
			data, err := p.ready.Read(off)
			if errors.Is(err, wal.ErrOutOfRange) {
				break
			}
			if errors.Is(err, wal.ErrTruncated) {
				c.pos[pid] = p.ready.Oldest()
				continue
			}
			if err != nil {
				return out, fmt.Errorf("chronoq: read %s/%d@%d: %w", p.topic.name, pid, off, err)
			}
			r, err := decodeRecord(data)
			if err != nil {
				return out, fmt.Errorf("chronoq: decode %s/%d@%d: %w", p.topic.name, pid, off, err)
			}
			out = append(out, r.toMessage(p.topic.name, pid, off))
			c.pos[pid] = off + 1
		}
	}
	if n > 0 {
		c.rr = (c.rr + 1) % n
	}
	return out, nil
}

// Commit durably records the consumer's position on every owned partition
// (everything returned by Poll so far counts as processed).
func (c *Consumer) Commit() error {
	if c.closed.Load() {
		return ErrConsumerClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.current() {
		return ErrRebalanced
	}
	return c.b.offsets.commit(c.g.key, c.pos)
}

// CommitMessage commits up to and including m.
func (c *Consumer) CommitMessage(m Message) error {
	return c.CommitOffset(m.Partition, m.Offset+1)
}

// CommitOffset records next as the offset the group resumes from on
// partition (the last processed offset + 1).
func (c *Consumer) CommitOffset(partition int, next uint64) error {
	if c.closed.Load() {
		return ErrConsumerClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.current() {
		return ErrRebalanced
	}
	if _, ok := c.pos[partition]; !ok {
		return ErrNotAssigned
	}
	return c.b.offsets.commit(c.g.key, map[int]uint64{partition: next})
}

func (c *Consumer) current() bool {
	c.g.mu.Lock()
	defer c.g.mu.Unlock()
	return c.g.generation == c.gen
}

// Close leaves the group (triggering a rebalance). Uncommitted messages will
// be redelivered to whichever member takes over the partition.
func (c *Consumer) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	close(c.done)
	g := c.g
	g.mu.Lock()
	for i, m := range g.members {
		if m == c {
			g.members = append(g.members[:i], g.members[i+1:]...)
			break
		}
	}
	g.rebalance()
	g.mu.Unlock()
	return nil
}

// Lag returns, per owned partition, how many ready messages are past this
// consumer's position.
func (c *Consumer) Lag() map[int]uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[int]uint64{}
	for pid, off := range c.pos {
		end := c.g.topic.parts[pid].ready.Next()
		if end > off {
			out[pid] = end - off
		} else {
			out[pid] = 0
		}
	}
	return out
}

// offsetStore persists committed offsets: one JSON file per group,
// {topic: {partition: nextOffset}}.
type offsetStore struct {
	dir string
	// sync fsyncs each commit. Off by default: a commit lost in a crash only
	// means some messages are delivered again, which at-least-once allows.
	sync bool
	mu   sync.Mutex
	data map[string]map[string]map[int]uint64 // group -> topic -> partition -> offset
}

func openOffsetStore(dir string) (*offsetStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &offsetStore{dir: dir, data: map[string]map[string]map[int]uint64{}}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		name := e.Name()
		if filepath.Ext(name) != ".json" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		var m map[string]map[int]uint64
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("chronoq: offsets %s: %w", name, err)
		}
		s.data[name[:len(name)-len(".json")]] = m
	}
	return s, nil
}

func (s *offsetStore) get(k groupKey, pid int) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	off, ok := s.data[k.group][k.topic][pid]
	return off, ok
}

func (s *offsetStore) commit(k groupKey, offs map[int]uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.data[k.group]
	if g == nil {
		g = map[string]map[int]uint64{}
		s.data[k.group] = g
	}
	t := g[k.topic]
	if t == nil {
		t = map[int]uint64{}
		g[k.topic] = t
	}
	for pid, off := range offs {
		t[pid] = off
	}
	raw, err := json.Marshal(g)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, k.group+".json")
	if s.sync {
		return writeFileAtomic(path, raw)
	}
	// Still atomic (write + rename), just not forced to disk.
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

package chronoq

import (
	"container/heap"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Anish241/chronoq/internal/wal"
)

// A partition owns two logs:
//
//	delay log — every record produced with a future DeliverAt, in arrival order
//	ready log — what consumers read, in the order records became due
//
// A per-partition scheduler goroutine keeps a min-heap of (deliverAt,
// delayOffset) for every not-yet-released record. When the head is due it
// copies the record from the delay log into the ready log, tagging it with
// its source delay offset. That tag is what makes the hand-off idempotent
// across crashes (see recover / checkpoint).
type partition struct {
	topic *topic
	id    int
	dir   string
	b     *Broker

	delay *wal.Log
	ready *wal.Log

	// mu guards pending and serialises delay-log appends with heap pushes so
	// a checkpoint can never observe an appended-but-not-yet-queued record.
	mu      sync.Mutex
	pending schedHeap

	// Owned by the scheduler goroutine only (and recover, before it starts).
	fired      map[uint64]struct{} // delay offsets released at/after the last checkpoint's low mark
	firesSince int
	lastCkpt   time.Time

	wake chan struct{}
	stop chan struct{}
	done chan struct{}
}

type schedEntry struct {
	at  int64  // deliverAt, unix nanos
	off uint64 // offset in the delay log
}

type schedHeap []schedEntry

func (h schedHeap) Len() int { return len(h) }
func (h schedHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].off < h[j].off // FIFO among equal times
}
func (h schedHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *schedHeap) Push(x any)   { *h = append(*h, x.(schedEntry)) }
func (h *schedHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

// checkpoint is persisted to sched.ckpt. Invariant on disk:
//   - every delay offset < DelayLow has been released into the ready log;
//   - Fired lists released offsets >= DelayLow as of the checkpoint;
//   - any release after the checkpoint is in the ready log at >= ReadyFrom.
type checkpoint struct {
	DelayLow  uint64   `json:"delay_low"`
	ReadyFrom uint64   `json:"ready_from"`
	Fired     []uint64 `json:"fired,omitempty"`
}

const fireBatch = 512

func openPartition(b *Broker, t *topic, id int, dir string) (*partition, error) {
	lopts := wal.Options{MaxSegmentBytes: b.opts.SegmentBytes}
	delay, err := wal.Open(filepath.Join(dir, "delay"), lopts)
	if err != nil {
		return nil, err
	}
	ready, err := wal.Open(filepath.Join(dir, "ready"), lopts)
	if err != nil {
		delay.Close()
		return nil, err
	}
	p := &partition{
		topic: t, id: id, dir: dir, b: b,
		delay: delay, ready: ready,
		fired: map[uint64]struct{}{},
		wake:  make(chan struct{}, 1),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
	if err := p.recover(); err != nil {
		delay.Close()
		ready.Close()
		return nil, err
	}
	p.lastCkpt = b.clock.Now()
	go p.runScheduler()
	return p, nil
}

func (p *partition) ckptPath() string { return filepath.Join(p.dir, "sched.ckpt") }

// recover rebuilds the pending heap: everything in the delay log from the
// checkpoint's low mark onward that has not already been released.
func (p *partition) recover() error {
	var ck checkpoint
	if data, err := os.ReadFile(p.ckptPath()); err == nil {
		if err := json.Unmarshal(data, &ck); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, off := range ck.Fired {
		p.fired[off] = struct{}{}
	}
	for off := max(ck.ReadyFrom, p.ready.Oldest()); off < p.ready.Next(); off++ {
		data, err := p.ready.Read(off)
		if err != nil {
			return err
		}
		r, err := decodeRecord(data)
		if err != nil {
			return err
		}
		if r.source >= 0 && uint64(r.source) >= ck.DelayLow {
			p.fired[uint64(r.source)] = struct{}{}
		}
	}
	for off := max(ck.DelayLow, p.delay.Oldest()); off < p.delay.Next(); off++ {
		if _, done := p.fired[off]; done {
			continue
		}
		data, err := p.delay.Read(off)
		if err != nil {
			return err
		}
		r, err := decodeRecord(data)
		if err != nil {
			return err
		}
		p.pending = append(p.pending, schedEntry{at: r.deliverAt, off: off})
	}
	heap.Init(&p.pending)
	return nil
}

// produce appends a record either straight to the ready log (due now) or to
// the delay log + scheduler heap (due later).
func (p *partition) produce(r *storedRecord) (scheduled bool, off uint64, err error) {
	if r.deliverAt <= r.producedAt {
		r.readyAt = r.producedAt
		off, err = p.ready.Append(r.encode())
		if err != nil {
			return false, 0, err
		}
		if p.b.opts.SyncWrites {
			if err := p.ready.Sync(); err != nil {
				return false, 0, err
			}
		}
		p.topic.signal()
		return false, off, nil
	}

	data := r.encode()
	p.mu.Lock()
	off, err = p.delay.Append(data)
	if err != nil {
		p.mu.Unlock()
		return true, 0, err
	}
	heap.Push(&p.pending, schedEntry{at: r.deliverAt, off: off})
	isHead := p.pending[0].off == off
	p.mu.Unlock()

	if p.b.opts.SyncWrites {
		if err := p.delay.Sync(); err != nil {
			return true, 0, err
		}
	}
	if isHead {
		select {
		case p.wake <- struct{}{}:
		default:
		}
	}
	return true, off, nil
}

func (p *partition) runScheduler() {
	defer close(p.done)
	for {
		now := p.b.clock.Now()
		nowNs := now.UnixNano()

		p.mu.Lock()
		var due []schedEntry
		for len(p.pending) > 0 && p.pending[0].at <= nowNs && len(due) < fireBatch {
			due = append(due, heap.Pop(&p.pending).(schedEntry))
		}
		var next int64 = -1
		if len(due) == 0 && len(p.pending) > 0 {
			next = p.pending[0].at
		}
		p.mu.Unlock()

		if len(due) > 0 {
			n, err := p.release(due, nowNs)
			if err != nil {
				p.requeue(due[n:])
				p.b.logf("chronoq: %s/%d: releasing scheduled records: %v", p.topic.name, p.id, err)
				if !p.sleep(now.Add(100 * time.Millisecond)) {
					p.checkpoint()
					return
				}
			}
			p.maybeCheckpoint(now)
			continue
		}
		p.maybeCheckpoint(now)

		// Sleep until the head is due, the checkpoint interval elapses,
		// something earlier is scheduled, or we are stopped.
		wakeAt := now.Add(p.b.opts.CheckpointInterval)
		if next >= 0 && next < wakeAt.UnixNano() {
			wakeAt = time.Unix(0, next)
		}
		if !p.sleep(wakeAt) {
			p.checkpoint()
			return
		}
	}
}

// sleep waits until deadline or a wake signal; returns false when stopping.
func (p *partition) sleep(deadline time.Time) bool {
	t := p.b.clock.TimerAt(deadline)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-p.wake:
		return true
	case <-p.stop:
		return false
	}
}

// release copies due records from the delay log into the ready log.
// It returns how many were released before an error.
func (p *partition) release(due []schedEntry, nowNs int64) (int, error) {
	// Read everything first, then append it to the ready log in one write.
	batch := make([][]byte, 0, len(due))
	var readErr error
	n := 0
	for _, e := range due {
		data, err := p.delay.Read(e.off)
		if err != nil {
			readErr = err
			break
		}
		r, err := decodeRecord(data)
		if err != nil {
			// Unreadable record: skip it rather than wedge the partition.
			p.b.logf("chronoq: %s/%d: dropping corrupt scheduled record at delay offset %d: %v", p.topic.name, p.id, e.off, err)
			batch = append(batch, nil)
		} else {
			r.source = int64(e.off)
			r.readyAt = nowNs
			batch = append(batch, r.encode())
		}
		n++
	}
	good := make([][]byte, 0, len(batch))
	for _, b := range batch {
		if b != nil {
			good = append(good, b)
		}
	}
	if _, err := p.ready.AppendBatch(good); err != nil {
		return 0, err
	}
	for i := 0; i < n; i++ {
		p.fired[due[i].off] = struct{}{}
		if batch[i] != nil {
			p.firesSince++
		}
	}
	if len(good) > 0 {
		p.topic.signal()
	}
	if readErr != nil {
		return n, readErr
	}
	if p.b.opts.SyncWrites {
		if err := p.ready.Sync(); err != nil {
			return n, err
		}
	}
	return n, nil
}

func (p *partition) requeue(es []schedEntry) {
	p.mu.Lock()
	for _, e := range es {
		heap.Push(&p.pending, e)
	}
	p.mu.Unlock()
}

func (p *partition) maybeCheckpoint(now time.Time) {
	if p.firesSince == 0 {
		return
	}
	if p.firesSince >= 10_000 || now.Sub(p.lastCkpt) >= p.b.opts.CheckpointInterval {
		p.checkpoint()
	}
}

// checkpoint persists scheduler progress so recovery does not have to rescan
// the whole history, then deletes delay-log segments that are fully released.
// Runs only on the scheduler goroutine, so no release is in flight.
func (p *partition) checkpoint() {
	p.mu.Lock()
	low := p.delay.Next()
	for _, e := range p.pending {
		low = min(low, e.off)
	}
	p.mu.Unlock()

	// Everything below `low` must be durable before we claim it is released:
	// the delay log (so offsets are never reused after a crash) and the
	// ready log (so the released copies exist).
	if err := p.delay.Sync(); err != nil {
		p.b.logf("chronoq: %s/%d: checkpoint: %v", p.topic.name, p.id, err)
		return
	}
	if err := p.ready.Sync(); err != nil {
		p.b.logf("chronoq: %s/%d: checkpoint: %v", p.topic.name, p.id, err)
		return
	}
	ck := checkpoint{DelayLow: low, ReadyFrom: p.ready.Next()}
	for off := range p.fired {
		if off >= low {
			ck.Fired = append(ck.Fired, off)
		} else {
			delete(p.fired, off)
		}
	}
	data, _ := json.Marshal(ck)
	if err := writeFileAtomic(p.ckptPath(), data); err != nil {
		p.b.logf("chronoq: %s/%d: checkpoint: %v", p.topic.name, p.id, err)
		return
	}
	p.firesSince = 0
	p.lastCkpt = p.b.clock.Now()
	if err := p.delay.TruncateBefore(low); err != nil {
		p.b.logf("chronoq: %s/%d: compacting delay log: %v", p.topic.name, p.id, err)
	}
}

func (p *partition) close() error {
	close(p.stop)
	<-p.done
	err := p.delay.Close()
	if rerr := p.ready.Close(); err == nil {
		err = rerr
	}
	return err
}

func (p *partition) stats() PartitionStats {
	p.mu.Lock()
	s := PartitionStats{Partition: p.id, Scheduled: len(p.pending)}
	if len(p.pending) > 0 {
		s.NextDeliverAt = time.Unix(0, p.pending[0].at)
	}
	p.mu.Unlock()
	s.ReadyEndOffset = p.ready.Next()
	return s
}

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

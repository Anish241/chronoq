package chronoq

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

// fakeClock is a manually advanced Clock.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	clk     *fakeClock
	at      time.Time
	c       chan time.Time
	stopped bool
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) TimerAt(at time.Time) Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := &fakeTimer{clk: f, at: at, c: make(chan time.Time, 1)}
	if !at.After(f.now) {
		t.c <- f.now
		t.stopped = true
	} else {
		f.timers = append(f.timers, t)
	}
	return t
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
	keep := f.timers[:0]
	for _, t := range f.timers {
		if t.stopped {
			continue
		}
		if !t.at.After(f.now) {
			t.c <- f.now
			t.stopped = true
			continue
		}
		keep = append(keep, t)
	}
	f.timers = keep
}

func (t *fakeTimer) C() <-chan time.Time { return t.c }
func (t *fakeTimer) Stop() bool {
	t.clk.mu.Lock()
	defer t.clk.mu.Unlock()
	was := !t.stopped
	t.stopped = true
	return was
}

func openTest(t *testing.T, dir string, clk Clock) *Broker {
	t.Helper()
	b, err := Open(Options{Dir: dir, Clock: clk, SegmentBytes: 4096, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// pollN polls until n messages arrive or the deadline passes.
func pollN(t *testing.T, c *Consumer, n int, timeout time.Duration) []Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []Message
	for len(out) < n {
		msgs, err := c.Poll(ctx, n-len(out))
		if err != nil {
			break
		}
		out = append(out, msgs...)
	}
	return out
}

func values(ms []Message) []string {
	var s []string
	for _, m := range ms {
		s = append(s, string(m.Value))
	}
	return s
}

func TestScheduledDeliveryOrder(t *testing.T) {
	clk := newFakeClock()
	b := openTest(t, t.TempDir(), clk)
	defer b.Close()
	if err := b.CreateTopic("jobs", 1); err != nil {
		t.Fatal(err)
	}
	now := clk.Now()
	b.Schedule("jobs", nil, []byte("t+30"), now.Add(30*time.Second))
	b.Schedule("jobs", nil, []byte("t+10"), now.Add(10*time.Second))
	b.Schedule("jobs", nil, []byte("t+20"), now.Add(20*time.Second))
	b.Publish("jobs", nil, []byte("now"))

	c, _ := b.Subscribe("g", "jobs", ConsumerOptions{})
	if got := values(pollN(t, c, 10, 100*time.Millisecond)); fmt.Sprint(got) != "[now]" {
		t.Fatalf("before any due time: got %v", got)
	}
	clk.Advance(15 * time.Second)
	if got := values(pollN(t, c, 1, 2*time.Second)); fmt.Sprint(got) != "[t+10]" {
		t.Fatalf("after 15s: got %v", got)
	}
	if got := values(pollN(t, c, 10, 100*time.Millisecond)); len(got) != 0 {
		t.Fatalf("t+20 delivered early: %v", got)
	}
	clk.Advance(20 * time.Second)
	if got := values(pollN(t, c, 2, 2*time.Second)); fmt.Sprint(got) != "[t+20 t+30]" {
		t.Fatalf("after 35s: got %v", got)
	}
}

func TestEarlierScheduleWakesScheduler(t *testing.T) {
	clk := newFakeClock()
	b := openTest(t, t.TempDir(), clk)
	defer b.Close()
	b.CreateTopic("x", 1)
	now := clk.Now()
	b.Schedule("x", nil, []byte("late"), now.Add(time.Hour))
	time.Sleep(20 * time.Millisecond) // let the scheduler park on the 1h timer
	b.Schedule("x", nil, []byte("soon"), now.Add(time.Second))
	clk.Advance(2 * time.Second)
	c, _ := b.Subscribe("g", "x", ConsumerOptions{})
	if got := values(pollN(t, c, 1, 2*time.Second)); fmt.Sprint(got) != "[soon]" {
		t.Fatalf("got %v", got)
	}
}

func TestRecoveryNoLossNoDuplicates(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	b := openTest(t, dir, clk)
	b.CreateTopic("r", 2)
	now := clk.Now()
	const n = 200
	for i := 0; i < n; i++ {
		// half due in 10s, half in 1h
		at := now.Add(10 * time.Second)
		if i%2 == 1 {
			at = now.Add(time.Hour)
		}
		if _, err := b.Schedule("r", []byte(fmt.Sprint(i)), []byte(fmt.Sprint(i)), at); err != nil {
			t.Fatal(err)
		}
	}
	clk.Advance(11 * time.Second)
	c, _ := b.Subscribe("g", "r", ConsumerOptions{})
	first := pollN(t, c, n/2, 3*time.Second)
	if len(first) != n/2 {
		t.Fatalf("first batch: got %d want %d", len(first), n/2)
	}
	if err := c.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart: the other half must still be pending, nothing re-released.
	b = openTest(t, dir, clk)
	defer b.Close()
	st, _ := b.Stats("r")
	pending := 0
	for _, s := range st {
		pending += s.Scheduled
	}
	if pending != n/2 {
		t.Fatalf("after restart: %d scheduled, want %d", pending, n/2)
	}
	c, _ = b.Subscribe("g", "r", ConsumerOptions{})
	if got := pollN(t, c, 1, 100*time.Millisecond); len(got) != 0 {
		t.Fatalf("redelivered after commit: %v", values(got))
	}
	clk.Advance(time.Hour)
	second := pollN(t, c, n/2, 3*time.Second)
	seen := map[string]bool{}
	for _, m := range append(first, second...) {
		if seen[string(m.Value)] {
			t.Fatalf("duplicate %s", m.Value)
		}
		seen[string(m.Value)] = true
	}
	if len(seen) != n {
		t.Fatalf("got %d unique, want %d", len(seen), n)
	}
}

func TestRecoveryWithoutCheckpoint(t *testing.T) {
	// Simulate a crash before any checkpoint: delete sched.ckpt and make sure
	// the ready log's source tags prevent re-release.
	dir := t.TempDir()
	clk := newFakeClock()
	b := openTest(t, dir, clk)
	b.CreateTopic("c", 1)
	b.Schedule("c", nil, []byte("a"), clk.Now().Add(time.Second))
	b.Schedule("c", nil, []byte("b"), clk.Now().Add(time.Hour))
	clk.Advance(2 * time.Second)
	c, _ := b.Subscribe("g", "c", ConsumerOptions{})
	pollN(t, c, 1, 2*time.Second)
	b.Close()
	if err := os.Remove(dir + "/topics/c/0/sched.ckpt"); err != nil {
		t.Fatal(err)
	}
	b = openTest(t, dir, clk)
	defer b.Close()
	st, _ := b.Stats("c")
	if st[0].Scheduled != 1 {
		t.Fatalf("scheduled=%d want 1", st[0].Scheduled)
	}
}

func TestConsumerGroupSplitsPartitions(t *testing.T) {
	b := openTest(t, t.TempDir(), nil)
	defer b.Close()
	b.CreateTopic("orders", 4)
	c1, _ := b.Subscribe("billing", "orders", ConsumerOptions{})
	c2, _ := b.Subscribe("billing", "orders", ConsumerOptions{})
	other, _ := b.Subscribe("audit", "orders", ConsumerOptions{})
	if len(c1.Assignment()) != 2 || len(c2.Assignment()) != 2 || len(other.Assignment()) != 4 {
		t.Fatalf("assignments: %v %v %v", c1.Assignment(), c2.Assignment(), other.Assignment())
	}
	const n = 100
	for i := 0; i < n; i++ {
		b.Publish("orders", []byte(fmt.Sprint("k", i)), []byte(fmt.Sprint(i)))
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for _, c := range []*Consumer{c1, c2} {
		wg.Add(1)
		go func(c *Consumer) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			for {
				msgs, err := c.Poll(ctx, 10)
				if err != nil {
					return
				}
				mu.Lock()
				for _, m := range msgs {
					seen[string(m.Value)]++
				}
				mu.Unlock()
			}
		}(c)
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("group saw %d unique, want %d", len(seen), n)
	}
	for v, k := range seen {
		if k != 1 {
			t.Fatalf("%s delivered %d times within one group", v, k)
		}
	}
	if got := pollN(t, other, n, 2*time.Second); len(got) != n {
		t.Fatalf("second group got %d want %d", len(got), n)
	}
	// Leaving rebalances everything onto the remaining member.
	c2.Close()
	if len(c1.Assignment()) != 4 {
		t.Fatalf("after leave: %v", c1.Assignment())
	}
}

func TestCommitAndResume(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir, nil)
	b.CreateTopic("t", 1)
	for i := 0; i < 10; i++ {
		b.Publish("t", nil, []byte(fmt.Sprint(i)))
	}
	c, _ := b.Subscribe("g", "t", ConsumerOptions{})
	msgs := pollN(t, c, 4, time.Second)
	c.CommitMessage(msgs[3]) // processed 0..3
	b.Close()

	b = openTest(t, dir, nil)
	defer b.Close()
	c, _ = b.Subscribe("g", "t", ConsumerOptions{})
	got := values(pollN(t, c, 6, time.Second))
	if fmt.Sprint(got) != "[4 5 6 7 8 9]" {
		t.Fatalf("resume: %v", got)
	}
}

func TestRealClockTiming(t *testing.T) {
	b := openTest(t, t.TempDir(), nil)
	defer b.Close()
	b.CreateTopic("rt", 1)
	at := time.Now().Add(150 * time.Millisecond)
	b.Schedule("rt", nil, []byte("x"), at)
	c, _ := b.Subscribe("g", "rt", ConsumerOptions{})
	m := pollN(t, c, 1, 2*time.Second)
	if len(m) != 1 {
		t.Fatal("not delivered")
	}
	if recv := time.Now(); recv.Before(at) {
		t.Fatalf("delivered %v early", at.Sub(recv))
	}
	if lag := m[0].ReadyAt.Sub(at); lag > 50*time.Millisecond {
		t.Fatalf("released %v late", lag)
	}
}

func TestTenHoursLaterAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	b := openTest(t, dir, clk)
	b.CreateTopic("later", 1)
	due := clk.Now().Add(10 * time.Hour)
	b.Schedule("later", nil, []byte("10h"), due)

	c, _ := b.Subscribe("g", "later", ConsumerOptions{})
	clk.Advance(9*time.Hour + 59*time.Minute)
	if got := pollN(t, c, 1, 100*time.Millisecond); len(got) != 0 {
		t.Fatalf("delivered after 9h59m: %v", values(got))
	}
	b.Close() // process restarts while the message is still pending

	clk.Advance(time.Minute)
	b = openTest(t, dir, clk)
	defer b.Close()
	c, _ = b.Subscribe("g", "later", ConsumerOptions{})
	got := pollN(t, c, 1, 2*time.Second)
	if fmt.Sprint(values(got)) != "[10h]" {
		t.Fatalf("got %v", values(got))
	}
	if !got[0].DeliverAt.Equal(due) {
		t.Fatalf("DeliverAt %v, want %v", got[0].DeliverAt, due)
	}
}

func TestOverdueWhileDownIsDeliveredOnStart(t *testing.T) {
	// The broker is down when the message comes due: it must be delivered
	// as soon as the broker is back, not lost or skipped.
	dir := t.TempDir()
	clk := newFakeClock()
	b := openTest(t, dir, clk)
	b.CreateTopic("down", 1)
	due := clk.Now().Add(10 * time.Hour)
	b.Schedule("down", nil, []byte("missed"), due)
	b.Close()

	clk.Advance(11 * time.Hour) // an hour past due, with nothing running
	b = openTest(t, dir, clk)
	defer b.Close()
	c, _ := b.Subscribe("g", "down", ConsumerOptions{})
	got := pollN(t, c, 1, 2*time.Second)
	if len(got) != 1 {
		t.Fatal("overdue message not delivered after restart")
	}
	if late := got[0].ReadyAt.Sub(due); late != time.Hour {
		t.Fatalf("released %v after due, want 1h (the downtime)", late)
	}
}

func TestRecordRoundTrip(t *testing.T) {
	r := &storedRecord{producedAt: 1, deliverAt: 2, readyAt: 3, source: -1,
		key: []byte("k"), value: []byte{}, headers: []Header{{"h", []byte("v")}}}
	got, err := decodeRecord(r.encode())
	if err != nil {
		t.Fatal(err)
	}
	if string(got.key) != "k" || got.value == nil || len(got.value) != 0 || got.headers[0].Key != "h" || got.source != -1 {
		t.Fatalf("bad round trip: %+v", got)
	}
}

package kafkabridge_test

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/kafkabridge"
)

func newCluster(t *testing.T) []string {
	t.Helper()
	c, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.AllowAutoTopicCreation(),
		kfake.SeedTopics(3, "chronoq.schedule", "chronoq.invalid", "orders"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()
}

// startBridge runs a bridge over the store in dir until the returned stop
// func is called.
func startBridge(t *testing.T, brokers []string, dir string) (stop func(), store *chronoq.Broker) {
	t.Helper()
	store, err := chronoq.Open(chronoq.Options{Dir: dir, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	b, err := kafkabridge.New(kafkabridge.Config{Brokers: brokers, Store: store, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := b.Run(ctx); err != nil && ctx.Err() == nil {
			t.Errorf("bridge: %v", err)
		}
	}()
	return func() {
		cancel()
		<-done
		b.Close()
		store.Close()
	}, store
}

func client(t *testing.T, brokers []string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

type received struct {
	rec *kgo.Record
	at  time.Time
}

// consume collects n records from topic (or stops at the deadline).
func consume(t *testing.T, brokers []string, topic string, n int, timeout time.Duration) []received {
	t.Helper()
	cl := client(t, brokers, kgo.ConsumeTopics(topic))
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []received
	for len(out) < n {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		now := time.Now()
		fetches.EachRecord(func(r *kgo.Record) { out = append(out, received{r, now}) })
	}
	return out
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func TestScheduledDeliveryThroughKafka(t *testing.T) {
	brokers := newCluster(t)
	stop, _ := startBridge(t, brokers, t.TempDir())
	defer stop()

	prod := client(t, brokers)
	ctx := context.Background()
	start := time.Now()
	type want struct {
		val   string
		delay time.Duration
	}
	wants := []want{{"c", 900 * time.Millisecond}, {"a", 300 * time.Millisecond}, {"b", 600 * time.Millisecond}, {"now", 0}}
	for _, w := range wants {
		r := &kgo.Record{
			Topic:   "chronoq.schedule",
			Key:     []byte("order-1"),
			Value:   []byte(w.val),
			Headers: append(kafkabridge.ScheduleAt("orders", start.Add(w.delay)), kgo.RecordHeader{Key: "trace-id", Value: []byte("t-" + w.val)}),
		}
		if err := prod.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	got := consume(t, brokers, "orders", len(wants), 10*time.Second)
	if len(got) != len(wants) {
		t.Fatalf("got %d records, want %d", len(got), len(wants))
	}
	var order []string
	for _, g := range got {
		v := string(g.rec.Value)
		order = append(order, v)
		var d time.Duration
		for _, w := range wants {
			if w.val == v {
				d = w.delay
			}
		}
		// Millisecond precision in the header; allow that much.
		if g.at.Before(start.Add(d).Add(-time.Millisecond)) {
			t.Errorf("%s arrived %v early", v, start.Add(d).Sub(g.at))
		}
		if string(g.rec.Key) != "order-1" || header(g.rec, "trace-id") != "t-"+v {
			t.Errorf("%s: key/header not preserved: key=%q headers=%v", v, g.rec.Key, g.rec.Headers)
		}
		if header(g.rec, kafkabridge.HeaderTarget) != "" || header(g.rec, kafkabridge.HeaderDeliverAt) != "" {
			t.Errorf("%s: control headers leaked to target", v)
		}
		if header(g.rec, kafkabridge.HeaderScheduledFor) == "" {
			t.Errorf("%s: missing %s", v, kafkabridge.HeaderScheduledFor)
		}
	}
	// Same key -> same partition -> delivered in due-time order.
	if fmt.Sprint(order) != "[now a b c]" {
		t.Errorf("order %v", order)
	}
}

func TestInvalidRecordsGoToInvalidTopic(t *testing.T) {
	brokers := newCluster(t)
	stop, _ := startBridge(t, brokers, t.TempDir())
	defer stop()
	prod := client(t, brokers)
	ctx := context.Background()
	prod.ProduceSync(ctx,
		&kgo.Record{Topic: "chronoq.schedule", Value: []byte("no target")},
		&kgo.Record{Topic: "chronoq.schedule", Value: []byte("bad time"), Headers: []kgo.RecordHeader{
			{Key: kafkabridge.HeaderTarget, Value: []byte("orders")},
			{Key: kafkabridge.HeaderDeliverAt, Value: []byte("tomorrow-ish")},
		}},
	)
	got := consume(t, brokers, "chronoq.invalid", 2, 10*time.Second)
	if len(got) != 2 {
		t.Fatalf("got %d invalid records, want 2", len(got))
	}
	for _, g := range got {
		if header(g.rec, kafkabridge.HeaderError) == "" {
			t.Errorf("%q has no error header", g.rec.Value)
		}
	}
}

func TestRestartKeepsPendingAndLosesNothing(t *testing.T) {
	brokers := newCluster(t)
	dir := t.TempDir()
	stop, store := startBridge(t, brokers, dir)

	prod := client(t, brokers)
	ctx := context.Background()
	const n = 200
	due := time.Now().Add(1500 * time.Millisecond)
	var recs []*kgo.Record
	for i := 0; i < n; i++ {
		recs = append(recs, &kgo.Record{
			Topic:   "chronoq.schedule",
			Key:     []byte(strconv.Itoa(i % 7)),
			Value:   []byte(strconv.Itoa(i)),
			Headers: kafkabridge.ScheduleAt("orders", due.Add(time.Duration(i)*time.Millisecond)),
		})
	}
	if err := prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	// Wait until the bridge has stored them all, then stop it before any is due.
	waitFor(t, func() bool { return pending(store) == n }, 1200*time.Millisecond)
	stop()

	stop, _ = startBridge(t, brokers, dir) // same data dir
	defer stop()
	// Read until the deadline (not until n records) so duplicates can't hide
	// missing records.
	got := consume(t, brokers, "orders", 2*n, 3*time.Second)
	seen := map[string]int{}
	dups := 0
	for _, g := range got {
		v := string(g.rec.Value)
		seen[v]++
		if seen[v] > 1 {
			dups++
		}
		if header(g.rec, kafkabridge.HeaderSource) == "" {
			t.Errorf("%s: missing %s header", v, kafkabridge.HeaderSource)
		}
	}
	var missing []int
	for i := 0; i < n; i++ {
		if seen[strconv.Itoa(i)] == 0 {
			missing = append(missing, i)
		}
	}
	sort.Ints(missing)
	if len(missing) > 0 {
		t.Fatalf("%d records lost across restart, e.g. %v", len(missing), missing[:min(5, len(missing))])
	}
	if dups > 0 {
		t.Fatalf("%d duplicates after a graceful restart", dups)
	}
}

func pending(store *chronoq.Broker) int {
	st, err := store.Stats("kafka-bridge")
	if err != nil {
		return -1
	}
	n := 0
	for _, p := range st {
		n += p.Scheduled
	}
	return n
}

func waitFor(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

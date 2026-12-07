package server_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/client"
	"github.com/Anish241/chronoq/server"
)

func startServer(t *testing.T) *client.Client {
	t.Helper()
	b, err := chronoq.Open(chronoq.Options{Dir: t.TempDir(), Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	server.New(b).Register(gs)
	go gs.Serve(lis)
	c, err := client.Dial(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
		gs.Stop()
		b.Close()
	})
	return c
}

func TestScheduleOverGRPC(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.CreateTopic(ctx, "jobs", 2); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(300 * time.Millisecond)
	r, err := c.Schedule(ctx, "jobs", []byte("k"), []byte("later"), at)
	if err != nil || !r.Scheduled {
		t.Fatalf("schedule: %+v %v", r, err)
	}
	if _, err := c.Publish(ctx, "jobs", []byte("k"), []byte("now")); err != nil {
		t.Fatal(err)
	}
	st, err := c.Stats(ctx, "jobs")
	if err != nil || st[r.Partition].Scheduled != 1 {
		t.Fatalf("stats: %+v %v", st, err)
	}

	sub, err := c.Subscribe(ctx, "g", "jobs", client.SubscribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m1, err := sub.Next()
	if err != nil || string(m1.Value) != "now" {
		t.Fatalf("first: %q %v", m1.Value, err)
	}
	sub.Ack(m1)
	m2, err := sub.Next()
	if err != nil || string(m2.Value) != "later" {
		t.Fatalf("second: %q %v", m2.Value, err)
	}
	if time.Now().Before(at) {
		t.Fatalf("delivered early")
	}
	sub.Ack(m2)
	time.Sleep(50 * time.Millisecond) // let the acks land
	sub.Close()

	// Rejoin: everything was acked, so nothing comes back.
	sub, _ = c.Subscribe(ctx, "g", "jobs", client.SubscribeOptions{})
	defer sub.Close()
	got := make(chan string, 1)
	go func() {
		if m, err := sub.Next(); err == nil {
			got <- string(m.Value)
		}
	}()
	select {
	case v := <-got:
		t.Fatalf("redelivered %q after ack", v)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestConsumeRetriesWithBackoffThenDeadLetters(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c.CreateTopic(ctx, "work", 1)
	c.Publish(ctx, "work", nil, []byte("flaky"))
	c.Publish(ctx, "work", nil, []byte("broken"))

	var mu sync.Mutex
	attempts := map[string][]time.Time{}
	done := make(chan struct{})
	go c.Consume(ctx, "w", "work", client.ConsumeOptions{
		MaxAttempts: 3,
		Backoff:     func(int) time.Duration { return 150 * time.Millisecond },
		Logf:        t.Logf,
	}, func(_ context.Context, m chronoq.Message) error {
		mu.Lock()
		defer mu.Unlock()
		v := string(m.Value)
		attempts[v] = append(attempts[v], time.Now())
		if client.Attempt(m) != len(attempts[v]) {
			t.Errorf("%s: attempt header %d, call #%d", v, client.Attempt(m), len(attempts[v]))
		}
		if v == "flaky" && len(attempts[v]) == 1 {
			return context.DeadlineExceeded // fail once
		}
		if v == "broken" {
			if len(attempts[v]) == 3 {
				close(done)
			}
			return context.DeadlineExceeded // always fail
		}
		return nil
	})

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("timed out")
	}
	mu.Lock()
	if n := len(attempts["flaky"]); n != 2 {
		t.Errorf("flaky ran %d times, want 2", n)
	}
	if gap := attempts["flaky"][1].Sub(attempts["flaky"][0]); gap < 150*time.Millisecond {
		t.Errorf("retry came after %v, before the 150ms backoff", gap)
	}
	mu.Unlock()

	// done fires inside the 3rd attempt; the dead letter is written just after.
	for {
		if st, err := c.Stats(ctx, "work.dlq"); err == nil && st[0].ReadyEndOffset > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("dead letter never written")
		}
		time.Sleep(10 * time.Millisecond)
	}
	dlq, err := c.Subscribe(ctx, "inspect", "work.dlq", client.SubscribeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer dlq.Close()
	m, err := dlq.Next()
	if err != nil || string(m.Value) != "broken" || client.Attempt(m) != 4 {
		t.Fatalf("dead letter: %q attempt=%d err=%v", m.Value, client.Attempt(m), err)
	}
}

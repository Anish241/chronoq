// orders is a small shop backend that uses chronoq (over gRPC) for the
// classic "do something later unless the user acts first" problem:
//
//   - when an order is placed, it schedules a payment reminder and an
//     expiry check on the "order-events" topic;
//   - a worker in consumer group "order-worker" handles them when they come
//     due: if the order is still unpaid it "emails" a reminder, and later
//     cancels the order.
//
// Paying never has to cancel anything in chronoq: the worker just checks the
// order's state when the event fires.
//
// Run chronoqd first, then:
//
//	go run ./demo/orders -chronoq localhost:7070 -http :8080
//
// and open http://localhost:8080.
package main

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"time"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/client"
)

const topic = "order-events"

//go:embed index.html
var static embed.FS

type Order struct {
	ID        string    `json:"id"`
	Item      string    `json:"item"`
	Email     string    `json:"email"`
	Status    string    `json:"status"` // pending | paid | cancelled
	CreatedAt time.Time `json:"created_at"`
	RemindAt  time.Time `json:"remind_at"`
	ExpireAt  time.Time `json:"expire_at"`
	Reminded  bool      `json:"reminded"`
}

type Event struct {
	At      time.Time `json:"at"`
	OrderID string    `json:"order_id"`
	Text    string    `json:"text"`
}

// orderEvent is the chronoq message payload.
type orderEvent struct {
	Type    string `json:"type"` // payment_reminder | expire
	OrderID string `json:"order_id"`
}

type store struct {
	mu     sync.Mutex
	orders map[string]*Order
	events []Event
}

func (s *store) logEvent(id, format string, args ...any) {
	e := Event{At: time.Now(), OrderID: id, Text: fmt.Sprintf(format, args...)}
	s.events = append(s.events, e)
	if len(s.events) > 200 {
		s.events = s.events[len(s.events)-200:]
	}
	log.Printf("[%s] %s", id, e.Text)
}

type app struct {
	cq       *client.Client
	st       *store
	remindIn time.Duration
	expireIn time.Duration
}

func main() {
	addr := flag.String("chronoq", "localhost:7070", "chronoqd address")
	httpAddr := flag.String("http", ":8080", "HTTP listen address")
	remind := flag.Duration("remind", 15*time.Second, "send a payment reminder this long after ordering")
	expire := flag.Duration("expire", 30*time.Second, "cancel unpaid orders this long after ordering")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	cq, err := client.Dial(*addr)
	if err != nil {
		log.Fatal(err)
	}
	defer cq.Close()

	// Wait for chronoqd, then make sure our topic exists.
	for {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := cq.CreateTopic(cctx, topic, 3)
		cancel()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("waiting for chronoqd at %s: %v", *addr, err)
		time.Sleep(time.Second)
	}

	a := &app{cq: cq, st: &store{orders: map[string]*Order{}}, remindIn: *remind, expireIn: *expire}

	// The worker. Run several copies of this program and they share the
	// partitions of the "order-worker" group.
	go func() {
		err := cq.Consume(ctx, "order-worker", topic, client.ConsumeOptions{}, a.handle)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Fatalf("worker: %v", err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /api/state", a.state)
	mux.HandleFunc("POST /api/orders", a.createOrder)
	mux.HandleFunc("POST /api/orders/{id}/pay", a.pay)

	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		srv.Shutdown(context.Background())
	}()
	log.Printf("orders demo listening on %s (open http://localhost%s), chronoq at %s", *httpAddr, *httpAddr, *addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// handle runs when a scheduled order event comes due.
func (a *app) handle(_ context.Context, m chronoq.Message) error {
	var ev orderEvent
	if err := json.Unmarshal(m.Value, &ev); err != nil {
		log.Printf("skipping malformed event at p%d@%d: %v", m.Partition, m.Offset, err)
		return nil // retrying won't fix bad JSON
	}
	a.st.mu.Lock()
	defer a.st.mu.Unlock()
	o, ok := a.st.orders[ev.OrderID]
	if !ok {
		return nil // order from a previous run of this demo (orders live in memory)
	}
	late := m.ReadyAt.Sub(m.DeliverAt).Round(time.Millisecond)
	switch ev.Type {
	case "payment_reminder":
		if o.Status == "pending" {
			o.Reminded = true
			a.st.logEvent(o.ID, "⏰ reminder email sent to %s (fired %v after its scheduled time)", o.Email, late)
		} else {
			a.st.logEvent(o.ID, "reminder skipped: order already %s", o.Status)
		}
	case "expire":
		if o.Status == "pending" {
			o.Status = "cancelled"
			a.st.logEvent(o.ID, "❌ order cancelled: not paid in time (fired %v after its scheduled time)", late)
		} else {
			a.st.logEvent(o.ID, "expiry check: order is %s, nothing to do", o.Status)
		}
	}
	return nil
}

func (a *app) createOrder(w http.ResponseWriter, r *http.Request) {
	var in struct{ Item, Email string }
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Item == "" {
		http.Error(w, "need JSON {item, email}", http.StatusBadRequest)
		return
	}
	if in.Email == "" {
		in.Email = "customer@example.com"
	}
	now := time.Now()
	o := &Order{
		ID: newID(), Item: in.Item, Email: in.Email, Status: "pending",
		CreatedAt: now, RemindAt: now.Add(a.remindIn), ExpireAt: now.Add(a.expireIn),
	}
	// Record the order first so the worker always finds it.
	a.st.mu.Lock()
	a.st.orders[o.ID] = o
	a.st.logEvent(o.ID, "🛒 order placed for %q", o.Item)
	a.st.mu.Unlock()

	// Key = order ID, so both events for an order land on the same partition.
	for _, ev := range []struct {
		typ string
		at  time.Time
	}{{"payment_reminder", o.RemindAt}, {"expire", o.ExpireAt}} {
		body, _ := json.Marshal(orderEvent{Type: ev.typ, OrderID: o.ID})
		if _, err := a.cq.Schedule(r.Context(), topic, []byte(o.ID), body, ev.at); err != nil {
			http.Error(w, "scheduling "+ev.typ+": "+err.Error(), http.StatusBadGateway)
			return
		}
	}
	writeJSON(w, o)
}

func (a *app) pay(w http.ResponseWriter, r *http.Request) {
	a.st.mu.Lock()
	defer a.st.mu.Unlock()
	o, ok := a.st.orders[r.PathValue("id")]
	if !ok {
		http.NotFound(w, r)
		return
	}
	if o.Status != "pending" {
		http.Error(w, "order is "+o.Status, http.StatusConflict)
		return
	}
	o.Status = "paid"
	a.st.logEvent(o.ID, "💳 paid")
	writeJSON(w, o)
}

func (a *app) state(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	scheduled := -1 // unknown if chronoqd is unreachable
	if st, err := a.cq.Stats(ctx, topic); err == nil {
		scheduled = 0
		for _, p := range st {
			scheduled += p.Scheduled
		}
	}
	a.st.mu.Lock()
	defer a.st.mu.Unlock()
	orders := make([]*Order, 0, len(a.st.orders))
	for _, o := range a.st.orders {
		orders = append(orders, o)
	}
	sort.Slice(orders, func(i, j int) bool { return orders[i].CreatedAt.After(orders[j].CreatedAt) })
	events := append([]Event(nil), a.st.events...)
	writeJSON(w, map[string]any{
		"now":       time.Now(),
		"orders":    orders,
		"events":    events,
		"scheduled": scheduled,
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func newID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return "ord-" + hex.EncodeToString(b)
}

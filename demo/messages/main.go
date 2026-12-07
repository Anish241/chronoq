// messages is a "schedule send" demo: write a message, pick when it should be
// sent (and optionally a repeat interval), and chronoq delivers it to the
// recipient's inbox at that moment.
//
//   - Scheduling a message produces one chronoq record with DeliverAt = send
//     time. The record carries the whole message, so nothing is lost if this
//     process restarts: chronoq still holds it and delivers it on time.
//   - A worker in consumer group "message-sender" "sends" each record when it
//     comes due by putting it in the recipient's inbox.
//   - Repeating messages: after each send the worker schedules the next one.
//   - Cancel never touches chronoq: the worker skips cancelled messages.
//   - chronoq delivers at least once, so the worker ignores a send it has
//     already done (same message ID and occurrence number).
//
// Run chronoqd first, then:
//
//	go run ./demo/messages -chronoq localhost:7070 -http :8081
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
	"strings"
	"sync"
	"time"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/client"
)

const topic = "scheduled-messages"

//go:embed index.html
var static embed.FS

// payload is the chronoq record body: everything needed to send.
type payload struct {
	ID       string    `json:"id"`
	From     string    `json:"from"`
	To       string    `json:"to"`
	Text     string    `json:"text"`
	SendAt   time.Time `json:"send_at"`
	RepeatMs int64     `json:"repeat_ms,omitempty"`
	N        int       `json:"n"` // occurrence number, 1-based
}

// Scheduled is a message waiting to be sent (or a repeating series).
type Scheduled struct {
	ID       string    `json:"id"`
	From     string    `json:"from"`
	To       string    `json:"to"`
	Text     string    `json:"text"`
	NextAt   time.Time `json:"next_at"`
	RepeatMs int64     `json:"repeat_ms"`
	Sent     int       `json:"sent"`
	Status   string    `json:"status"` // scheduled | sent | cancelled
}

// Delivered is one message in an inbox.
type Delivered struct {
	ID          string    `json:"id"`
	N           int       `json:"n"`
	From        string    `json:"from"`
	To          string    `json:"to"`
	Text        string    `json:"text"`
	ScheduledAt time.Time `json:"scheduled_at"`
	SentAt      time.Time `json:"sent_at"`
	LateMs      float64   `json:"late_ms"`
}

type app struct {
	cq *client.Client

	mu        sync.Mutex
	scheduled map[string]*Scheduled
	inbox     []Delivered
	done      map[string]bool // "id#n" already sent (dedupe redeliveries)
}

var recipients = []string{"Alice", "Bob", "Team chat"}

func main() {
	addr := flag.String("chronoq", "localhost:7070", "chronoqd address")
	httpAddr := flag.String("http", ":8081", "HTTP listen address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	cq, err := client.Dial(*addr)
	if err != nil {
		log.Fatal(err)
	}
	defer cq.Close()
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

	a := &app{cq: cq, scheduled: map[string]*Scheduled{}, done: map[string]bool{}}

	go func() {
		err := cq.Consume(ctx, "message-sender", topic, client.ConsumeOptions{}, a.send)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Fatalf("sender: %v", err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /api/state", a.state)
	mux.HandleFunc("POST /api/messages", a.schedule)
	mux.HandleFunc("POST /api/messages/{id}/cancel", a.cancel)

	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		srv.Shutdown(context.Background())
	}()
	log.Printf("messages demo listening on %s (open http://localhost%s), chronoq at %s", *httpAddr, *httpAddr, *addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// send runs when a scheduled message comes due.
func (a *app) send(ctx context.Context, m chronoq.Message) error {
	var p payload
	if err := json.Unmarshal(m.Value, &p); err != nil {
		log.Printf("skipping malformed record p%d@%d: %v", m.Partition, m.Offset, err)
		return nil
	}
	a.mu.Lock()
	s, ok := a.scheduled[p.ID]
	if !ok {
		// Scheduled before this process restarted: chronoq kept it, so
		// rebuild the entry from the record and carry on.
		s = &Scheduled{ID: p.ID, From: p.From, To: p.To, Text: p.Text, RepeatMs: p.RepeatMs, Status: "scheduled"}
		a.scheduled[p.ID] = s
	}
	key := fmt.Sprintf("%s#%d", p.ID, p.N)
	if s.Status == "cancelled" || a.done[key] {
		a.mu.Unlock()
		return nil
	}
	now := time.Now()
	a.done[key] = true
	a.inbox = append(a.inbox, Delivered{
		ID: p.ID, N: p.N, From: p.From, To: p.To, Text: p.Text,
		ScheduledAt: p.SendAt, SentAt: now,
		LateMs: float64(m.ReadyAt.Sub(m.DeliverAt).Microseconds()) / 1000,
	})
	if len(a.inbox) > 500 {
		a.inbox = a.inbox[len(a.inbox)-500:]
	}
	s.Sent = max(s.Sent, p.N)
	var next *payload
	if p.RepeatMs > 0 {
		n := p
		n.N++
		// Base the next time on the scheduled time, not now, so a repeating
		// message doesn't drift.
		n.SendAt = p.SendAt.Add(time.Duration(p.RepeatMs) * time.Millisecond)
		next = &n
		s.NextAt = n.SendAt
	} else {
		s.Status = "sent"
	}
	a.mu.Unlock()
	log.Printf("sent %s #%d to %s: %q", p.ID, p.N, p.To, p.Text)

	if next != nil {
		if err := a.produce(ctx, *next); err != nil {
			// Returning an error makes the client retry this record later;
			// forget the send so the retry schedules the next occurrence.
			a.mu.Lock()
			delete(a.done, key)
			a.mu.Unlock()
			return err
		}
	}
	return nil
}

func (a *app) produce(ctx context.Context, p payload) error {
	body, _ := json.Marshal(p)
	// Key = recipient, so one person's messages stay in order on one partition.
	_, err := a.cq.Schedule(ctx, topic, []byte(p.To), body, p.SendAt)
	return err
}

func (a *app) schedule(w http.ResponseWriter, r *http.Request) {
	var in struct {
		From     string    `json:"from"`
		To       string    `json:"to"`
		Text     string    `json:"text"`
		SendAt   time.Time `json:"send_at"`
		RepeatMs int64     `json:"repeat_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, "bad JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	in.Text = strings.TrimSpace(in.Text)
	in.To = strings.TrimSpace(in.To)
	switch {
	case in.Text == "" || in.To == "":
		http.Error(w, "a recipient and a message are required", http.StatusBadRequest)
		return
	case in.SendAt.IsZero():
		http.Error(w, "send_at is required", http.StatusBadRequest)
		return
	case in.RepeatMs != 0 && in.RepeatMs < 1000:
		http.Error(w, "repeat must be at least 1 second", http.StatusBadRequest)
		return
	}
	if in.From == "" {
		in.From = "You"
	}
	p := payload{ID: newID(), From: in.From, To: in.To, Text: in.Text, SendAt: in.SendAt, RepeatMs: in.RepeatMs, N: 1}
	s := &Scheduled{ID: p.ID, From: p.From, To: p.To, Text: p.Text, NextAt: p.SendAt, RepeatMs: p.RepeatMs, Status: "scheduled"}

	// Record it before producing so the sender always finds it.
	a.mu.Lock()
	a.scheduled[p.ID] = s
	a.mu.Unlock()
	if err := a.produce(r.Context(), p); err != nil {
		a.mu.Lock()
		delete(a.scheduled, p.ID)
		a.mu.Unlock()
		http.Error(w, "chronoq: "+err.Error(), http.StatusBadGateway)
		return
	}
	writeJSON(w, s)
}

func (a *app) cancel(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.scheduled[r.PathValue("id")]
	if !ok {
		http.NotFound(w, r)
		return
	}
	if s.Status != "scheduled" {
		http.Error(w, "message is already "+s.Status, http.StatusConflict)
		return
	}
	s.Status = "cancelled"
	writeJSON(w, s)
}

func (a *app) state(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	waiting := -1
	if st, err := a.cq.Stats(ctx, topic); err == nil {
		waiting = 0
		for _, p := range st {
			waiting += p.Scheduled
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var upcoming []*Scheduled
	for _, s := range a.scheduled {
		if s.Status == "scheduled" {
			upcoming = append(upcoming, s)
		}
	}
	sort.Slice(upcoming, func(i, j int) bool { return upcoming[i].NextAt.Before(upcoming[j].NextAt) })
	writeJSON(w, map[string]any{
		"now":        time.Now(),
		"recipients": recipients,
		"upcoming":   upcoming,
		"inbox":      a.inbox,
		"waiting":    waiting,
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func newID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return "msg-" + hex.EncodeToString(b)
}

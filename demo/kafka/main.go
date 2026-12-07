// A web demo of chronoq-kafka: scheduled delivery on top of plain Kafka.
//
// The "app" side of this demo is an ordinary franz-go producer and consumer.
// The only chronoq-specific thing it does is set two headers when producing.
//
// By default it is self-contained: it starts an in-memory Kafka and the
// bridge in this process, so one command is enough:
//
//	go run ./demo/kafka            # then open http://localhost:8082
//
// To use a real cluster instead (with chronoq-kafka running next to it):
//
//	go run ./demo/kafka -embedded=false -brokers kafka-1:9092
package main

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/kafkabridge"
)

//go:embed index.html
var static embed.FS

var targets = []string{"notifications", "payments"}

const (
	hdrID      = "demo-id"
	hdrAttempt = "demo-attempt"
	hdrBurst   = "demo-burst"
	retryDelay = 3 * time.Second
)

type inflight struct {
	ID      string    `json:"id"`
	Target  string    `json:"target"`
	Text    string    `json:"text"`
	DueAt   time.Time `json:"due_at"`
	Attempt int       `json:"attempt"`
}

type event struct {
	Kind         string            `json:"kind"` // received | failed
	ID           string            `json:"id"`
	Topic        string            `json:"topic"`
	Text         string            `json:"text"`
	Attempt      int               `json:"attempt"`
	ScheduledFor time.Time         `json:"scheduled_for"`
	ReceivedAt   time.Time         `json:"received_at"`
	LateMs       float64           `json:"late_ms"`
	Headers      map[string]string `json:"headers"`
}

type burst struct {
	Total      int       `json:"total"`
	Received   int       `json:"received"`
	DueAt      time.Time `json:"due_at"`
	FirstAt    time.Time `json:"first_at"`
	LastAt     time.Time `json:"last_at"`
	ProducedIn float64   `json:"produced_in_ms"`
	maxLate    time.Duration
}

type app struct {
	cl    *kgo.Client
	store *chronoq.Broker // nil when not embedded

	mu       sync.Mutex
	inflight map[string]*inflight
	events   []event
	burst    *burst
	lastSent map[string]any // the most recent record as produced, for display

	inflightFile string // the page's "waiting" list survives restarts too
}

// saveInflight persists the waiting list (caller holds a.mu). Display only:
// the messages themselves are safe in the chronoq store either way.
func (a *app) saveInflight() {
	if a.inflightFile == "" {
		return
	}
	raw, _ := json.Marshal(a.inflight)
	tmp := a.inflightFile + ".tmp"
	if os.WriteFile(tmp, raw, 0o644) == nil {
		os.Rename(tmp, a.inflightFile)
	}
}

func main() {
	embedded := flag.Bool("embedded", true, "run an in-memory Kafka and the bridge in this process")
	brokersFlag := flag.String("brokers", "localhost:9092", "Kafka brokers (when -embedded=false)")
	httpAddr := flag.String("http", ":8082", "HTTP listen address")
	dataDir := flag.String("data", "./chronoq-kafka-demo-data", "where the embedded bridge keeps scheduled messages; survives restarts")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	brokers := strings.Split(*brokersFlag, ",")
	var store *chronoq.Broker
	if *embedded {
		c, err := kfake.NewCluster(
			kfake.AllowAutoTopicCreation(),
			kfake.SeedTopics(3, append([]string{"chronoq.schedule", "chronoq.invalid"}, targets...)...),
		)
		if err != nil {
			log.Fatal(err)
		}
		defer c.Close()
		brokers = c.ListenAddrs()

		// The in-memory Kafka starts empty every time, but scheduled messages
		// live in this directory, so a message scheduled hours ahead is still
		// delivered after the demo restarts (immediately, if it came due
		// while the demo was stopped).
		store, err = chronoq.Open(chronoq.Options{Dir: *dataDir})
		if err != nil {
			log.Fatal(err)
		}
		defer store.Close()
		bridge, err := kafkabridge.New(kafkabridge.Config{Brokers: brokers, Store: store})
		if err != nil {
			log.Fatal(err)
		}
		defer bridge.Close()
		go func() {
			if err := bridge.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Fatalf("bridge: %v", err)
			}
		}()
		log.Printf("embedded: in-memory Kafka on %s + chronoq-kafka bridge", strings.Join(brokers, ","))
	}

	// Where a brand-new consumer group starts. The embedded Kafka is empty on
	// every run, so read it from the start: the bridge may deliver overdue
	// messages before this consumer has joined. On a real cluster the group's
	// committed offsets survive restarts, so start new groups at the end.
	reset := kgo.NewOffset().AtEnd()
	if *embedded {
		reset = kgo.NewOffset().AtStart()
	}

	// From here on this is an ordinary Kafka app.
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup("demo-app"),
		kgo.ConsumeTopics(targets...),
		kgo.ConsumeResetOffset(reset),
		kgo.ProducerLinger(0),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	a := &app{cl: cl, store: store, inflight: map[string]*inflight{}}
	if *embedded {
		a.inflightFile = filepath.Join(*dataDir, "demo-inflight.json")
		if raw, err := os.ReadFile(a.inflightFile); err == nil {
			json.Unmarshal(raw, &a.inflight)
		}
	}
	go a.consume(ctx)

	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /api/state", a.state)
	mux.HandleFunc("POST /api/schedule", a.schedule)
	mux.HandleFunc("POST /api/burst", a.startBurst)
	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		srv.Shutdown(context.Background())
	}()
	log.Printf("Kafka demo on http://localhost%s", *httpAddr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// produce sends rec to chronoq.schedule, asking for delivery to target at
// `at`. This is the whole integration: two headers.
func (a *app) produce(ctx context.Context, target string, at time.Time, key, value []byte, extra ...kgo.RecordHeader) *kgo.Record {
	return &kgo.Record{
		Topic:   "chronoq.schedule",
		Key:     key,
		Value:   value,
		Headers: append(kafkabridge.ScheduleAt(target, at), extra...),
	}
}

func (a *app) schedule(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Target  string `json:"target"`
		Text    string `json:"text"`
		DelayMs int64  `json:"delay_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || strings.TrimSpace(in.Text) == "" {
		http.Error(w, "need JSON {target, text, delay_ms}", http.StatusBadRequest)
		return
	}
	if !contains(targets, in.Target) {
		http.Error(w, "unknown target", http.StatusBadRequest)
		return
	}
	id := newID()
	at := time.Now().Add(time.Duration(in.DelayMs) * time.Millisecond)
	rec := a.produce(r.Context(), in.Target, at, []byte(id), []byte(in.Text),
		kgo.RecordHeader{Key: hdrID, Value: []byte(id)},
		kgo.RecordHeader{Key: hdrAttempt, Value: []byte("1")},
	)
	a.mu.Lock()
	a.inflight[id] = &inflight{ID: id, Target: in.Target, Text: in.Text, DueAt: at, Attempt: 1}
	a.saveInflight()
	a.lastSent = describe(rec)
	a.mu.Unlock()
	if err := a.cl.ProduceSync(r.Context(), rec).FirstErr(); err != nil {
		a.mu.Lock()
		delete(a.inflight, id)
		a.saveInflight()
		a.mu.Unlock()
		http.Error(w, "produce: "+err.Error(), http.StatusBadGateway)
		return
	}
	writeJSON(w, map[string]string{"id": id})
}

func (a *app) startBurst(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	if n <= 0 || n > 200_000 {
		n = 10_000
	}
	a.mu.Lock()
	if a.burst != nil && a.burst.Received < a.burst.Total {
		a.mu.Unlock()
		http.Error(w, "a burst is still running", http.StatusConflict)
		return
	}
	due := time.Now().Add(5 * time.Second)
	a.burst = &burst{Total: n, DueAt: due}
	a.mu.Unlock()

	start := time.Now()
	recs := make([]*kgo.Record, n)
	for i := range recs {
		recs[i] = a.produce(r.Context(), "notifications", due,
			[]byte(strconv.Itoa(i%64)), []byte("burst #"+strconv.Itoa(i)),
			kgo.RecordHeader{Key: hdrBurst, Value: []byte("1")})
	}
	if err := a.cl.ProduceSync(r.Context(), recs...).FirstErr(); err != nil {
		http.Error(w, "produce: "+err.Error(), http.StatusBadGateway)
		return
	}
	a.mu.Lock()
	a.burst.ProducedIn = float64(time.Since(start).Microseconds()) / 1000
	a.mu.Unlock()
	writeJSON(w, map[string]any{"n": n, "due_at": due})
}

// consume is the "your consumer" side: a plain Kafka consumer group on the
// target topics.
func (a *app) consume(ctx context.Context) {
	for {
		fetches := a.cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(t string, p int32, err error) { log.Printf("fetch %s/%d: %v", t, p, err) })
		now := time.Now()
		var retries []*kgo.Record
		a.mu.Lock()
		fetches.EachRecord(func(r *kgo.Record) {
			h := headers(r)
			sched, _ := time.Parse(time.RFC3339Nano, h[kafkabridge.HeaderScheduledFor])
			late := now.Sub(sched)
			if h[hdrBurst] != "" {
				b := a.burst
				if b == nil {
					return
				}
				b.Received++
				if b.FirstAt.IsZero() {
					b.FirstAt = now
				}
				b.LastAt = now
				b.maxLate = max(b.maxLate, late)
				return
			}
			id := h[hdrID]
			attempt, _ := strconv.Atoi(h[hdrAttempt])
			ev := event{
				Kind: "received", ID: id, Topic: r.Topic, Text: string(r.Value), Attempt: attempt,
				ScheduledFor: sched, ReceivedAt: now, LateMs: float64(late.Microseconds()) / 1000, Headers: h,
			}
			// Payments fail on the first attempt, to show retry-with-backoff:
			// re-schedule the same record 3s later through chronoq.
			if r.Topic == "payments" && attempt == 1 {
				ev.Kind = "failed"
				next := now.Add(retryDelay)
				retries = append(retries, a.produce(ctx, r.Topic, next, r.Key, r.Value,
					kgo.RecordHeader{Key: hdrID, Value: []byte(id)},
					kgo.RecordHeader{Key: hdrAttempt, Value: []byte("2")},
				))
				if f := a.inflight[id]; f != nil {
					f.DueAt, f.Attempt = next, 2
					a.saveInflight()
				}
			} else {
				delete(a.inflight, id)
				a.saveInflight()
			}
			a.events = append(a.events, ev)
			if len(a.events) > 100 {
				a.events = a.events[len(a.events)-100:]
			}
		})
		a.mu.Unlock()
		if len(retries) > 0 {
			if err := a.cl.ProduceSync(ctx, retries...).FirstErr(); err != nil {
				log.Printf("scheduling retry: %v", err)
			}
		}
	}
}

func (a *app) state(w http.ResponseWriter, _ *http.Request) {
	held := -1
	if a.store != nil {
		if st, err := a.store.Stats("kafka-bridge"); err == nil {
			held = 0
			for _, p := range st {
				held += p.Scheduled
			}
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	fl := make([]*inflight, 0, len(a.inflight))
	for _, f := range a.inflight {
		fl = append(fl, f)
	}
	sort.Slice(fl, func(i, j int) bool { return fl[i].DueAt.Before(fl[j].DueAt) })
	var b map[string]any
	if a.burst != nil {
		b = map[string]any{
			"total": a.burst.Total, "received": a.burst.Received, "due_at": a.burst.DueAt,
			"first_at": a.burst.FirstAt, "last_at": a.burst.LastAt,
			"produced_in_ms": a.burst.ProducedIn,
			"max_late_ms":    float64(a.burst.maxLate.Microseconds()) / 1000,
		}
	}
	writeJSON(w, map[string]any{
		"now":       time.Now(),
		"targets":   targets,
		"held":      held,
		"inflight":  fl,
		"events":    a.events,
		"burst":     b,
		"last_sent": a.lastSent,
	})
}

func describe(r *kgo.Record) map[string]any {
	h := map[string]string{}
	var order []string
	for _, x := range r.Headers {
		h[x.Key] = string(x.Value)
		order = append(order, x.Key)
	}
	return map[string]any{"topic": r.Topic, "key": string(r.Key), "value": string(r.Value), "headers": h, "header_order": order}
}

func headers(r *kgo.Record) map[string]string {
	m := make(map[string]string, len(r.Headers))
	for _, h := range r.Headers {
		m[h.Key] = string(h.Value)
	}
	return m
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func newID() string {
	b := make([]byte, 3)
	rand.Read(b)
	return hex.EncodeToString(b)
}

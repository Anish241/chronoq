// chronoqbench schedules N messages at random times over a window, consumes
// them, and reports produce throughput, memory, delivery lateness and
// restart (recovery) time.
//
//	go run ./cmd/chronoqbench -n 1000000 -window 30s -partitions 8
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Anish241/chronoq"
)

func main() {
	n := flag.Int("n", 1_000_000, "messages to schedule")
	window := flag.Duration("window", 30*time.Second, "spread delivery times uniformly over this window (0 = all at the same instant)")
	lead := flag.Duration("lead", 2*time.Second, "first delivery time, measured from the start of producing")
	parts := flag.Int("partitions", 8, "partitions")
	size := flag.Int("size", 100, "payload bytes")
	producers := flag.Int("producers", 8, "concurrent producer goroutines")
	consumers := flag.Int("consumers", 4, "consumers in the group")
	dir := flag.String("dir", "", "data dir (default: a temp dir, removed afterwards)")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "chronoqbench")
		if err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(d)
		*dir = d
	}
	b, err := chronoq.Open(chronoq.Options{Dir: *dir})
	if err != nil {
		log.Fatal(err)
	}
	if err := b.CreateTopic("bench", *parts); err != nil {
		log.Fatal(err)
	}

	// Delivery times start 2s after the produce phase begins... unless the
	// produce phase itself is slower; the lateness stats then show it.
	base := time.Now().Add(*lead)
	fmt.Printf("scheduling %d messages (%d B each) over %v on %d partitions with %d producers\n",
		*n, *size, *window, *parts, *producers)

	var next atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for p := 0; p < *producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			val := make([]byte, *size)
			key := make([]byte, 8)
			for {
				i := next.Add(1) - 1
				if i >= int64(*n) {
					return
				}
				at := base
				if *window > 0 {
					at = base.Add(time.Duration(rand.Int64N(int64(*window))))
				}
				binary.BigEndian.PutUint64(key, uint64(i))
				binary.BigEndian.PutUint64(val, uint64(at.UnixNano()))
				if _, err := b.Produce("bench", chronoq.Record{Key: key, Value: val, DeliverAt: at}); err != nil {
					log.Fatal(err)
				}
			}
		}()
	}
	wg.Wait()
	prodDur := time.Since(start)
	fmt.Printf("produce:  %v  (%.0f msg/s)\n", prodDur.Round(time.Millisecond), float64(*n)/prodDur.Seconds())

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Printf("memory:   %.0f MB heap in use with %d messages pending\n", float64(ms.HeapInuse)/1e6, pending(b))
	fmt.Printf("disk:     %.0f MB\n", float64(dirSize(*dir))/1e6)

	// Consume everything and record how late each message arrived.
	lates := make([][]time.Duration, *consumers)   // received - DeliverAt
	release := make([][]time.Duration, *consumers) // ReadyAt - DeliverAt (scheduler only)
	var got atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	var cwg sync.WaitGroup
	for c := 0; c < *consumers; c++ {
		cons, err := b.Subscribe("bench-group", "bench", chronoq.ConsumerOptions{})
		if err != nil {
			log.Fatal(err)
		}
		cwg.Add(1)
		go func(c int, cons *chronoq.Consumer) {
			defer cwg.Done()
			defer cons.Close()
			for {
				msgs, err := cons.Poll(ctx, 1000)
				if err != nil {
					return
				}
				now := time.Now()
				for _, m := range msgs {
					want := time.Unix(0, int64(binary.BigEndian.Uint64(m.Value)))
					lates[c] = append(lates[c], now.Sub(want))
					release[c] = append(release[c], m.ReadyAt.Sub(want))
				}
				cons.Commit()
				if got.Add(int64(len(msgs))) >= int64(*n) {
					cancel()
				}
			}
		}(c, cons)
	}
	<-ctx.Done()
	cwg.Wait()

	report := func(label string, per [][]time.Duration) {
		var all []time.Duration
		for _, l := range per {
			all = append(all, l...)
		}
		slices.Sort(all)
		early := 0
		for _, d := range all {
			if d < 0 {
				early++
			}
		}
		pct := func(p float64) time.Duration { return all[int(p*float64(len(all)-1))].Round(10 * time.Microsecond) }
		fmt.Printf("%s p50 %v  p99 %v  p99.9 %v  max %v  (%d of %d early)\n",
			label, pct(.50), pct(.99), pct(.999), pct(1), early, len(all))
	}
	report("released late by:     ", release)
	report("received by consumer: ", lates)

	// Restart cost: schedule the same number again far in the future, close,
	// and time how long Open takes to rebuild the scheduler state.
	far := time.Now().Add(time.Hour)
	val := make([]byte, *size)
	for i := 0; i < *n; i++ {
		b.Produce("bench", chronoq.Record{Value: val, DeliverAt: far.Add(time.Duration(i))})
	}
	b.Close()
	t0 := time.Now()
	b, err = chronoq.Open(chronoq.Options{Dir: *dir})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("restart:  %v to reopen with %d messages pending\n", time.Since(t0).Round(time.Millisecond), pending(b))
	b.Close()
}

func pending(b *chronoq.Broker) int {
	st, _ := b.Stats("bench")
	n := 0
	for _, p := range st {
		n += p.Scheduled
	}
	return n
}

func dirSize(dir string) int64 {
	var total int64
	filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

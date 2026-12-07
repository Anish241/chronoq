// Run: go run ./examples/basic
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Anish241/chronoq"
)

func main() {
	dir, _ := os.MkdirTemp("", "chronoq-demo")
	defer os.RemoveAll(dir)

	b, err := chronoq.Open(chronoq.Options{Dir: dir})
	if err != nil {
		log.Fatal(err)
	}
	defer b.Close()

	if err := b.CreateTopic("reminders", 3); err != nil {
		log.Fatal(err)
	}

	start := time.Now()
	b.Schedule("reminders", []byte("user-1"), []byte("in 3s"), start.Add(3*time.Second))
	b.Schedule("reminders", []byte("user-2"), []byte("in 1s"), start.Add(1*time.Second))
	b.Schedule("reminders", []byte("user-3"), []byte("in 2s"), start.Add(2*time.Second))
	b.Publish("reminders", []byte("user-4"), []byte("right now"))

	c, err := b.Subscribe("notifier", "reminders", chronoq.ConsumerOptions{})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for got := 0; got < 4; {
		msgs, err := c.Poll(ctx, 100)
		if err != nil {
			log.Fatal(err)
		}
		for _, m := range msgs {
			fmt.Printf("+%4dms  p%d@%d  %-6s %q\n",
				time.Since(start).Milliseconds(), m.Partition, m.Offset, m.Key, m.Value)
			got++
		}
		if err := c.Commit(); err != nil {
			log.Fatal(err)
		}
	}
}

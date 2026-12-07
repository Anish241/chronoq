// A plain Kafka producer and consumer (franz-go) using chronoq-kafka for
// scheduled delivery. Nothing chronoq-specific except two headers.
//
//	go run ./cmd/chronoq-kafka -dev     # terminal 1
//	go run ./examples/kafka             # terminal 2
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:9092", "Kafka brokers")
	flag.Parse()
	ctx := context.Background()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumeTopics("notifications"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	start := time.Now()
	send := func(text string, delay time.Duration) {
		rec := &kgo.Record{
			Topic: "chronoq.schedule",
			Key:   []byte("user-42"),
			Value: []byte(text),
			Headers: []kgo.RecordHeader{
				{Key: "chronoq-target", Value: []byte("notifications")},
				{Key: "chronoq-delay", Value: []byte(delay.String())},
			},
		}
		if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("+%5dms  scheduled %-22q for +%v\n", time.Since(start).Milliseconds(), text, delay)
	}
	send("your trial ends soon", 3*time.Second)
	send("welcome!", 1*time.Second)
	send("how's it going?", 2*time.Second)

	for got := 0; got < 3; {
		fetches := cl.PollFetches(ctx)
		fetches.EachError(func(t string, p int32, err error) { log.Printf("fetch %s/%d: %v", t, p, err) })
		fetches.EachRecord(func(r *kgo.Record) {
			got++
			fmt.Printf("+%5dms  received  %-22q on %s\n", time.Since(start).Milliseconds(), r.Value, r.Topic)
		})
	}
}

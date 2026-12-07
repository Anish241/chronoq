// chronoq-kafka adds scheduled delivery to an existing Kafka cluster.
//
// Produce to "chronoq.schedule" with headers chronoq-target and
// chronoq-deliver-at (or chronoq-delay), using any Kafka client; the record
// shows up on the target topic at that time.
//
//	go run ./cmd/chronoq-kafka -brokers localhost:9092
//
// No Kafka handy? -dev starts an in-memory Kafka on localhost:9092 too:
//
//	go run ./cmd/chronoq-kafka -dev
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/kafkabridge"
)

func main() {
	brokers := flag.String("brokers", "localhost:9092", "comma-separated Kafka seed brokers")
	dir := flag.String("data", "./chronoq-kafka-data", "where scheduled records are kept until due")
	scheduleTopic := flag.String("schedule-topic", "chronoq.schedule", "topic producers send scheduled records to")
	invalidTopic := flag.String("invalid-topic", "chronoq.invalid", "topic for records that can't be scheduled or delivered")
	group := flag.String("group", "chronoq-bridge", "Kafka consumer group for the bridge")
	dev := flag.Bool("dev", false, "also run an in-memory Kafka on localhost:9092 (for trying it out; data is lost on exit)")
	flag.Parse()

	if *dev {
		c, err := kfake.NewCluster(
			kfake.Ports(9092),
			kfake.AllowAutoTopicCreation(),
			kfake.DefaultNumPartitions(3),
			kfake.SeedTopics(3, *scheduleTopic, *invalidTopic),
		)
		if err != nil {
			log.Fatalf("dev kafka: %v", err)
		}
		defer c.Close()
		*brokers = strings.Join(c.ListenAddrs(), ",")
		log.Printf("dev mode: in-memory Kafka listening on %s (topics are auto-created)", *brokers)
	}

	store, err := chronoq.Open(chronoq.Options{Dir: *dir})
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer store.Close()

	b, err := kafkabridge.New(kafkabridge.Config{
		Brokers:       strings.Split(*brokers, ","),
		ScheduleTopic: *scheduleTopic,
		InvalidTopic:  *invalidTopic,
		Group:         *group,
		Store:         store,
	})
	if err != nil {
		log.Fatalf("bridge: %v", err)
	}
	defer b.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("chronoq-kafka: scheduling records from %q on %s (store in %s)", *scheduleTopic, *brokers, *dir)
	if err := b.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("bridge stopped: %v", err)
		os.Exit(1)
	}
}

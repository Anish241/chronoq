// chronoqd runs a chronoq broker as a standalone gRPC server.
//
//	go run ./cmd/chronoqd -addr :7070 -data ./chronoq-data -topics orders:3,emails:1
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/Anish241/chronoq"
	"github.com/Anish241/chronoq/server"
)

func main() {
	addr := flag.String("addr", ":7070", "gRPC listen address")
	dir := flag.String("data", "./chronoq-data", "data directory")
	sync := flag.Bool("sync", false, "fsync every produce and release (slower, no data loss on power failure)")
	topics := flag.String("topics", "", "topics to create on start, e.g. orders:3,emails:1")
	flag.Parse()

	b, err := chronoq.Open(chronoq.Options{Dir: *dir, SyncWrites: *sync})
	if err != nil {
		log.Fatalf("open broker: %v", err)
	}
	for _, spec := range strings.Split(*topics, ",") {
		if spec = strings.TrimSpace(spec); spec == "" {
			continue
		}
		name, parts, _ := strings.Cut(spec, ":")
		n := 1
		if parts != "" {
			if n, err = strconv.Atoi(parts); err != nil {
				log.Fatalf("bad -topics entry %q", spec)
			}
		}
		if err := b.CreateTopic(name, n); err != nil {
			log.Fatalf("create topic %s: %v", name, err)
		}
	}

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	server.New(b).Register(gs)
	reflection.Register(gs) // lets grpcurl / Postman discover the API

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Printf("shutting down")
		done := make(chan struct{})
		go func() { gs.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second): // Subscribe streams never end on their own
			gs.Stop()
		}
	}()

	log.Printf("chronoqd listening on %s, data in %s", lis.Addr(), *dir)
	if err := gs.Serve(lis); err != nil {
		log.Printf("serve: %v", err)
	}
	if err := b.Close(); err != nil {
		log.Printf("close broker: %v", err)
	}
}

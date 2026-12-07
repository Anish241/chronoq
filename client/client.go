// Package client is a Go client for a chronoqd gRPC server.
package client

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Anish241/chronoq"
	pb "github.com/Anish241/chronoq/gen/chronoqv1"
)

// Headers the retry logic in Consume reads and writes.
const (
	HeaderAttempt = "chronoq-attempt" // 1-based delivery attempt, decimal
	HeaderError   = "chronoq-error"   // last handler error (on retries and dead letters)
)

// Client talks to one chronoqd server. Safe for concurrent use.
type Client struct {
	conn *grpc.ClientConn
	api  pb.ChronoqClient
}

// Dial connects to addr (e.g. "localhost:7070"). Without options the
// connection is plaintext; pass grpc.WithTransportCredentials for TLS.
// The connection is established lazily, so Dial succeeds even if the
// server is not up yet.
func Dial(addr string, opts ...grpc.DialOption) (*Client, error) {
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, api: pb.NewChronoqClient(conn)}, nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// CreateTopic creates topic if it does not exist.
func (c *Client) CreateTopic(ctx context.Context, topic string, partitions int) error {
	_, err := c.api.CreateTopic(ctx, &pb.CreateTopicRequest{Topic: topic, Partitions: int32(partitions)})
	return err
}

// Produce sends one record. A zero DeliverAt means "now".
func (c *Client) Produce(ctx context.Context, topic string, rec chronoq.Record) (chronoq.Receipt, error) {
	req := &pb.ProduceRequest{Topic: topic, Key: rec.Key, Value: rec.Value}
	for _, h := range rec.Headers {
		req.Headers = append(req.Headers, &pb.Header{Key: h.Key, Value: h.Value})
	}
	if !rec.DeliverAt.IsZero() {
		req.DeliverAt = timestamppb.New(rec.DeliverAt)
	}
	resp, err := c.api.Produce(ctx, req)
	if err != nil {
		return chronoq.Receipt{}, err
	}
	return chronoq.Receipt{Partition: int(resp.Partition), Scheduled: resp.Scheduled, Offset: resp.Offset}, nil
}

// Publish delivers immediately.
func (c *Client) Publish(ctx context.Context, topic string, key, value []byte) (chronoq.Receipt, error) {
	return c.Produce(ctx, topic, chronoq.Record{Key: key, Value: value})
}

// Schedule delivers at the given time.
func (c *Client) Schedule(ctx context.Context, topic string, key, value []byte, at time.Time) (chronoq.Receipt, error) {
	return c.Produce(ctx, topic, chronoq.Record{Key: key, Value: value, DeliverAt: at})
}

// Stats returns per-partition stats for topic.
func (c *Client) Stats(ctx context.Context, topic string) ([]chronoq.PartitionStats, error) {
	resp, err := c.api.Stats(ctx, &pb.StatsRequest{Topic: topic})
	if err != nil {
		return nil, err
	}
	out := make([]chronoq.PartitionStats, len(resp.Partitions))
	for i, p := range resp.Partitions {
		out[i] = chronoq.PartitionStats{
			Partition:      int(p.Partition),
			Scheduled:      int(p.Scheduled),
			ReadyEndOffset: p.ReadyEndOffset,
		}
		if p.NextDeliverAt != nil {
			out[i].NextDeliverAt = p.NextDeliverAt.AsTime()
		}
	}
	return out, nil
}

// SubscribeOptions configures Subscribe.
type SubscribeOptions struct {
	Start    chronoq.StartPosition
	MaxBatch int // per streamed batch; 0 = server default
}

// Subscription is one consumer-group membership, alive while the stream is.
// Next must be called from a single goroutine; Ack may be called from any.
type Subscription struct {
	stream pb.Chronoq_SubscribeClient
	cancel context.CancelFunc
	sendMu sync.Mutex
	buf    []*pb.Message
}

// Subscribe joins group on topic.
func (c *Client) Subscribe(ctx context.Context, group, topic string, opts SubscribeOptions) (*Subscription, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := c.api.Subscribe(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	start := pb.StartPosition_START_POSITION_EARLIEST
	if opts.Start == chronoq.StartLatest {
		start = pb.StartPosition_START_POSITION_LATEST
	}
	err = stream.Send(&pb.SubscribeRequest{Kind: &pb.SubscribeRequest_Join_{Join: &pb.SubscribeRequest_Join{
		Group: group, Topic: topic, Start: start, MaxBatch: uint32(opts.MaxBatch),
	}}})
	if err != nil {
		cancel()
		return nil, err
	}
	return &Subscription{stream: stream, cancel: cancel}, nil
}

// Next blocks until the next message is ready (its DeliverAt has passed).
func (s *Subscription) Next() (chronoq.Message, error) {
	for len(s.buf) == 0 {
		resp, err := s.stream.Recv()
		if err != nil {
			return chronoq.Message{}, err
		}
		s.buf = resp.Messages
	}
	m := s.buf[0]
	s.buf = s.buf[1:]
	return fromProto(m), nil
}

// Ack commits m and everything before it on m's partition.
func (s *Subscription) Ack(m chronoq.Message) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(&pb.SubscribeRequest{Kind: &pb.SubscribeRequest_Commit_{Commit: &pb.SubscribeRequest_Commit{
		Partition: int32(m.Partition), NextOffset: m.Offset + 1,
	}}})
}

// Close leaves the group. Unacked messages will be redelivered.
func (s *Subscription) Close() {
	s.sendMu.Lock()
	s.stream.CloseSend()
	s.sendMu.Unlock()
	s.cancel()
}

// Handler processes one message. Returning an error schedules a retry.
type Handler func(ctx context.Context, m chronoq.Message) error

// ConsumeOptions configures Consume.
type ConsumeOptions struct {
	Start chronoq.StartPosition
	// MaxAttempts before a message goes to the dead-letter topic. Default 5.
	MaxAttempts int
	// Backoff returns the delay before attempt n+1 after attempt n failed.
	// Default: 1s, 2s, 4s, ... capped at 5m.
	Backoff func(attempt int) time.Duration
	// DeadLetterTopic receives messages that exhausted their attempts.
	// Default "<topic>.dlq" (created with 1 partition if missing).
	DeadLetterTopic string
	// Logf for reconnects and dead letters. Default log.Printf.
	Logf func(format string, args ...any)
}

// Consume runs h for every message of topic as a member of group until ctx
// is done, reconnecting if the server goes away.
//
// When h fails, the message is re-produced to the same topic with
// DeliverAt = now + Backoff(attempt) — chronoq's scheduler is the retry
// queue — and the original is acked, so one bad message never blocks its
// partition. After MaxAttempts it goes to the dead-letter topic instead.
func (c *Client) Consume(ctx context.Context, group, topic string, opts ConsumeOptions, h Handler) error {
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 5
	}
	if opts.Backoff == nil {
		opts.Backoff = func(n int) time.Duration {
			d := time.Second << min(n-1, 20)
			return min(d, 5*time.Minute)
		}
	}
	if opts.DeadLetterTopic == "" {
		opts.DeadLetterTopic = topic + ".dlq"
	}
	if opts.Logf == nil {
		opts.Logf = log.Printf
	}
	wait := 200 * time.Millisecond
	for {
		err := c.consumeOnce(ctx, group, topic, opts, h)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if code := status.Code(err); code == codes.NotFound || code == codes.InvalidArgument {
			return err // misconfiguration; retrying won't help
		}
		opts.Logf("chronoq client: %s/%s: %v; reconnecting in %v", group, topic, err, wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(wait*2, 5*time.Second)
	}
}

func (c *Client) consumeOnce(ctx context.Context, group, topic string, opts ConsumeOptions, h Handler) error {
	sub, err := c.Subscribe(ctx, group, topic, SubscribeOptions{Start: opts.Start})
	if err != nil {
		return err
	}
	defer sub.Close()
	for {
		m, err := sub.Next()
		if err != nil {
			return err
		}
		if herr := h(ctx, m); herr != nil {
			if ctx.Err() != nil {
				return ctx.Err() // shutting down: leave unacked for redelivery
			}
			if err := c.retry(ctx, topic, m, herr, opts); err != nil {
				return fmt.Errorf("scheduling retry: %w", err) // unacked -> redelivered
			}
		}
		if err := sub.Ack(m); err != nil {
			return err
		}
	}
}

func (c *Client) retry(ctx context.Context, topic string, m chronoq.Message, herr error, opts ConsumeOptions) error {
	attempt := Attempt(m)
	headers := make([]chronoq.Header, 0, len(m.Headers)+2)
	for _, h := range m.Headers {
		if h.Key != HeaderAttempt && h.Key != HeaderError {
			headers = append(headers, h)
		}
	}
	headers = append(headers,
		chronoq.Header{Key: HeaderAttempt, Value: []byte(strconv.Itoa(attempt + 1))},
		chronoq.Header{Key: HeaderError, Value: []byte(herr.Error())},
	)
	rec := chronoq.Record{Key: m.Key, Value: m.Value, Headers: headers}
	if attempt >= opts.MaxAttempts {
		opts.Logf("chronoq client: %s p%d@%d failed %d times, dead-lettering: %v", topic, m.Partition, m.Offset, attempt, herr)
		_, err := c.Produce(ctx, opts.DeadLetterTopic, rec)
		if status.Code(err) == codes.NotFound {
			if err := c.CreateTopic(ctx, opts.DeadLetterTopic, 1); err != nil {
				return err
			}
			_, err = c.Produce(ctx, opts.DeadLetterTopic, rec)
		}
		return err
	}
	rec.DeliverAt = time.Now().Add(opts.Backoff(attempt))
	_, err := c.Produce(ctx, topic, rec)
	return err
}

// Attempt returns which delivery attempt m is (1 for the first).
func Attempt(m chronoq.Message) int {
	for _, h := range m.Headers {
		if h.Key == HeaderAttempt {
			if n, err := strconv.Atoi(string(h.Value)); err == nil && n > 0 {
				return n
			}
		}
	}
	return 1
}

func fromProto(m *pb.Message) chronoq.Message {
	out := chronoq.Message{
		Topic:      m.Topic,
		Partition:  int(m.Partition),
		Offset:     m.Offset,
		Key:        m.Key,
		Value:      m.Value,
		ProducedAt: m.ProducedAt.AsTime(),
		DeliverAt:  m.DeliverAt.AsTime(),
		ReadyAt:    m.ReadyAt.AsTime(),
	}
	for _, h := range m.Headers {
		out.Headers = append(out.Headers, chronoq.Header{Key: h.Key, Value: h.Value})
	}
	return out
}

// IsUnavailable reports whether err means the server could not be reached.
func IsUnavailable(err error) bool {
	return status.Code(err) == codes.Unavailable || errors.Is(err, context.DeadlineExceeded)
}

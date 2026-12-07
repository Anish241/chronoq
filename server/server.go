// Package server exposes a chronoq.Broker over gRPC (see
// proto/chronoq/v1/chronoq.proto).
package server

import (
	"context"
	"errors"
	"io"
	"log"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Anish241/chronoq"
	pb "github.com/Anish241/chronoq/gen/chronoqv1"
)

const defaultMaxBatch = 100

// Server implements chronoqv1.ChronoqServer on top of a Broker.
type Server struct {
	pb.UnimplementedChronoqServer
	b *chronoq.Broker
}

// New wraps b. The caller still owns b and must Close it.
func New(b *chronoq.Broker) *Server { return &Server{b: b} }

// Register attaches the service to a gRPC server.
func (s *Server) Register(g *grpc.Server) { pb.RegisterChronoqServer(g, s) }

func (s *Server) CreateTopic(_ context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if err := s.b.CreateTopic(req.GetTopic(), int(req.GetPartitions())); err != nil {
		return nil, toStatus(err)
	}
	return &pb.CreateTopicResponse{}, nil
}

func (s *Server) Produce(_ context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	rec := chronoq.Record{Key: req.GetKey(), Value: req.GetValue()}
	if len(rec.Key) == 0 {
		rec.Key = nil // proto can't tell nil from empty; empty means round-robin
	}
	if rec.Value == nil {
		rec.Value = []byte{}
	}
	for _, h := range req.GetHeaders() {
		rec.Headers = append(rec.Headers, chronoq.Header{Key: h.GetKey(), Value: h.GetValue()})
	}
	if req.GetDeliverAt() != nil {
		if err := req.GetDeliverAt().CheckValid(); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "deliver_at: %v", err)
		}
		rec.DeliverAt = req.GetDeliverAt().AsTime()
	}
	r, err := s.b.Produce(req.GetTopic(), rec)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.ProduceResponse{Partition: int32(r.Partition), Scheduled: r.Scheduled, Offset: r.Offset}, nil
}

func (s *Server) Subscribe(stream pb.Chronoq_SubscribeServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	join := first.GetJoin()
	if join == nil {
		return status.Error(codes.InvalidArgument, "first message on the stream must be join")
	}
	opts := chronoq.ConsumerOptions{}
	if join.GetStart() == pb.StartPosition_START_POSITION_LATEST {
		opts.Start = chronoq.StartLatest
	}
	c, err := s.b.Subscribe(join.GetGroup(), join.GetTopic(), opts)
	if err != nil {
		return toStatus(err)
	}
	defer c.Close() // leaving the group rebalances its partitions to others

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	// Commits arrive on the same stream; handle them alongside polling.
	commitErr := make(chan error, 1)
	go func() {
		defer cancel()
		for {
			req, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) && status.Code(err) != codes.Canceled {
					commitErr <- err
				}
				return
			}
			cm := req.GetCommit()
			if cm == nil {
				commitErr <- status.Error(codes.InvalidArgument, "only commit messages may follow join")
				return
			}
			err = c.CommitOffset(int(cm.GetPartition()), cm.GetNextOffset())
			switch {
			case err == nil:
			case errors.Is(err, chronoq.ErrRebalanced), errors.Is(err, chronoq.ErrNotAssigned):
				// Partition moved; the new owner will redeliver. Expected.
			default:
				commitErr <- toStatus(err)
				return
			}
		}
	}()

	max := int(join.GetMaxBatch())
	if max <= 0 {
		max = defaultMaxBatch
	}
	for {
		msgs, err := c.Poll(ctx, max)
		if err != nil {
			select {
			case e := <-commitErr:
				return e
			default:
			}
			if ctx.Err() != nil {
				return nil // client closed the stream
			}
			return toStatus(err)
		}
		resp := &pb.SubscribeResponse{Messages: make([]*pb.Message, len(msgs))}
		for i, m := range msgs {
			resp.Messages[i] = toProto(m)
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func (s *Server) Stats(_ context.Context, req *pb.StatsRequest) (*pb.StatsResponse, error) {
	st, err := s.b.Stats(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}
	out := &pb.StatsResponse{}
	for _, p := range st {
		ps := &pb.PartitionStats{
			Partition:      int32(p.Partition),
			Scheduled:      int64(p.Scheduled),
			ReadyEndOffset: p.ReadyEndOffset,
		}
		if !p.NextDeliverAt.IsZero() {
			ps.NextDeliverAt = timestamppb.New(p.NextDeliverAt)
		}
		out.Partitions = append(out.Partitions, ps)
	}
	return out, nil
}

func toProto(m chronoq.Message) *pb.Message {
	out := &pb.Message{
		Topic:      m.Topic,
		Partition:  int32(m.Partition),
		Offset:     m.Offset,
		Key:        m.Key,
		Value:      m.Value,
		ProducedAt: timestamppb.New(m.ProducedAt),
		DeliverAt:  timestamppb.New(m.DeliverAt),
		ReadyAt:    timestamppb.New(m.ReadyAt),
	}
	for _, h := range m.Headers {
		out.Headers = append(out.Headers, &pb.Header{Key: h.Key, Value: h.Value})
	}
	return out
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, chronoq.ErrInvalidName):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, chronoq.ErrTopicNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, chronoq.ErrTopicExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, chronoq.ErrClosed), errors.Is(err, chronoq.ErrConsumerClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	log.Printf("chronoq server: internal error: %v", err)
	return status.Error(codes.Internal, err.Error())
}

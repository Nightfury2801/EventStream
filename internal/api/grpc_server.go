package api

import (
	"context"
	"io"

	"eventstream/internal/broker"
	"eventstream/eventstream/proto/eventstreampb"
)

type Server struct {
	eventstreampb.UnimplementedEventStreamServer
	B *broker.Broker
}

func NewServer(b *broker.Broker) *Server { return &Server{B: b} }

func (s *Server) Publish(ctx context.Context, req *eventstreampb.PublishRequest) (*eventstreampb.PublishResponse, error) {
	offset, err := s.B.Publish(req.GetTopic(), req.GetPayload())
	if err != nil {
		return nil, err
	}
	return &eventstreampb.PublishResponse{Offset: offset}, nil
}

func (s *Server) Subscribe(req *eventstreampb.SubscribeRequest, stream eventstreampb.EventStream_SubscribeServer) error {
	ch, cleanup, err := s.B.Subscribe(stream.Context(), req.GetTopic(), req.GetFromOffset())
	if err != nil {
    	return err
	}
	defer cleanup()


	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case msg, ok := <-ch:
			if !ok {
				return io.EOF
			}
			if err := stream.Send(&eventstreampb.SubscribeResponse{
				Topic:   msg.Topic,
				Offset:  msg.Offset,
				Payload: msg.Data,
			}); err != nil {
				return err
			}
		}
	}
}

func (s *Server) SubscribeGroup(req *eventstreampb.SubscribeGroupRequest, stream eventstreampb.EventStream_SubscribeServer) error {
	ch, cleanup, err := s.B.SubscribeGroup(stream.Context(), req.GetTopic(), req.GetGroup())
	if err != nil {
		return err
	}
	defer cleanup()

	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case msg, ok := <-ch:
			if !ok {
				return io.EOF
			}
			if err := stream.Send(&eventstreampb.SubscribeResponse{
				Topic:   msg.Topic,
				Offset:  msg.Offset,
				Payload: msg.Data,
			}); err != nil {
				return err
			}
		}
	}
}

func (s *Server) Ack(ctx context.Context, req *eventstreampb.AckRequest) (*eventstreampb.AckResponse, error) {
	if err := s.B.Ack(req.GetTopic(), req.GetGroup(), req.GetOffset()); err != nil {
		return nil, err
	}
	return &eventstreampb.AckResponse{}, nil
}

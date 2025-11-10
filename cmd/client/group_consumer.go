package main

import (
	"context"
	"fmt"
	"time"

	"eventstream/eventstream/proto/eventstreampb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	c := eventstreampb.NewEventStreamClient(conn)

	group := "payments-service-A" // run multiple consumers with the same group to share load
	stream, err := c.SubscribeGroup(context.Background(), &eventstreampb.SubscribeGroupRequest{
		Topic: "demo.orders", Group: group,
	})
	if err != nil {
		panic(err)
	}

	for {
		ev, err := stream.Recv()
		if err != nil {
			panic(err)
		}
		fmt.Printf("[recv] %s #%d: %q\n", ev.GetTopic(), ev.GetOffset(), string(ev.GetPayload()))

		// simulate processing
		time.Sleep(150 * time.Millisecond)

		// Per-message ACK (at-least-once)
		_, err = c.Ack(context.Background(), &eventstreampb.AckRequest{
			Topic: ev.GetTopic(), Group: group, Offset: ev.GetOffset(),
		})
		if err != nil {
			panic(err)
		}
		fmt.Printf("[ack ] #%d\n", ev.GetOffset())
	}
}
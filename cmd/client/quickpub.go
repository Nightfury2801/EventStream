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
	// Connect to server
	conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	client := eventstreampb.NewEventStreamClient(conn)

	for i := 1; i <= 10; i++ {
		msg := fmt.Sprintf("hello-%d", i)

		resp, err := client.Publish(context.Background(), &eventstreampb.PublishRequest{
			Topic:   "demo.orders",
			Payload: []byte(msg),
		})
		if err != nil {
			panic(err)
		}

		fmt.Println("Published offset:", resp.GetOffset())
		time.Sleep(300 * time.Millisecond)
	}
}

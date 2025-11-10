package main

import (
	"fmt"
	"log"
	"net"

	"eventstream/internal/api"
	"eventstream/internal/broker"
	"eventstream/internal/storage"
	"eventstream/eventstream/proto/eventstreampb"
	"google.golang.org/grpc"
)

func main() {
	dbPath := "eventstream.db"
	wal, err := storage.Open(dbPath)
	if err != nil {
		log.Fatalf("open wal: %v", err)
	}
	defer wal.Close()

	b := broker.New(wal)
	svc := api.NewServer(b)

	grpcServer := grpc.NewServer()
	eventstreampb.RegisterEventStreamServer(grpcServer, svc)

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	fmt.Println("EventStream gRPC listening on :50051")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
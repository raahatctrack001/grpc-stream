package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	stream_package "server_stream/proto/generated_code"
	"strings"
	"time"

	"google.golang.org/grpc"
)

type server struct {
	stream_package.UnimplementedMathServicesServer;
}

func ( s * server) AddInteger (context context.Context, req *stream_package.GetIntegers ) ( *stream_package.AddedIntergers, error ){
	return &stream_package.AddedIntergers{
		Result: req.First + req.Second,
	}, nil;
}

func (s *server) ServerStreamFibonacci (req *stream_package.GetN, stream stream_package.MathServices_ServerStreamFibonacciServer) error {
	var n int32 = int32(req.N);

	first, second := 0, 1;
	for i := range n {
		err := stream.Send(&stream_package.SendN{
			CurrentNumber: int32(first),
		})
		if err != nil {
			log.Fatal(err);
		}

		first, second = second, first+second;
		time.Sleep(time.Second);

		log.Println("iteration count", i)
	}
	return nil;
} 

func (s *server) ClientStreamGetSum(stream stream_package.MathServices_ClientStreamGetSumServer) error {
	var sum int32
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&stream_package.SendSum{Sum: sum})
		}
		if err != nil {
			return err
		}
		log.Println("number recieved", req.N);
		sum += req.N;		
	}
}

func (s *server) RealTimeChat(stream stream_package.MathServices_RealTimeChatServer) error {
	reader := bufio.NewReader(os.Stdin)

	for {
		// Receiving values/messages from stream
		req, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalln(err)
		}
		log.Println("Received Message:", req.GetMessage())

		// Read input from the terminal
		fmt.Print("Enter response: ")
		input, err := reader.ReadString('\n')
		if err != nil {
			return err
		}

		input = strings.TrimSpace(input)

		response := &stream_package.ChatMessage{
			Message: input,
		}
		// Sending data/messages/values through the stream
		err = stream.Send(response)
		if err != nil {
			return err
		}
	}
	fmt.Println("Returning control")
	return nil
}

func main() {
	fmt.Println("server is listening on port 50051");
	listen, err := net.Listen("tcp", ":50051");
	if err != nil {
		log.Fatal(err);
	}	

	
	log.Println("server is up and running on port 50051");
	grpcServer := grpc.NewServer();
	stream_package.RegisterMathServicesServer(grpcServer, &server{});
	grpcServer.Serve(listen);
}
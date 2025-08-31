package main

import (
	stream_package "client_stream/proto/generated_code"
	"context"
	"io"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func addTwoIntegers(client stream_package.MathServicesClient, context context.Context) {
	//to add two integers;
	request := &stream_package.GetIntegers{
		First: 100,
		Second: 530,
	}
	response, err := client.AddInteger(context, request);
	if err != nil {
		log.Fatal(err);
	}

	log.Println(response.Result)
}

func clientSideStreamGetSum(client stream_package.MathServicesClient, context context.Context){
	sumResponse, err := client.ClientStreamGetSum(context);
	if err != nil {
		log.Fatal(err);
	}
	
	for i := range 100 {
		err := sumResponse.Send(&stream_package.GetN{N: int32(i)});
		if err != nil {
			log.Fatal(err);
		}

	}

	res, err := sumResponse.CloseAndRecv()
	if err != nil {
		log.Fatalln("Error receiving response:", err)
	}
	log.Println("SUM:", res.Sum)
}

func serverStreamFibonacciFunction(client stream_package.MathServicesClient, context context.Context) {
	fibReq := stream_package.GetN{
		N: 100,
	}
	fibResponse, err := client.ServerStreamFibonacci(context, &fibReq);
	if err != nil {
		log.Fatal(err);
	}
	for {
		ans, err := fibResponse.Recv();
		if err == io.EOF{
			break;
		}
		if err != nil {
			log.Fatal(err);
		}	
		log.Println("fib resposne", ans.CurrentNumber)
	}
}

func bidirectionalStream(client stream_package.MathServicesClient, context context.Context) {
	// -------- BIDIRECTIONAL STREAMING STARTS
	chatStream, err := client.RealTimeChat(context)
	if err != nil {
		log.Fatalln("Error creating chat stream:", err)
	}

	waitc := make(chan struct{})
	// Send messages in a goroutine
	go func() {
		messages := []string{"Hello", "How are you?", "Goodbye"}
		for _, message := range messages {
			log.Println("Sending message:", message)
			err := chatStream.Send(&stream_package.ChatMessage{Message: message})
			if err != nil {
				log.Fatalln(err)
			}
			time.Sleep(time.Second)
		}
		chatStream.CloseSend()
	}()

	// Receive messages in goroutine
	go func() {
		for {
			res, err := chatStream.Recv()
			if err == io.EOF {
				log.Println("End of stream")
				break
			}
			if err != nil {
				log.Fatalln("Error receiving data from GenerateFibonacci func:", err)
			}
			log.Println("Received response: ", res.GetMessage())
		}
		close(waitc)
	}()
	<-waitc
}
func main() {
	connection, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()));
	if err != nil {
		log.Fatal(err);
	}
	defer connection.Close();

	client := stream_package.NewMathServicesClient(connection);

	context, cancel := context.WithTimeout(context.Background(), 100*time.Second);
	defer cancel();

	addTwoIntegers(client, context);
	// serverStreamFibonacciFunction(client, context);
	// clientSideStreamGetSum(client, context);

	
}
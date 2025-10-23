package main

import (
	proto "ChatApp/grpc"
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient("localhost:5069", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	println("Connected to chat server")

	client := proto.NewChatServiceClient(conn)
	stream, err := client.Chat(context.Background())
	if err != nil {
		log.Fatalf("Error opening stream: %v", err)
	}

	// Get username from user input
	fmt.Print("Enter your username: ")
	reader := bufio.NewReader(os.Stdin)
	username, _ := reader.ReadString('\n')
	username = strings.TrimSpace(username)

	// Logical Clock timestamp
	LCt := int64(0)

	// Goroutine for sending messages
	go func() {
		for {
			text, _ := reader.ReadString('\n')
			text = strings.TrimSpace(text)
			LCt = LCt + 1 // Increment Logical Clock
			msg := &proto.ChatMessage{
				Username:  username,
				Message:   text,
				Timestamp: LCt,
			}
			stream.Send(msg)
		}
	}()

	// Send initial message to register username
	text := ""
	LCt = LCt + 1
	msg := &proto.ChatMessage{
		Username:  username,
		Message:   text,
		Timestamp: LCt,
	}
	stream.Send(msg)

	// Main loop for recieving messages
	for {
		in, err := stream.Recv()
		if err != nil {
			log.Printf("Error receiving: %v", err)
			return
		}

		LCt = max(LCt, in.Timestamp) + 1 // Update Logical Clock

		// Handle server shutdown message
		if in.Message == "Server is shutting down" && in.Username == "Server" {
			fmt.Printf("L: %d - [Server]: Server is shutting down", LCt)
			return
		}

		// Print received message
		fmt.Printf("L: %d - [%s]: %s\n", in.Timestamp, in.Username, in.Message)
	}

}

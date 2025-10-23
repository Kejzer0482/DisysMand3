package main

import (
	proto "ChatApp/grpc"
	"bufio"
	"os"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"

	"google.golang.org/grpc"
)

type ChatServer struct {
	proto.UnimplementedChatServiceServer
	mutex   sync.Mutex
	clients map[string]proto.ChatService_ChatServer
	LCt     int64
}

// NewChatServer initializes a new ChatServer
func NewChatServer() *ChatServer {
	return &ChatServer{
		clients: make(map[string]proto.ChatService_ChatServer),
		LCt:     0,
	}
}

// Chat handles the bidirectional streaming RPC
func (s *ChatServer) Chat(stream proto.ChatService_ChatServer) error {
	var username string

	// Receive messages from the client
	for {
		msg, err := stream.Recv()

		// Handle disconnection
		if err != nil {
			s.removeClient(username)
			msg = &proto.ChatMessage{ // Makes a new msg as it is nil when user disconnects so we can announce it
				Username:  username,
				Message:   "disconnected",
				Timestamp: 0,
			}

			// Update Logical Clock
			s.mutex.Lock()
			s.LCt = s.LCt + 1
			msg.Timestamp = s.LCt
			s.mutex.Unlock()

			fmt.Printf("L: %d - [Server]: (Announcement) %s left the chat\n", s.LCt, username) // Print to server console
			s.announce(msg)
			return err
		}

		// Update Logical Clock
		s.mutex.Lock()
		s.LCt = max(s.LCt, msg.Timestamp) + 1
		msg.Timestamp = s.LCt
		s.mutex.Unlock()

		// Broadcast message to other clients if not empty
		if msg.Message != "" {
			s.broadcast(msg)
			fmt.Printf("L: %d - [Client %s]: (Message) %s\n", msg.Timestamp, msg.Username, msg.Message) // Print to server console
		}

		// Register username on first message
		if username == "" {
			username = strings.TrimSpace(msg.Username)
			s.addClient(username, stream)
			fmt.Printf("L: %d - [Server]: (Announcement) %s joined the chat\n", s.LCt, username) // Print to server console
			s.announce(msg)
		}
	}
}

// Add client to the list
func (s *ChatServer) addClient(username string, stream proto.ChatService_ChatServer) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.clients[username] = stream
}

// Remove client from the list
func (s *ChatServer) removeClient(username string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.clients, username)
}

// Broadcast message to all clients except the sender
func (s *ChatServer) broadcast(msg *proto.ChatMessage) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	for user, client := range s.clients {
		if user == msg.Username {
			continue
		}
		err := client.Send(msg)
		if err != nil {
			log.Printf("Error sending message to %s: %v", user, err)
		}
	}
}

// Announce user join/leave events
func (s *ChatServer) announce(msg *proto.ChatMessage) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if msg.Message == "" {
		msg.Message = fmt.Sprintf("%s joined the chat", msg.Username)
	} else {
		msg.Message = fmt.Sprintf("%s left the chat", msg.Username)
	}

	msg.Username = "Server"

	for user, client := range s.clients {
		if user == msg.Username {
			continue
		}
		err := client.Send(msg)
		if err != nil {
			log.Printf("Error sending message to %s: %v", user, err)
		}
	}
}

// Main function to start the server
func main() {
	lis, err := net.Listen("tcp", ":5069")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	server := grpc.NewServer()
	newChat := NewChatServer()
	proto.RegisterChatServiceServer(server, newChat)

	newChat.LCt = newChat.LCt + 1

	// Goroutine to listen for "exit" command from server console
	go func() {
		reader := bufio.NewReader(os.Stdin)
		for {
			text, _ := reader.ReadString('\n')
			text = strings.TrimSpace(text)
			if text == "exit" {

				//Disconnect all clients
				lastClock := newChat.LCt + 1
				newChat.mutex.Lock()
				for username, client := range newChat.clients {
					disconnectMsg := &proto.ChatMessage{
						Username:  "Server",
						Message:   "Server is shutting down",
						Timestamp: lastClock,
					}
					client.Send(disconnectMsg)
					delete(newChat.clients, username)
				}
				newChat.mutex.Unlock()

				// Shutdown server gracefully
				lastClock = lastClock + 1
				server.GracefulStop()
				fmt.Printf("L: %d - [Server]: (Announcement) Server stopped gracefully\n", lastClock)
				return
			}
		}
	}()

	fmt.Printf("L: %d - [Server] (Announcement) Chat server started on port 5069...\n", newChat.LCt)
	if err := server.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}

}

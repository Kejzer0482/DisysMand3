# Todo

## Message
A message must contain a string, timestamp and username. <br>
A broadcast of a message must contain message and timestamp (and username?) <br>

## Client
3 clients (independent) <br>
Must be able to join and leave the server at any time <br>
A valid message is a UTF-8 encoded string with a maximum length of 128 characters <br>

## Server
1 server

#### logs:
- Server startup and shutdown
- Client connection and disconnection
- Broadcast of join/leave message
- Message delivery events

Log messages must include:
- Timestamp
- Component Name (Server/Client)
- Event Type
- Relevant Identifier (e.g. Client ID)


## Extra Requirements
- Must be made in Go <br>
- Must be made using gRPC <br>
- Must include a .proto with message definitions <br>
- The Go log standard library must be used for structured logging of events <br>
- Concurrency (local to the server or the clients) must be handled using Go routines and channels for synchronised communication between components <br>
# MULTI-CLIENT CHAT SYSTEM

This project implements a multi-client chat system using Python TCP sockets and multithreading. Multiple clients can connect to one server, see who is online, and send messages to each other through the server.

## FEATURES

- Supports multiple client connections at the same time.
- Gives each client a unique ID to use in the chat.
- Forwards private messages between connected clients.
- Shows an updated list of online clients.
- Detects inactive clients using periodic Alive messages.
- Notifies a sender when the intended recipient is offline.
- Uses a lock to protect the server's shared client list.

## REQUIREMENTS

- Python 3
- No third-party packages

HOW TO RUN THE APPLICATION

Start the server first. Open a terminal in the project directory and run:

    python chatserver.py

The server listens on port 5000 by default.

Open a separate terminal for each client. Connect each client using the server's IP address:

    python chatclient.py <server-ip>

To use a different port, provide it as a second argument:

    python chatclient.py <server-ip> <port>

For example, to connect to a server running on the same computer:

    python chatclient.py localhost

On Windows, use "py" instead of "python" if that is the command configured for Python.

When prompted, enter a client ID. Each ID must be unique among currently connected clients and no longer than 8 bytes.

## CLIENT COMMANDS

@List
Displays the clients currently connected to the server.

@Quit
Disconnects the client from the server.

(clientid) message
Sends a message to the specified client ID.

Example:

    (Ali) Hello!

Messages can contain up to 256 bytes.

## MESSAGE FORMAT

Messages are Python dictionaries containing three fields:

destination — The ID of the intended recipient, or the server ID for server commands.
source — The ID of the client sending the message.
payload — The message content or command.

The client and server serialize these dictionaries with Python pickle and send them over TCP using a four-byte message-length header.

## PROJECT FILES

chatserver.py — Server that accepts clients and forwards messages.
chatclient.py — Client program for connecting and chatting.

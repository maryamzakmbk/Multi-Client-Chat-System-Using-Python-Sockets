
# COE 427 - Mini Project 1
# Maryam Al Mobarak 202267760

import socket
import threading
import pickle
import struct
import sys
import time

SERVER_ID = "-SERVER-"
MAX_PAYLOAD = 256
running = threading.Event()
running.set()
send_lock = threading.Lock()


# Serialize and send messages
def send_object(sock, obj):
    data = pickle.dumps(obj)
    with send_lock:
        sock.sendall(struct.pack("!I", len(data)) + data)


def recv_exact(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


# Receive and deserialize messages
def recv_object(sock):
    header = recv_exact(sock, 4)
    if header is None:
        return None
    size = struct.unpack("!I", header)[0]
    data = recv_exact(sock, size)
    if data is None:
        return None
    return pickle.loads(data)


def make_message(destination, source, payload):
    return {"destination": destination, "source": source, "payload": payload}


# Receive messages and display online clients
def receiver(sock, client_id):
    try:
        while running.is_set():
            message = recv_object(sock)
            if message is None:
                break
            source = message.get("source")
            payload = message.get("payload")
            if isinstance(payload, dict) and payload.get("type") == "CLIENT_LIST":
                print("\nOnline clients:", ", ".join(payload.get("clients", [])) or "(none)")
            elif source == SERVER_ID:
                print(f"\n[SERVER] {payload}")
            else:
                print(f"\n[{source}] {payload}")
            print("> ", end="", flush=True)
    except (OSError, EOFError, pickle.PickleError, struct.error):
        pass
    finally:
        running.clear()
        print("\nDisconnected from server.")


# Send periodic Alive messages to the server
def alive_sender(sock, client_id, interval):
    while running.wait(interval):
        if not running.is_set():
            break
        try:
            send_object(sock, make_message(SERVER_ID, client_id, f"Alive {client_id}"))
        except OSError:
            running.clear()
            break


# Connect to server and handle user commands
def main():
    if len(sys.argv) not in (2, 3):
        print("Usage: python chatclient.py <server-ip> [port]")
        return

    host = sys.argv[1]
    port = int(sys.argv[2]) if len(sys.argv) == 3 else 5000
    client_id = input("Client ID (max 8 bytes): ").strip()
    if not client_id or len(client_id.encode()) > 8:
        print("Client ID must be 1-8 bytes.")
        return

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((host, port))
        send_object(sock, make_message(SERVER_ID, client_id, f"Connect {client_id}"))
        reply = recv_object(sock)
        if reply is None:
            print("Server closed the connection.")
            return
        payload = reply.get("payload")
        if not isinstance(payload, dict) or payload.get("type") != "CONNECTED":
            print(payload)
            return
        interval = int(payload["alive_interval"])
        print(f"Connected. Alive interval = {interval} seconds.")
        print("Commands: @List, @Quit, or (clientid) message")

        # Start threads for receiving messages and sending Alive
        threading.Thread(target=receiver, args=(sock, client_id), daemon=True).start()
        threading.Thread(target=alive_sender, args=(sock, client_id, interval), daemon=True).start()

        while running.is_set():
            try:
                text = input("> ").strip()
            except (EOFError, KeyboardInterrupt):
                text = "@Quit"

            if text == "@Quit":
                try:
                    send_object(sock, make_message(SERVER_ID, client_id, f"Quit {client_id}"))
                except OSError:
                    pass
                running.clear()
                break
            elif text == "@List":
                send_object(sock, make_message(SERVER_ID, client_id, "List"))
            elif text.startswith("(") and ")" in text:
                end = text.find(")")
                destination = text[1:end].strip()
                body = text[end + 1:].strip()
                if not destination or not body:
                    print("Format: (clientid) message")
                elif len(destination.encode()) > 8:
                    print("Destination client ID cannot exceed 8 bytes.")
                elif len(body.encode()) > MAX_PAYLOAD:
                    print(f"Message payload cannot exceed {MAX_PAYLOAD} bytes.")
                else:
                    send_object(sock, make_message(destination, client_id, body))
            elif text:
                print("Invalid command. Use @List, @Quit, or (clientid) message")
    except (ConnectionRefusedError, OSError) as exc:
        print(f"Connection error: {exc}")
    finally:
        running.clear()
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()
        time.sleep(0.1)


if __name__ == "__main__":
    main()


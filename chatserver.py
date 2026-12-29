
# COE 427 - Mini Project 1
# Maryam Al Mobarak 202267760

import socket
import threading
import pickle
import struct
import time

HOST = "0.0.0.0"
PORT = 5000
ALIVE_INTERVAL = 10
CLIENT_TIMEOUT = ALIVE_INTERVAL * 3
SERVER_ID = "-SERVER-"

# Store online clients and protect shared data using a lock
clients = {}  # client_id -> {socket, address, last_alive}
clients_lock = threading.Lock()


# Serialize and send messages
def send_object(sock, obj):
    data = pickle.dumps(obj)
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
    payload = recv_exact(sock, size)
    if payload is None:
        return None
    return pickle.loads(payload)


def make_message(destination, source, payload):
    return {"destination": destination, "source": source, "payload": payload}


def online_ids():
    with clients_lock:
        return list(clients.keys())


def safe_send(client_id, message):
    with clients_lock:
        info = clients.get(client_id)
        sock = info["socket"] if info else None
    if sock is None:
        return False
    try:
        send_object(sock, message)
        return True
    except OSError:
        return False


# Send updated client list to all connected clients
def broadcast_client_list():
    ids = online_ids()
    message = make_message("ALL", SERVER_ID, {"type": "CLIENT_LIST", "clients": ids})
    for client_id in ids:
        safe_send(client_id, message)


# Remove disconnected clients from the online list
def remove_client(client_id):
    sock = None
    changed = False
    with clients_lock:
        info = clients.pop(client_id, None)
        if info:
            sock = info["socket"]
            changed = True
    if sock:
        try:
            sock.close()
        except OSError:
            pass
    if changed:
        print(f"[-] {client_id} removed")
        broadcast_client_list()


# Register new clients with unique IDs
def register_client(client_id, sock, address):
    with clients_lock:
        if client_id in clients:
            return False
        clients[client_id] = {
            "socket": sock,
            "address": address,
            "last_alive": time.time(),
        }
    return True


# Handle client connections and forward messages
def handle_client(sock, address):
    client_id = None
    try:
        first = recv_object(sock)
        if not isinstance(first, dict) or first.get("destination") != SERVER_ID:
            return

        payload = first.get("payload", "")
        if not isinstance(payload, str) or not payload.startswith("Connect "):
            return

        client_id = payload.split(" ", 1)[1].strip()
        if not client_id or len(client_id.encode()) > 8:
            send_object(sock, make_message("UNKNOWN", SERVER_ID, "ERROR: client id must be 1-8 bytes"))
            return

        if not register_client(client_id, sock, address):
            send_object(sock, make_message(client_id, SERVER_ID, "ERROR: client id already online"))
            return

        send_object(sock, make_message(client_id, SERVER_ID,
                    {"type": "CONNECTED", "alive_interval": ALIVE_INTERVAL}))
        print(f"[+] {client_id} connected from {address}")
        broadcast_client_list()

        while True:
            message = recv_object(sock)
            if message is None:
                break
            if not isinstance(message, dict):
                continue

            destination = message.get("destination")
            source = message.get("source")
            payload = message.get("payload")
            if source != client_id:
                continue

            if destination == SERVER_ID:
                if payload == f"Alive {client_id}":
                    with clients_lock:
                        if client_id in clients:
                            clients[client_id]["last_alive"] = time.time()
                elif payload == "List":
                    safe_send(client_id, make_message(client_id, SERVER_ID,
                              {"type": "CLIENT_LIST", "clients": online_ids()}))
                elif payload == f"Quit {client_id}":
                    break
                else:
                    safe_send(client_id, make_message(client_id, SERVER_ID,
                              "ERROR: unknown server command"))
            else:
                # Forward messages or notify sender if recipient is offline
                if not safe_send(destination, message):
                    safe_send(client_id, make_message(client_id, SERVER_ID,
                              f"Client {destination} is not online"))
    except (OSError, EOFError, pickle.PickleError, struct.error) as exc:
        print(f"[!] Connection error for {client_id or address}: {exc}")
    finally:
        if client_id:
            remove_client(client_id)
        else:
            try:
                sock.close()
            except OSError:
                pass


# Detect and remove clients that stop sending Alive messages
def retire_inactive_clients():
    while True:
        time.sleep(ALIVE_INTERVAL)
        now = time.time()
        expired = []
        with clients_lock:
            for client_id, info in clients.items():
                if now - info["last_alive"] > CLIENT_TIMEOUT:
                    expired.append(client_id)
        for client_id in expired:
            print(f"[timeout] Retiring {client_id}")
            remove_client(client_id)


# Start the server and create a separate thread for each client
def main():
    threading.Thread(target=retire_inactive_clients, daemon=True).start()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, PORT))
        server.listen()
        print(f"Chat server listening on port {PORT}")
        while True:
            sock, address = server.accept()
            threading.Thread(target=handle_client, args=(sock, address), daemon=True).start()


if __name__ == "__main__":
    main()

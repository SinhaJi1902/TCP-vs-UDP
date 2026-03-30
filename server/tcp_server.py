"""
TCP Server - Reliable, connection-oriented
Run: python tcp_server.py
"""
import socket
import threading
import json
import time
import logging

logging.basicConfig(level=logging.INFO, format='[TCP-SERVER] %(asctime)s - %(message)s')

HOST = '127.0.0.1'
PORT = 9001
clients = {}
lock = threading.Lock()


def handle_client(conn, addr):
    client_id = f"{addr[0]}:{addr[1]}"
    with lock:
        clients[client_id] = conn
    logging.info(f"New connection from {client_id}. Total clients: {len(clients)}")

    try:
        while True:
            # TCP guarantees full message arrival (length-prefixed framing)
            raw_len = recvall(conn, 4)
            if not raw_len:
                break
            msg_len = int.from_bytes(raw_len, 'big')
            data = recvall(conn, msg_len)
            if not data:
                break

            msg = json.loads(data.decode())
            logging.info(f"Received from {client_id}: {msg}")

            # Simulate processing delay
            time.sleep(0.05)

            response = {
                "status": "ok",
                "protocol": "TCP",
                "echo": msg.get("payload"),
                "seq": msg.get("seq"),
                "server_time": time.time(),
                "note": "Delivered reliably via TCP"
            }
            send_msg(conn, response)
            logging.info(f"Sent ACK to {client_id} for seq={msg.get('seq')}")

    except (ConnectionResetError, BrokenPipeError):
        logging.info(f"Client {client_id} disconnected abruptly")
    except Exception as e:
        logging.error(f"Error with {client_id}: {e}")
    finally:
        with lock:
            clients.pop(client_id, None)
        conn.close()
        logging.info(f"Connection closed: {client_id}. Total clients: {len(clients)}")


def recvall(conn, n):
    """Receive exactly n bytes (TCP reliability guarantee helper)."""
    data = b''
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def send_msg(conn, obj):
    """Length-prefix framing: 4-byte length header + JSON body."""
    body = json.dumps(obj).encode()
    header = len(body).to_bytes(4, 'big')
    conn.sendall(header + body)


def main():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(10)
    logging.info(f"TCP Server listening on {HOST}:{PORT}")
    logging.info("Waiting for connections... (press Ctrl+C to stop)")

    try:
        while True:
            conn, addr = server.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            t.start()
    except KeyboardInterrupt:
        logging.info("TCP Server shutting down.")
    finally:
        server.close()


if __name__ == '__main__':
    main()

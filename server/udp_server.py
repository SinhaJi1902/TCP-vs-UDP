"""
UDP Server - Fast, connectionless, best-effort delivery
Run: python udp_server.py
"""
import socket
import json
import time
import logging
import random

logging.basicConfig(level=logging.INFO, format='[UDP-SERVER] %(asctime)s - %(message)s')

HOST = '127.0.0.1'
PORT = 9002
# Simulate server-side packet drop (additional to network loss)
SERVER_DROP_RATE = 0.05  # 5% server drops


def main():
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind((HOST, PORT))
    logging.info(f"UDP Server listening on {HOST}:{PORT}")
    logging.info("No handshake needed - ready to receive datagrams immediately")
    logging.info("(press Ctrl+C to stop)")

    stats = {"received": 0, "dropped": 0, "replied": 0}

    try:
        while True:
            # UDP: datagrams arrive independently, no connection state
            data, addr = server.recvfrom(65535)
            stats["received"] += 1

            try:
                msg = json.loads(data.decode())
            except json.JSONDecodeError:
                logging.warning(f"Malformed datagram from {addr}")
                continue

            # Simulate occasional server-side overload drops
            if random.random() < SERVER_DROP_RATE:
                stats["dropped"] += 1
                logging.info(f"[DROPPED by server] seq={msg.get('seq')} from {addr} (overload simulation)")
                continue

            logging.info(f"Received datagram from {addr}: seq={msg.get('seq')}, payload='{msg.get('payload')}'")

            # No ACK in pure UDP - server sends response but doesn't know if client got it
            response = {
                "status": "ok",
                "protocol": "UDP",
                "echo": msg.get("payload"),
                "seq": msg.get("seq"),
                "server_time": time.time(),
                "note": "Best-effort via UDP — no guarantee this reaches you"
            }

            server.sendto(json.dumps(response).encode(), addr)
            stats["replied"] += 1
            logging.info(f"Sent response to {addr} for seq={msg.get('seq')} | Stats: {stats}")

    except KeyboardInterrupt:
        logging.info(f"UDP Server shutting down. Final stats: {stats}")
    finally:
        server.close()


if __name__ == '__main__':
    main()

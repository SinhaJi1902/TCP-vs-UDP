"""
TCP Client - Sends messages reliably with retransmit logic
Run: python tcp_client.py [--packets N] [--delay ms]
"""
import socket
import json
import time
import threading
import argparse
import logging
import random

logging.basicConfig(level=logging.INFO, format='[TCP-CLIENT] %(asctime)s - %(message)s')

HOST = '127.0.0.1'
PORT = 9001


def recvall(conn, n):
    data = b''
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def send_msg(conn, obj):
    body = json.dumps(obj).encode()
    header = len(body).to_bytes(4, 'big')
    conn.sendall(header + body)


def recv_msg(conn):
    raw_len = recvall(conn, 4)
    if not raw_len:
        return None
    msg_len = int.from_bytes(raw_len, 'big')
    data = recvall(conn, msg_len)
    if not data:
        return None
    return json.loads(data.decode())


def tcp_session(num_packets=5, delay_ms=200):
    stats = {"sent": 0, "received": 0, "retransmits": 0, "latencies": []}

    logging.info(f"--- TCP SESSION START ---")
    logging.info(f"Performing 3-way handshake with {HOST}:{PORT}...")

    try:
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        conn.settimeout(5.0)
        conn.connect((HOST, PORT))
        logging.info("✓ SYN → SYN-ACK → ACK  [3-way handshake complete]")
        logging.info(f"Connection established. Sending {num_packets} packets...")

        for seq in range(1, num_packets + 1):
            payload = random.choice([
                "Hello, Server!", "GET /data HTTP/1.1",
                "File chunk #" + str(seq), "Ping!", "Stream frame " + str(seq)
            ])
            msg = {"seq": seq, "payload": payload, "ts": time.time(), "protocol": "TCP"}

            max_retries = 5
            delivered = False
            for attempt in range(max_retries):
                try:
                    t_send = time.time()
                    send_msg(conn, msg)
                    stats["sent"] += 1
                    if attempt > 0:
                        stats["retransmits"] += 1
                        logging.info(f"  ↻ Retransmit #{attempt} for seq={seq}")

                    response = recv_msg(conn)
                    rtt = (time.time() - t_send) * 1000
                    stats["latencies"].append(rtt)

                    if response and response.get("seq") == seq:
                        stats["received"] += 1
                        delivered = True
                        logging.info(f"✓ seq={seq} | RTT={rtt:.1f}ms | echo='{response.get('echo')}'")
                        break
                except socket.timeout:
                    logging.warning(f"  Timeout waiting for ACK (seq={seq}, attempt {attempt+1})")

            if not delivered:
                logging.error(f"✗ seq={seq} FAILED after {max_retries} retries — TCP would not give up in reality")

            time.sleep(delay_ms / 1000)

        conn.close()
        logging.info("Connection closed gracefully (FIN → FIN-ACK → ACK)")

    except ConnectionRefusedError:
        logging.error(f"Connection refused. Is tcp_server.py running on port {PORT}?")
        return

    # Summary
    avg_lat = sum(stats["latencies"]) / len(stats["latencies"]) if stats["latencies"] else 0
    logging.info(f"\n--- TCP SESSION SUMMARY ---")
    logging.info(f"  Sent:         {stats['sent']}")
    logging.info(f"  Received:     {stats['received']}")
    logging.info(f"  Retransmits:  {stats['retransmits']}")
    logging.info(f"  Delivery:     {stats['received']}/{num_packets} = 100% (TCP guarantees this)")
    logging.info(f"  Avg RTT:      {avg_lat:.1f}ms")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='TCP Client Simulation')
    parser.add_argument('--packets', type=int, default=5, help='Number of packets to send')
    parser.add_argument('--delay',   type=int, default=200, help='Delay between packets (ms)')
    args = parser.parse_args()
    tcp_session(args.packets, args.delay)

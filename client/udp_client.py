"""
UDP Client - Sends datagrams fast with no handshake, accepts packet loss
Run: python udp_client.py [--packets N] [--loss PERCENT] [--delay ms]
"""
import socket
import json
import time
import argparse
import logging
import random

logging.basicConfig(level=logging.INFO, format='[UDP-CLIENT] %(asctime)s - %(message)s')

HOST = '127.0.0.1'
PORT = 9002
RECV_TIMEOUT = 0.5   # UDP doesn't wait long — if no reply, move on


def udp_session(num_packets=10, loss_percent=20, delay_ms=100):
    stats = {"sent": 0, "received": 0, "lost": 0, "latencies": []}

    logging.info(f"--- UDP SESSION START ---")
    logging.info(f"No handshake — UDP is connectionless. Firing datagrams immediately.")
    logging.info(f"Simulated network loss: {loss_percent}%")

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(RECV_TIMEOUT)

    for seq in range(1, num_packets + 1):
        payload = random.choice([
            "DNS query", "VoIP frame", "Game state update",
            "Video chunk", "Sensor reading " + str(seq)
        ])
        msg = {"seq": seq, "payload": payload, "ts": time.time(), "protocol": "UDP"}
        data = json.dumps(msg).encode()

        # Simulate network packet loss (client-side drop before sending)
        if random.random() < loss_percent / 100:
            stats["lost"] += 1
            logging.info(f"✗ seq={seq} LOST in network (simulated {loss_percent}% loss) — no retransmit!")
            time.sleep(delay_ms / 1000)
            continue

        t_send = time.time()
        sock.sendto(data, (HOST, PORT))
        stats["sent"] += 1
        logging.info(f"→ Sent seq={seq} | '{payload}'")

        # Try to receive response (but don't rely on it)
        try:
            resp_data, _ = sock.recvfrom(65535)
            rtt = (time.time() - t_send) * 1000
            stats["latencies"].append(rtt)
            resp = json.loads(resp_data.decode())
            stats["received"] += 1
            logging.info(f"← Got response seq={resp.get('seq')} | RTT={rtt:.1f}ms")
        except socket.timeout:
            logging.info(f"  (no response for seq={seq} — UDP doesn't care, moving on)")

        time.sleep(delay_ms / 1000)

    sock.close()

    # Summary
    avg_lat = sum(stats["latencies"]) / len(stats["latencies"]) if stats["latencies"] else 0
    delivery_pct = (stats["received"] / num_packets * 100) if num_packets > 0 else 0

    logging.info(f"\n--- UDP SESSION SUMMARY ---")
    logging.info(f"  Total packets:  {num_packets}")
    logging.info(f"  Sent (reached network): {stats['sent']}")
    logging.info(f"  Received responses: {stats['received']}")
    logging.info(f"  Lost in network:    {stats['lost']}")
    logging.info(f"  Delivery rate:  {delivery_pct:.1f}%  (NOT guaranteed by UDP)")
    logging.info(f"  Avg RTT:        {avg_lat:.1f}ms  (faster than TCP, no retransmit overhead)")
    logging.info(f"  No retransmits — lost packets are gone forever")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='UDP Client Simulation')
    parser.add_argument('--packets', type=int,   default=10,  help='Number of packets')
    parser.add_argument('--loss',    type=int,   default=20,  help='Simulated loss percent')
    parser.add_argument('--delay',   type=int,   default=100, help='Delay between packets (ms)')
    args = parser.parse_args()
    udp_session(args.packets, args.loss, args.delay)

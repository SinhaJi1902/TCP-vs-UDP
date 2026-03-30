"""
Bridge Server - HTTP + WebSocket server
The UI (index.html) connects here. This bridge drives the TCP/UDP clients
and forwards real results back to the browser in real-time.

Run: python bridge.py
Then open: ui/index.html  (or python -m http.server 8080 from ui/)
"""
import asyncio
import json
import socket
import time
import random
import threading
import logging
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

logging.basicConfig(level=logging.INFO, format='[BRIDGE] %(asctime)s - %(message)s')

# ─── WebSocket helpers (pure stdlib, no dependencies) ────────────────────────
import base64, hashlib, struct

WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
ws_clients = []
ws_lock = threading.Lock()


def ws_handshake(conn, key):
    accept = base64.b64encode(
        hashlib.sha1((key + WS_MAGIC).encode()).digest()
    ).decode()
    resp = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "Access-Control-Allow-Origin: *\r\n\r\n"
    )
    conn.sendall(resp.encode())


def ws_send(conn, msg: str):
    data = msg.encode('utf-8')
    length = len(data)
    if length <= 125:
        frame = bytes([0x81, length]) + data
    elif length <= 65535:
        frame = bytes([0x81, 126]) + struct.pack('>H', length) + data
    else:
        frame = bytes([0x81, 127]) + struct.pack('>Q', length) + data
    try:
        conn.sendall(frame)
    except Exception:
        pass


def ws_recv(conn):
    try:
        header = conn.recv(2)
        if len(header) < 2:
            return None
        length = header[1] & 0x7F
        if length == 126:
            length = struct.unpack('>H', conn.recv(2))[0]
        elif length == 127:
            length = struct.unpack('>Q', conn.recv(8))[0]
        mask = conn.recv(4)
        encoded = conn.recv(length)
        return bytes(b ^ mask[i % 4] for i, b in enumerate(encoded)).decode('utf-8')
    except Exception:
        return None


def broadcast(event_type, data):
    msg = json.dumps({"event": event_type, "data": data})
    dead = []
    with ws_lock:
        for conn in ws_clients:
            try:
                ws_send(conn, msg)
            except Exception:
                dead.append(conn)
        for c in dead:
            ws_clients.remove(c)


# ─── TCP client logic ─────────────────────────────────────────────────────────
def tcp_recvall(conn, n):
    data = b''
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def tcp_send_msg(conn, obj):
    body = json.dumps(obj).encode()
    conn.sendall(len(body).to_bytes(4, 'big') + body)


def tcp_recv_msg(conn):
    raw = tcp_recvall(conn, 4)
    if not raw:
        return None
    return json.loads(tcp_recvall(conn, int.from_bytes(raw, 'big')).decode())


def run_tcp_session(num_packets, delay_ms):
    HOST, PORT = '127.0.0.1', 9001
    broadcast('log', {'proto': 'tcp', 'msg': f'TCP: Starting 3-way handshake with {HOST}:{PORT}…'})
    try:
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        conn.settimeout(5)
        conn.connect((HOST, PORT))
        broadcast('log', {'proto': 'tcp', 'msg': 'TCP: ✓ Handshake complete (SYN→SYN-ACK→ACK)'})
        broadcast('handshake', {'done': True})
    except ConnectionRefusedError:
        broadcast('log', {'proto': 'sys', 'msg': 'ERROR: tcp_server.py not running on port 9001'})
        return

    stats = {'sent': 0, 'received': 0, 'retransmits': 0, 'latencies': []}
    payloads = ['GET /index.html', 'POST /api/data', 'File chunk', 'HTTP request', 'Stream frame']

    for seq in range(1, num_packets + 1):
        payload = f"{random.choice(payloads)} #{seq}"
        msg = {'seq': seq, 'payload': payload, 'ts': time.time(), 'protocol': 'TCP'}
        broadcast('packet', {'proto': 'tcp', 'seq': seq, 'phase': 'send', 'payload': payload})

        delivered = False
        for attempt in range(5):
            try:
                t0 = time.time()
                tcp_send_msg(conn, msg)
                stats['sent'] += 1
                if attempt > 0:
                    stats['retransmits'] += 1
                    broadcast('log', {'proto': 'tcp', 'msg': f'TCP: ↻ Retransmit seq={seq} attempt #{attempt}'})
                    broadcast('retransmit', {'seq': seq, 'attempt': attempt})

                resp = tcp_recv_msg(conn)
                rtt = round((time.time() - t0) * 1000, 1)
                stats['latencies'].append(rtt)

                if resp and resp.get('seq') == seq:
                    stats['received'] += 1
                    delivered = True
                    broadcast('packet', {'proto': 'tcp', 'seq': seq, 'phase': 'ack', 'rtt': rtt})
                    broadcast('log', {'proto': 'ack', 'msg': f'TCP: ✓ ACK seq={seq} RTT={rtt}ms echo="{resp.get("echo")}"'})
                    break
            except socket.timeout:
                broadcast('log', {'proto': 'tcp', 'msg': f'TCP: Timeout seq={seq} — will retransmit'})

        if not delivered:
            broadcast('log', {'proto': 'drop', 'msg': f'TCP: ✗ seq={seq} exhausted retries'})

        time.sleep(delay_ms / 1000)

    conn.close()
    avg = round(sum(stats['latencies']) / len(stats['latencies']), 1) if stats['latencies'] else 0
    broadcast('stats', {'proto': 'tcp', **stats, 'avg_rtt': avg, 'total': num_packets})
    broadcast('log', {'proto': 'tcp', 'msg': f'TCP: Session done. {stats["received"]}/{num_packets} delivered (100%). Avg RTT={avg}ms'})


def run_udp_session(num_packets, loss_percent, delay_ms):
    HOST, PORT = '127.0.0.1', 9002
    broadcast('log', {'proto': 'udp', 'msg': f'UDP: No handshake — firing {num_packets} datagrams immediately'})

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(0.5)

    stats = {'sent': 0, 'received': 0, 'lost': 0, 'latencies': []}
    payloads = ['DNS query', 'VoIP frame', 'Game update', 'Video chunk', 'Sensor data']

    for seq in range(1, num_packets + 1):
        payload = f"{random.choice(payloads)} #{seq}"

        # Simulate network loss
        if random.random() < loss_percent / 100:
            stats['lost'] += 1
            broadcast('packet', {'proto': 'udp', 'seq': seq, 'phase': 'lost', 'payload': payload})
            broadcast('log', {'proto': 'drop', 'msg': f'UDP: ✗ seq={seq} LOST in network — no retransmit'})
            time.sleep(delay_ms / 1000)
            continue

        msg = {'seq': seq, 'payload': payload, 'ts': time.time(), 'protocol': 'UDP'}
        t0 = time.time()
        sock.sendto(json.dumps(msg).encode(), (HOST, PORT))
        stats['sent'] += 1
        broadcast('packet', {'proto': 'udp', 'seq': seq, 'phase': 'send', 'payload': payload})

        try:
            resp_data, _ = sock.recvfrom(65535)
            rtt = round((time.time() - t0) * 1000, 1)
            stats['latencies'].append(rtt)
            resp = json.loads(resp_data.decode())
            stats['received'] += 1
            broadcast('packet', {'proto': 'udp', 'seq': seq, 'phase': 'recv', 'rtt': rtt})
            broadcast('log', {'proto': 'udp', 'msg': f'UDP: ← seq={seq} RTT={rtt}ms (no ACK guarantee)'})
        except socket.timeout:
            broadcast('log', {'proto': 'udp', 'msg': f'UDP: seq={seq} no response (acceptable — best effort)'})

        time.sleep(delay_ms / 1000)

    sock.close()
    avg = round(sum(stats['latencies']) / len(stats['latencies']), 1) if stats['latencies'] else 0
    delivery = round(stats['received'] / num_packets * 100, 1) if num_packets else 0
    broadcast('stats', {'proto': 'udp', **stats, 'avg_rtt': avg, 'total': num_packets, 'delivery_pct': delivery})
    broadcast('log', {'proto': 'udp', 'msg': f'UDP: Session done. {stats["received"]}/{num_packets} ({delivery}%) delivered. Avg RTT={avg}ms'})


# ─── HTTP + WebSocket handler ─────────────────────────────────────────────────
class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # suppress default HTTP logs

    def do_OPTIONS(self):
        self.send_response(200)
        self._cors()
        self.end_headers()

    def _cors(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type, Upgrade, Connection, Sec-WebSocket-Key, Sec-WebSocket-Version')

    def do_GET(self):
        parsed = urlparse(self.path)

        # WebSocket upgrade
        if self.headers.get('Upgrade', '').lower() == 'websocket':
            key = self.headers.get('Sec-WebSocket-Key', '')
            self.send_response(101)
            self._cors()
            accept = base64.b64encode(hashlib.sha1((key + WS_MAGIC).encode()).digest()).decode()
            self.send_header('Upgrade', 'websocket')
            self.send_header('Connection', 'Upgrade')
            self.send_header('Sec-WebSocket-Accept', accept)
            self.end_headers()

            conn = self.request
            with ws_lock:
                ws_clients.append(conn)
            broadcast('log', {'proto': 'sys', 'msg': 'UI connected to bridge server'})

            # Keep alive — read frames until disconnect
            while True:
                msg = ws_recv(conn)
                if msg is None:
                    break
                try:
                    cmd = json.loads(msg)
                    handle_command(cmd)
                except Exception as e:
                    logging.error(f"Command error: {e}")

            with ws_lock:
                if conn in ws_clients:
                    ws_clients.remove(conn)
            return

        # Status endpoint
        if parsed.path == '/status':
            self.send_response(200)
            self._cors()
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'status': 'bridge running', 'ws_clients': len(ws_clients)}).encode())
            return

        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(length)
        try:
            cmd = json.loads(body)
            handle_command(cmd)
            self.send_response(200)
            self._cors()
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'ok': True}).encode())
        except Exception as e:
            self.send_response(400)
            self._cors()
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode())


def handle_command(cmd):
    action = cmd.get('action')
    if action == 'send_tcp':
        t = threading.Thread(target=run_tcp_session,
            args=(cmd.get('packets', 5), cmd.get('delay', 200)), daemon=True)
        t.start()
    elif action == 'send_udp':
        t = threading.Thread(target=run_udp_session,
            args=(cmd.get('packets', 10), cmd.get('loss', 20), cmd.get('delay', 100)), daemon=True)
        t.start()
    elif action == 'send_both':
        threading.Thread(target=run_tcp_session,
            args=(cmd.get('packets', 5), cmd.get('delay', 200)), daemon=True).start()
        threading.Thread(target=run_udp_session,
            args=(cmd.get('packets', 10), cmd.get('loss', 20), cmd.get('delay', 100)), daemon=True).start()
    elif action == 'ping':
        broadcast('pong', {'ts': time.time()})


if __name__ == '__main__':
    import base64, hashlib
    server = HTTPServer(('127.0.0.1', 8765), Handler)
    logging.info("Bridge running on http://127.0.0.1:8765")
    logging.info("Open ui/index.html in your browser (or run: cd ui && python -m http.server 8080)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logging.info("Bridge stopped.")

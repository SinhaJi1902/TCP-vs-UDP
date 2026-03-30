# TCP vs UDP — Live Simulation Project

A working Client + Server + UI project that simulates and visualises
the key differences between TCP and UDP in real time.

## Project Structure

```
tcp_udp_sim/
├── server/
│   ├── tcp_server.py     — TCP server  (reliable, connection-oriented, port 9001)
│   └── udp_server.py     — UDP server  (connectionless, best-effort, port 9002)
├── client/
│   ├── tcp_client.py     — TCP client  (with retransmit logic, 3-way handshake)
│   └── udp_client.py     — UDP client  (fire-and-forget, accepts packet loss)
├── bridge.py             — HTTP + WebSocket bridge (connects UI to servers)
├── ui/
│   └── index.html        — Browser UI  (live packet animation + stats)
└── README.md
```

## Quick Start (4 terminals)

### Terminal 1 — TCP Server
```bash
cd server
python tcp_server.py
```

### Terminal 2 — UDP Server
```bash
cd server
python udp_server.py
```

### Terminal 3 — Bridge (connects UI to servers)
```bash
python bridge.py
```

### Terminal 4 — Serve the UI
```bash
cd ui
python -m http.server 8080
```
Then open: **http://localhost:8080/index.html**

---

## Run clients standalone (no UI needed)

```bash
# TCP client — 10 packets, 200ms delay
python client/tcp_client.py --packets 10 --delay 200

# UDP client — 15 packets, 30% packet loss, 100ms delay
python client/udp_client.py --packets 15 --loss 30 --delay 100
```

---

## What Each Part Demonstrates

### TCP Server (`tcp_server.py`)
- Accepts connections via 3-way handshake (SYN → SYN-ACK → ACK)
- Handles multiple clients with threads
- Uses length-prefix framing to guarantee full message delivery
- Sends ACK response for every packet

### UDP Server (`udp_server.py`)
- No handshake — receives datagrams from any source immediately
- Simulates server-side overload drops (5%)
- Stateless — no per-client connection tracking

### TCP Client (`tcp_client.py`)
- Performs 3-way handshake before sending
- Retransmits on timeout (up to 5 attempts)
- Tracks RTT per packet
- Closes connection gracefully (FIN → FIN-ACK → ACK)

### UDP Client (`udp_client.py`)
- No handshake — fires datagrams immediately
- Simulates configurable network packet loss
- Short timeout: if no reply, moves on (doesn't retransmit)
- Shows realistic delivery rate degradation

### Bridge (`bridge.py`)
- Pure Python stdlib — no pip installs needed
- WebSocket server for real-time UI updates
- Runs TCP/UDP sessions in background threads
- Broadcasts packet events, stats, and logs to the browser

### UI (`ui/index.html`)
- Real-time packet animation (Client → Router → Server)
- Live stats: sent / delivered / retransmits / lost / RTT
- Delivery rate progress bars (TCP always 100%, UDP varies)
- Protocol comparison table
- Configurable: packet count, loss %, inter-packet delay

---

## Requirements
- Python 3.7+
- No external libraries — pure stdlib only
- A modern web browser (Chrome / Firefox / Edge)

---

## Key Concepts Illustrated

| Concept          | TCP                        | UDP                        |
|------------------|---------------------------|---------------------------|
| Connection       | 3-way handshake required  | None — connectionless      |
| Delivery         | Guaranteed (100%)         | Best-effort (may lose)    |
| Retransmission   | Automatic on timeout      | Never — lost = gone        |
| Order            | Sequence numbers enforce order | Packets may arrive out of order |
| Speed            | Slower (overhead)         | Faster (minimal overhead) |
| Header size      | 20 bytes                  | 8 bytes                   |
| Use cases        | HTTP, FTP, SSH, email     | DNS, VoIP, live video, games |

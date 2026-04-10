# NetWatch — Network Event Monitoring System (UDP)

A production-grade, distributed network monitoring system built with Python + UDP.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│   Distributed Nodes  (node.py)                          │
│   ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│   │ web-01   │  │ db-02    │  │ cache-03 │  ...        │
│   │ us-east  │  │ eu-central│  │ ap-south │             │
│   └────┬─────┘  └────┬─────┘  └────┬─────┘             │
│        │  UDP        │  UDP        │  UDP               │
└────────┼─────────────┼─────────────┼────────────────────┘
         │             │             │
         ▼             ▼             ▼
┌─────────────────────────────────────────────────────────┐
│   Monitoring Server  (server.py)  :9000 UDP             │
│                                                         │
│   ┌─────────────┐   ┌──────────────┐   ┌────────────┐  │
│   │ UDP Listener│──▶│ Classifier   │──▶│ EdgeFilter │  │
│   └─────────────┘   └──────────────┘   └─────┬──────┘  │
│                                               │         │
│                                        ┌──────▼──────┐  │
│                                        │ EventStore  │  │
│                                        └──────┬──────┘  │
│                                               │         │
│   ┌───────────────────────────────────────────▼──────┐  │
│   │  HTTP Server  :8080                              │  │
│   │  GET /          → Dashboard HTML                 │  │
│   │  GET /api/snapshot → JSON snapshot               │  │
│   │  GET /events    → Server-Sent Events (SSE)       │  │
│   └──────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────┘
         │
         ▼
  Browser Dashboard (dashboard.html)
  Real-time KPIs · Node grid · Timeline chart · Event feed
```

## Quickstart

### 1. Start the server
```bash
python server.py
```
Dashboard → http://localhost:8080

### 2. Start simulated nodes (new terminal)
```bash
# Single node
python node.py --node-id web-01 --region us-east

# Multiple nodes (best demo experience)
python node.py --nodes 6

# Custom server address
python node.py --nodes 4 --host 192.168.1.10 --port 9000
```

### 3. Open the dashboard
Navigate to **http://localhost:8080** in your browser.

---

## Features

### Event Classification
Events are classified into severity levels based on metric thresholds:

| Metric      | Warning | Critical |
|-------------|---------|----------|
| CPU         | ≥ 70%   | ≥ 90%    |
| Memory      | ≥ 75%   | ≥ 92%    |
| Latency     | ≥ 150ms | ≥ 500ms  |
| Packet Loss | ≥ 5%    | ≥ 20%    |
| Bandwidth   | ≥ 80%   | ≥ 95%    |
| Disk        | ≥ 80%   | ≥ 95%    |

Severity levels: `info` → `warning` → `critical` → `failure`

### Packet Loss Tolerance
- UDP is inherently lossy — the system is designed around this
- Nodes simulate 5% packet drop to demonstrate real-world UDP behavior  
- The `EventStore` retains a 5-minute rolling window with no gaps from loss
- Each metric is reported independently, so a single lost packet loses only one data point

### Edge Filtering
Prevents alert storms by suppressing burst duplicates:
- **Window**: 10 seconds
- **Threshold**: max 3 events of the same type per node per window
- Excess events are counted (visible in the UDP stats bar) but not stored

### Node Lifecycle
Nodes simulate realistic behaviour:
- Sinusoidal metric oscillation with noise and random spikes
- Random failure events (node goes into "failure mode")
- Automatic recovery after a random duration
- Nodes marked `unreachable` if silent for > 30 seconds

### Dashboard
- **KPI strip**: live totals for nodes, healthy count, warnings, criticals, failures
- **Node grid**: colour-coded cards sorted by severity with per-metric sparklines
- **Timeline chart**: canvas-drawn bar chart showing events/minute over 5 min
- **Live feed**: SSE-powered real-time event stream (no polling)
- **UDP stats**: packets received, malformed drops, edge-filtered counts

---

## Event Packet Format (JSON over UDP)

```json
{
  "node_id":   "web-01",
  "region":    "us-east",
  "type":      "threshold",
  "metric":    "cpu",
  "value":     87.3,
  "detail":    "",
  "timestamp": 1712345678.123
}
```

Event types: `threshold`, `packet_loss`, `failure`, `recovery`

---

## Integrating a Real Node

To send events from a real system, just send a UDP packet:

```python
import socket, json, time

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
event = {
    "node_id": "my-server",
    "region": "us-west",
    "type": "threshold",
    "metric": "cpu",
    "value": 92.1,
    "timestamp": time.time()
}
sock.sendto(json.dumps(event).encode(), ("monitor-server", 9000))
```

No dependencies beyond Python's standard library.

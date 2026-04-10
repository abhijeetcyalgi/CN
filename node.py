"""
=============================================================
  Network Node Simulator  —  node.py
=============================================================

WHAT THIS FILE DOES:
  Simulates multiple distributed network nodes.
  Each node independently:
    1. Generates realistic metric values (cpu, memory, latency, etc.)
    2. Detects when values cross thresholds  → EVENT DETECTION
    3. Sends events to the server via UDP    → PACKET LOSS TOLERANCE (5% drop)
    4. Randomly enters failure/recovery mode → FAILURE EVENTS

HOW TO RUN:
  python node.py                        # 1 node, random name
  python node.py --nodes 6              # 6 nodes simultaneously (RECOMMENDED)
  python node.py --node-id web-01 --region us-east
  python node.py --nodes 4 --host 192.168.1.10

WHY MULTIPLE NODES?
  The assignment says "distributed nodes report network events."
  A distributed system means MANY machines spread across regions.
  Each node runs independently and reports to ONE central server.
  --nodes 6 spawns 6 threads, each acting as a separate machine.
"""

import socket
import json
import time
import random
import threading
import argparse
import math
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)-12s] %(levelname)s %(message)s"
)

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 9000

# Real UDP networks drop ~1-5% of packets naturally.
# We simulate 5% to demonstrate Packet Loss Tolerance.
SIMULATED_PACKET_LOSS = 0.05

REGIONS   = ["us-east", "us-west", "eu-central", "ap-south", "ap-east"]
NODE_TYPES = ["web", "db", "cache", "api", "lb", "worker", "edge"]
ALL_METRICS = ["cpu", "memory", "latency", "packet_loss", "bandwidth", "disk"]


# =============================================================
#  CLASS: MetricSimulator
# =============================================================
class MetricSimulator:
    """
    Produces realistic fake values for ONE metric over time.

    FORMULA:
      value = base + amplitude * sin(2pi * t / period) + gauss_noise

    SPIKE MODE: 1% chance each step of a sudden load burst.
    FAILURE MODE: values pegged dangerously high.
    """

    METRIC_CONFIG = {
        "cpu":         {"base": 30, "amp": 20, "period": 60,  "noise": 5,   "unit": "%"},
        "memory":      {"base": 55, "amp": 15, "period": 120, "noise": 3,   "unit": "%"},
        "latency":     {"base": 80, "amp": 40, "period": 45,  "noise": 20,  "unit": "ms"},
        "packet_loss": {"base": 1,  "amp": 2,  "period": 90,  "noise": 0.5, "unit": "%"},
        "bandwidth":   {"base": 50, "amp": 25, "period": 75,  "noise": 5,   "unit": "%"},
        "disk":        {"base": 60, "amp": 10, "period": 300, "noise": 1,   "unit": "%"},
    }

    def __init__(self, metric: str):
        self.metric = metric
        cfg = self.METRIC_CONFIG.get(metric, {"base":40,"amp":20,"period":60,"noise":5,"unit":""})
        self.base   = cfg["base"]
        self.amp    = cfg["amp"]
        self.period = cfg["period"]
        self.noise  = cfg["noise"]
        self.unit   = cfg["unit"]
        self.t = random.uniform(0, 100)
        self._spike_active = False
        self._spike_end    = 0
        self._spike_value  = 0
        self._failure_mode = False

    def next(self) -> float:
        self.t += 1

        if self._failure_mode:
            if self.metric == "latency":     return round(random.uniform(900, 2000), 1)
            if self.metric == "packet_loss": return round(random.uniform(40, 100), 1)
            return round(random.uniform(95, 100), 1)

        now = time.time()
        if self._spike_active and now < self._spike_end:
            val = self._spike_value + random.gauss(0, self.noise)
        else:
            self._spike_active = False
            if random.random() < 0.01:
                self._spike_active = True
                self._spike_end    = now + random.uniform(5, 20)
                self._spike_value  = self.base + self.amp * 1.8
                val = self._spike_value
            else:
                val = (self.base
                       + self.amp * math.sin(2 * math.pi * self.t / self.period)
                       + random.gauss(0, self.noise))

        return round(max(0.0, min(100.0, val)), 1)

    def set_failure(self, active: bool):
        self._failure_mode = active


# =============================================================
#  CLASS: NetworkNode
# =============================================================
class NetworkNode(threading.Thread):
    """
    Represents ONE distributed network node.
    Runs in its own thread. Sends UDP events every ~2 seconds.

    When you run --nodes 6, you get 6 of these running in parallel,
    each with their own ID, region, metrics, and failure schedule.
    This simulates a real distributed network of machines.
    """

    def __init__(self, node_id, region, server_host=SERVER_HOST, server_port=SERVER_PORT):
        super().__init__(daemon=True, name=node_id)
        self.node_id     = node_id
        self.region      = region
        self.server_addr = (server_host, server_port)
        self.log         = logging.getLogger(node_id)
        self.sock        = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.simulators  = {m: MetricSimulator(m) for m in ALL_METRICS}
        self.sent        = 0
        self.dropped     = 0
        self._failure    = False
        self._stop       = threading.Event()

    # ── UDP SEND ─────────────────────────────────────────────
    def _send(self, event: dict):
        """
        PACKET LOSS TOLERANCE:
        5% of sends are silently skipped to simulate real UDP loss.
        The server handles this gracefully — metrics are sent repeatedly,
        so one lost packet just means one missing data point, not a crash.
        """
        if random.random() < SIMULATED_PACKET_LOSS:
            self.dropped += 1
            return
        try:
            payload = json.dumps(event).encode("utf-8")
            self.sock.sendto(payload, self.server_addr)
            self.sent += 1
        except OSError as e:
            self.log.error(f"Send error: {e}")

    def _make_event(self, etype, metric="", value=None, detail=""):
        """
        Build the JSON event packet.
        Fields: node_id, region, type, metric, value, detail, timestamp
        """
        return {
            "node_id":   self.node_id,
            "region":    self.region,
            "type":      etype,
            "metric":    metric,
            "value":     value,
            "detail":    detail,
            "timestamp": time.time(),
        }

    # ── EVENT DETECTION ──────────────────────────────────────
    def _detect_and_send(self):
        """
        EVENT DETECTION:
        Read all 6 metrics. For each one, build and send an event.
        The server classifies these into info/warning/critical based on thresholds.
        We send ALL readings (not just high ones) so the server can track trends.
        """
        for metric, sim in self.simulators.items():
            value = sim.next()
            etype = "packet_loss" if metric == "packet_loss" else "threshold"
            detail = f"{metric}={value}{sim.unit}"
            self._send(self._make_event(etype, metric=metric, value=value, detail=detail))

    # ── MAIN LOOP ─────────────────────────────────────────────
    def run(self):
        self.log.info(f"Started | region={self.region} | server={self.server_addr}")

        interval        = random.uniform(1.5, 2.5)
        started_at      = time.time()
        next_failure_at = started_at + random.uniform(30, 120)
        failure_end_at  = 0

        while not self._stop.is_set():
            now = time.time()

            # Enter failure mode
            if not self._failure and now >= next_failure_at:
                self._failure  = True
                failure_end_at = now + random.uniform(10, 30)
                for sim in self.simulators.values():
                    sim.set_failure(True)
                self._send(self._make_event(
                    "failure", detail=f"Node {self.node_id} entered failure state"))
                self.log.warning(">>> FAILURE MODE ACTIVE <<<")

            # Recover from failure
            elif self._failure and now >= failure_end_at:
                self._failure = False
                for sim in self.simulators.values():
                    sim.set_failure(False)
                self._send(self._make_event(
                    "recovery", detail=f"Node {self.node_id} recovered"))
                self.log.info(">>> RECOVERED <<<")
                next_failure_at = now + random.uniform(60, 180)

            # Read and send all metrics (Event Detection)
            self._detect_and_send()

            time.sleep(max(0.5, interval + random.uniform(-0.3, 0.3)))

        self.log.info(f"Stopped | sent={self.sent} | simulated_drops={self.dropped}")

    def stop(self):
        self._stop.set()


# =============================================================
#  HELPERS
# =============================================================
def make_node_id(existing=None):
    """Generate a unique random node ID like 'web-03' or 'db-17'."""
    existing = existing or set()
    while True:
        nid = f"{random.choice(NODE_TYPES)}-{random.randint(1,99):02d}"
        if nid not in existing:
            return nid


# =============================================================
#  ENTRY POINT
# =============================================================
def main():
    parser = argparse.ArgumentParser(
        description="Network Node Simulator",
        epilog="""
Examples:
  python node.py --nodes 6            <- 6 simultaneous nodes (RECOMMENDED)
  python node.py --node-id web-01     <- single named node
  python node.py --nodes 3 --host 192.168.1.5  <- remote server
        """
    )
    parser.add_argument("--node-id", default=None)
    parser.add_argument("--region",  default=None)
    parser.add_argument("--nodes",   type=int, default=1,
                        help="Number of nodes to spawn (default: 1)")
    parser.add_argument("--host",    default=SERVER_HOST)
    parser.add_argument("--port",    type=int, default=SERVER_PORT)
    args = parser.parse_args()

    root_log = logging.getLogger("launcher")
    nodes = []
    existing_ids = set()

    for i in range(args.nodes):
        if args.nodes == 1 and args.node_id:
            node_id = args.node_id
        else:
            node_id = make_node_id(existing_ids)
        existing_ids.add(node_id)
        region = args.region or random.choice(REGIONS)

        node = NetworkNode(node_id, region, server_host=args.host, server_port=args.port)
        nodes.append(node)
        node.start()
        time.sleep(0.15)

    root_log.info(
        f"\n{'='*52}\n"
        f"  {len(nodes)} node(s) running — sending to {args.host}:{args.port}\n"
        f"  Dashboard  →  http://localhost:8080\n"
        f"  Press Ctrl+C to stop\n"
        f"{'='*52}"
    )

    try:
        while True:
            time.sleep(5)
            print("\n  Node          Region         Sent    Dropped  Status")
            print("  " + "-"*58)
            for n in nodes:
                status = "FAILURE" if n._failure else "healthy"
                print(f"  {n.node_id:<14}{n.region:<15}{n.sent:<8}{n.dropped:<9}{status}")
            print()
    except KeyboardInterrupt:
        root_log.info("Stopping...")
        for n in nodes:
            n.stop()
        root_log.info("Done.")


if __name__ == "__main__":
    main()
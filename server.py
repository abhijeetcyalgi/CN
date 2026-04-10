"""
=============================================================
  Network Event Monitoring Server  —  server.py
=============================================================

WHAT THIS FILE DOES (top to bottom):
  1. Listens on UDP port 9000 for packets from distributed nodes
  2. Decodes each JSON packet
  3. Classifies it  → adds severity (info/warning/critical/failure)
  4. Edge-filters it → suppresses burst duplicates
  5. Stores it in memory for 5 minutes
  6. Aggregates per-node stats (averages, status, uptime)
  7. Serves the browser dashboard on HTTP port 8080
  8. Streams live events instantly via Server-Sent Events (SSE)

RUN:  python server.py
OPEN: http://localhost:8080
"""

import socket          # UDP socket — how we receive packets from nodes
import json            # decode JSON text sent by nodes
import threading       # run UDP listener in a background thread
import time            # timestamps, time comparisons
import logging         # print activity messages to the terminal
import collections     # defaultdict (auto-create keys), deque (fast queue)
import statistics      # mean() for averaging metric values
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn   # handle multiple browser tabs at once
import queue           # pass events from UDP thread → SSE stream
import os              # build file paths

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVER] %(levelname)s %(message)s"
)
log = logging.getLogger(__name__)


# ── CONFIGURATION ─────────────────────────────────────────────
UDP_HOST  = "0.0.0.0"  # accept packets from ANY IP address
UDP_PORT  = 9000        # nodes must send their packets to this port
HTTP_HOST = "0.0.0.0"
HTTP_PORT = 8080        # browser dashboard URL: http://localhost:8080

MAX_PACKET_SIZE      = 4096  # max bytes in one UDP packet (4 KB is plenty for JSON)
EVENT_RETENTION_SECS = 300   # delete events older than 5 minutes
EDGE_FILTER_WINDOW   = 10    # edge filter looks at the last 10 seconds
EDGE_FILTER_MAX      = 3     # allow at most 3 same-type events per node per 10s


# =============================================================
#  CLASS: EventClassifier
# =============================================================
class EventClassifier:
    """
    Reads one event dict and decides HOW SERIOUS it is.
    Adds "severity" and "category" keys to the event dict.

    SEVERITY LEVELS (4 total):
      info     → normal, no problem
      warning  → getting high, watch it
      critical → very bad, act now
      failure  → node crashed/offline

    THRESHOLDS — each metric has two boundary numbers:
      If value >= critical_threshold → "critical"
      If value >= warning_threshold  → "warning"
      Otherwise                      → "info"
    """

    THRESHOLDS = {
        "cpu":         {"warning": 70,  "critical": 90},  # percent
        "memory":      {"warning": 75,  "critical": 92},  # percent
        "latency":     {"warning": 150, "critical": 500}, # milliseconds
        "packet_loss": {"warning": 5,   "critical": 20},  # percent
        "bandwidth":   {"warning": 80,  "critical": 95},  # percent
        "disk":        {"warning": 80,  "critical": 95},  # percent
    }

    SEVERITY_ORDER = {"info": 0, "warning": 1, "critical": 2, "failure": 3}

    @classmethod
    def classify(cls, event: dict) -> dict:
        """
        Main method. Called once per received packet.

        INPUT : event dict e.g. {"type":"threshold","metric":"cpu","value":87.3,...}
        OUTPUT: same dict with "severity" and "category" added
        """
        etype  = event.get("type", "unknown")
        value  = event.get("value")
        metric = event.get("metric", "")

        # Case 1: Node explicitly said it crashed → always "failure"
        if etype == "failure":
            event["severity"] = "failure"
            event["category"] = "availability"
            return event

        # Case 2: A metric value crossed a threshold line
        # e.g. cpu=87.3 → check against {warning:70, critical:90}
        if etype == "threshold" and metric in cls.THRESHOLDS:
            t = cls.THRESHOLDS[metric]
            if value >= t["critical"]:       # 87.3 >= 90? No
                event["severity"] = "critical"
            elif value >= t["warning"]:      # 87.3 >= 70? Yes → warning
                event["severity"] = "warning"
            else:
                event["severity"] = "info"
            event["category"] = "performance"
            return event

        # Case 3: Packet loss (sent as its own event type from nodes)
        if etype == "packet_loss":
            if value >= 20:
                event["severity"] = "critical"
            elif value >= 5:
                event["severity"] = "warning"
            else:
                event["severity"] = "info"
            event["category"] = "reliability"
            return event

        # Case 4: Recovery or unknown → just info
        event["severity"] = "info"
        event["category"] = "general"
        return event


# =============================================================
#  CLASS: EdgeFilter
# =============================================================
class EdgeFilter:
    """
    Prevents ALERT STORMS.

    Problem: A node with high CPU fires 200 alerts in 10 seconds.
    Without filtering, your dashboard is flooded and useless.

    Solution: Allow max 3 events of the same type per node per 10 seconds.
    After the 3rd, suppress (but count) extras.

    HOW IT WORKS:
      We make a unique KEY for each (node_id + event_type + metric).
      We keep a list of timestamps for that key.
      Before letting an event through:
        1. Remove timestamps older than 10 seconds
        2. If 3 or more remain → BLOCK (return False)
        3. Otherwise → ALLOW (return True), record timestamp
    """

    def __init__(self, window=EDGE_FILTER_WINDOW, max_count=EDGE_FILTER_MAX):
        self.window    = window
        self.max_count = max_count
        # defaultdict: accessing a missing key auto-creates an empty deque
        self._counts = collections.defaultdict(collections.deque)
        self._lock   = threading.Lock()   # needed because UDP thread calls this

    def should_pass(self, event: dict) -> bool:
        """Returns True = let through, False = suppress."""
        key    = f"{event.get('node_id')}:{event.get('type')}:{event.get('metric','')}"
        now    = time.time()
        cutoff = now - self.window

        with self._lock:
            dq = self._counts[key]
            while dq and dq[0] < cutoff:   # prune old timestamps
                dq.popleft()
            if len(dq) >= self.max_count:   # too many recent → suppress
                return False
            dq.append(now)                  # record and allow
            return True


# =============================================================
#  CLASS: EventStore
# =============================================================
class EventStore:
    """
    In-memory "database" of all events from the last 5 minutes.
    Also maintains per-node aggregated statistics.

    KEY METHODS:
      add(event)   → store one event, update node stats, prune old
      snapshot()   → build full aggregated JSON for the browser
    """

    def __init__(self, retention=EVENT_RETENTION_SECS):
        self.retention   = retention
        self._events     = []   # all events as a flat list
        self._lock       = threading.Lock()
        self._node_stats = {}   # { "node_id": { stats dict } }

    def add(self, event: dict):
        """Store one classified event. Called by UDPListener."""
        event["server_ts"] = time.time()   # stamp with OUR receive time
        with self._lock:
            self._events.append(event)
            self._update_node_stats(event)
            self._prune()

    def _prune(self):
        """Remove events older than retention window. Called on every add()."""
        cutoff = time.time() - self.retention
        self._events = [e for e in self._events if e["server_ts"] >= cutoff]

    def _update_node_stats(self, event: dict):
        """
        Maintain a running summary for the node that sent this event.
        Creates a new entry the first time a node is seen.
        Updates: last_seen, total_events, severity_counts, recent metric values, status.
        """
        nid = event.get("node_id", "unknown")

        if nid not in self._node_stats:
            self._node_stats[nid] = {
                "node_id":         nid,
                "region":          event.get("region", "unknown"),
                "first_seen":      event["server_ts"],
                "last_seen":       event["server_ts"],
                "total_events":    0,
                "severity_counts": {"info": 0, "warning": 0, "critical": 0, "failure": 0},
                "recent_values":   collections.defaultdict(list),
                "status":          "healthy",
            }

        s = self._node_stats[nid]
        s["last_seen"]     = event["server_ts"]
        s["total_events"] += 1
        sev = event.get("severity", "info")
        s["severity_counts"][sev] = s["severity_counts"].get(sev, 0) + 1

        # Track when we last saw a bad event — used to auto-recover status
        if sev in ("critical", "failure") or event.get("type") == "failure":
            s["last_bad_ts"] = event["server_ts"]

        # Keep last 20 values per metric for rolling average
        metric = event.get("metric")
        value  = event.get("value")
        if metric and value is not None:
            vals = s["recent_values"][metric]
            vals.append(value)
            if len(vals) > 20:
                vals.pop(0)

        # Derive status from the CURRENT event type — not all-time counts.
        # This means status updates in real-time:
        #   failure event  → down
        #   recovery event → healthy
        #   critical value → critical
        #   warning value  → degraded
        #   info value     → healthy (if not already worse)
        etype = event.get("type", "")
        sev   = event.get("severity", "info")

        if etype == "failure":
            s["status"] = "down"
        elif etype == "recovery":
            s["status"] = "healthy"
        elif sev == "critical":
            if s["status"] != "down":
                s["status"] = "critical"
        elif sev == "warning":
            if s["status"] not in ("down", "critical"):
                s["status"] = "degraded"
        else:
            # info event — return to healthy if nothing bad is active
            if s["status"] not in ("down", "critical", "degraded"):
                s["status"] = "healthy"

    def snapshot(self) -> dict:
        """
        AGGREGATED EVENT VISUALIZATION DATA
        =====================================
        Called every 3 seconds when the browser polls /api/snapshot.
        Produces a summary of ALL events across ALL nodes.

        The 5 types of aggregation produced:

        1. TOTALS — how many events of each severity level (all nodes combined)
           Used by: KPI strip at the top of the dashboard

        2. TIMELINE — events grouped into 5 one-minute buckets
           Used by: Bar chart showing events-per-minute over the last 5 min

        3. RECENT EVENTS — last 50 raw events sorted by time
           Used by: Live event feed table

        4. PER-NODE SUMMARIES — each node's status, avg metrics, uptime %
           Used by: Node card grid

        5. REGION SUMMARY — how many nodes per geographic region
           Used by: Region breakdown section
        """
        with self._lock:
            self._prune()
            now = time.time()

            # ── 1. Severity totals across ALL events ──
            totals = {"info": 0, "warning": 0, "critical": 0, "failure": 0}
            for e in self._events:
                sev = e.get("severity", "info")
                totals[sev] = totals.get(sev, 0) + 1

            # ── 2. Timeline: 5 one-minute buckets ──
            timeline = []
            for i in range(4, -1, -1):
                t_start = now - (i + 1) * 60
                t_end   = now - i * 60
                bucket  = {"minute": 4 - i, "events": 0, "critical": 0, "warning": 0}
                for e in self._events:
                    if t_start <= e["server_ts"] < t_end:
                        bucket["events"] += 1
                        sev = e.get("severity", "")
                        if sev in ("critical", "failure"):
                            bucket["critical"] += 1
                        elif sev == "warning":
                            bucket["warning"] += 1
                timeline.append(bucket)

            # ── 3. Recent 50 events ──
            recent = sorted(
                self._events, key=lambda x: x["server_ts"], reverse=True
            )[:50]

            # ── 4. Per-node summaries ──
            nodes = []
            for nid, s in self._node_stats.items():
                ns = dict(s)
                ns["recent_values"] = {k: list(v) for k, v in s["recent_values"].items()}

                # Mark stale nodes as unreachable (silent > 30s)
                if now - s["last_seen"] > 30:
                    ns["status"] = "unreachable"
                # Auto-recover degraded/critical nodes after 20s of no bad events
                elif ns["status"] in ("degraded", "critical"):
                    last_bad = s.get("last_bad_ts", s["first_seen"])
                    if now - last_bad > 20:
                        ns["status"] = "healthy"

                # Average of last 20 values per metric
                avgs = {}
                for metric, vals in ns["recent_values"].items():
                    if vals:
                        avgs[metric] = round(statistics.mean(vals), 1)
                ns["avg_metrics"] = avgs

                # Uptime % = healthy events / total events
                total = ns["total_events"] or 1
                ns["uptime_pct"] = round(
                    (ns["severity_counts"].get("info", 0) / total) * 100, 1
                )

                nodes.append(ns)

            # ── 5. Region summary ──
            region_counts = collections.Counter(n["region"] for n in nodes)

            return {
                "timestamp":      now,
                "totals":         totals,
                "timeline":       timeline,
                "recent_events":  recent,
                "nodes":          nodes,
                "total_nodes":    len(nodes),
                "healthy_nodes":  sum(1 for n in nodes if n["status"] == "healthy"),
                "region_summary": dict(region_counts),
            }


# =============================================================
#  CLASS: UDPListener  (background thread)
# =============================================================
class UDPListener(threading.Thread):
    """
    Background thread that sits on UDP port 9000 waiting for packets.

    FULL PIPELINE for each packet:
      bytes received
        → json.loads() decode
        → EventClassifier.classify()   adds severity
        → EdgeFilter.should_pass()     suppress if burst
        → EventStore.add()             save to memory
        → event_queue.put()            push to SSE stream
    """

    def __init__(self, store, classifier, edge_filter, event_queue):
        super().__init__(daemon=True)
        self.store       = store
        self.classifier  = classifier
        self.edge_filter = edge_filter
        self.event_queue = event_queue
        self.received = 0   # total UDP packets received
        self.dropped  = 0   # malformed (bad JSON) packets
        self.filtered = 0   # suppressed by edge filter

    def run(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((UDP_HOST, UDP_PORT))
        sock.settimeout(1.0)   # timeout so we don't block forever
        log.info(f"UDP listener ready on {UDP_HOST}:{UDP_PORT}")

        while True:
            try:
                data, addr = sock.recvfrom(MAX_PACKET_SIZE)  # BLOCKS here until packet
                self.received += 1

                try:
                    event = json.loads(data.decode("utf-8"))
                    event["source_ip"] = addr[0]
                    event = self.classifier.classify(event)

                    if self.edge_filter.should_pass(event):
                        self.store.add(event)
                        self.event_queue.put(event)   # wakes SSE stream immediately
                        log.info(
                            f"[{event.get('node_id','?')}] "
                            f"{event.get('type','?').upper()} | "
                            f"{event.get('severity','?').upper()} | "
                            f"{event.get('metric','-')}={event.get('value','-')}"
                        )
                    else:
                        self.filtered += 1

                except (json.JSONDecodeError, UnicodeDecodeError) as e:
                    self.dropped += 1
                    log.warning(f"Bad packet from {addr[0]}: {e}")

            except socket.timeout:
                continue   # no packet this second, loop again


# =============================================================
#  HTTP HANDLER
# =============================================================
_store: EventStore         = None
_event_queue: queue.Queue  = None
_udp_listener: UDPListener = None

DASHBOARD_HTML = open(
    os.path.join(os.path.dirname(__file__), "dashboard.html"),
    "r", encoding="utf-8"
).read()


class Handler(BaseHTTPRequestHandler):
    """
    Handles every HTTP GET request from the browser.

    3 ROUTES:
      GET /              → send dashboard.html
      GET /api/snapshot  → send aggregated JSON (polled every 3s)
      GET /events        → SSE: keep connection open, push live events
    """

    def log_message(self, fmt, *args):
        pass  # silence default HTTP log spam

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self._send_html(DASHBOARD_HTML)
        elif self.path == "/api/snapshot":
            data = _store.snapshot()
            data["udp_stats"] = {
                "received": _udp_listener.received,
                "dropped":  _udp_listener.dropped,
                "filtered": _udp_listener.filtered,
            }
            self._send_json(data)
        elif self.path == "/events":
            self._sse_stream()
        else:
            self.send_response(404)
            self.end_headers()

    def _send_html(self, html: str):
        body = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, obj):
        body = json.dumps(obj, default=str).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _sse_stream(self):
        """
        Server-Sent Events stream.

        The browser opens ONE long-lived connection here.
        Whenever a new event is put into event_queue (by UDPListener),
        we immediately write it to the socket → browser receives it instantly.

        Format:  data: {"node_id": "web-01", ...}\n\n
        Browser: new EventSource('/events').onmessage = e => { ... }
        """
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            while True:
                try:
                    event = _event_queue.get(timeout=15)
                    data  = json.dumps(event, default=str)
                    self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": heartbeat\n\n")  # keep-alive ping
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass  # browser closed tab, connection gone — normal


class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    """Multi-threaded HTTP server: each request gets its own thread."""
    daemon_threads = True


# =============================================================
#  ENTRY POINT
# =============================================================
def main():
    global _store, _event_queue, _udp_listener

    _store        = EventStore()
    _event_queue  = queue.Queue(maxsize=1000)
    classifier    = EventClassifier()
    edge_filter   = EdgeFilter()
    _udp_listener = UDPListener(_store, classifier, edge_filter, _event_queue)

    _udp_listener.start()
    log.info(f"Dashboard  →  http://localhost:{HTTP_PORT}")
    log.info(f"Nodes send UDP to port {UDP_PORT}")

    server = ThreadedHTTPServer((HTTP_HOST, HTTP_PORT), Handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Shutting down.")


if __name__ == "__main__":
    main()
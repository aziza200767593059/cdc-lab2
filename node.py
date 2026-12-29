"""One node of Lab 2: chat with Lamport and vector clocks, causal order, a replicated
key-value store, and a Chandy-Lamport snapshot.

How nodes talk to each other: every node keeps one outbox (a FIFO queue) per peer. A background
thread sends the queue in order with HTTP POST /internal and retries until the peer answers.
Every message on a channel has a sequence number, so the peer can drop duplicates.
That gives every channel exactly-once, in-order delivery, even through network cuts.
"""
import json
import os
import threading
import time
import urllib.parse
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
BIND = os.environ.get("BIND", "0.0.0.0")        # only for running several nodes on one machine
PEER_NAMES = [p.split(":")[0] for p in PEERS]   # "node-b:8000" -> "node-b"
ALL_NODES = sorted([NODE_ID] + PEER_NAMES)

lock = threading.RLock()                        # one lock for all the state below


# ----------------------------------------------------------------------------- channels

class Channel:
    """Outgoing FIFO channel to one peer: in order, retried until delivered."""

    def __init__(self, name, addr):
        self.name, self.url = name, f"http://{addr}/internal"
        self.queue = deque()
        self.seq = 0
        self.wake = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, msg):                        # call with the lock held
        self.seq += 1
        self.queue.append(dict(msg, sender=NODE_ID, seq=self.seq))
        self.wake.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.wake.wait()
                msg = self.queue[0]
            data = json.dumps(msg).encode()
            req = urllib.request.Request(self.url, data, {"Content-Type": "application/json"}, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=1) as r:   # short timeout: a cut link hangs
                    r.read()
                with lock:
                    self.queue.popleft()
            except OSError:
                time.sleep(0.2)                 # peer not reachable: keep trying


channels = {name: Channel(name, addr) for name, addr in zip(PEER_NAMES, PEERS)}
last_seq = {name: 0 for name in PEER_NAMES}     # highest sequence number processed per sender


def broadcast(msg):
    for ch in channels.values():
        ch.send(msg)


# ----------------------------------------------------------------------------- Parts 1-3: chat

lamport = 0
vc = {n: 0 for n in ALL_NODES}                  # vector clock: counts chat send and receive events
log = []                                        # delivered messages, in delivery order
count = {n: 0 for n in ALL_NODES}               # how many messages from each node are in the log
pending = []                                    # arrived but waiting for a missing earlier message


def say(text):
    global lamport
    with lock:
        lamport += 1                            # sending is an event
        vc[NODE_ID] += 1
        msg = {"kind": "chat", "text": text, "from": NODE_ID, "lamport": lamport,
               "vc": dict(vc), "seen": dict(count)}       # seen: what I had before this message
        deliver(msg, own=True)
        broadcast(msg)


def deliver(msg, own=False):
    """Show a message: add it to the log. Receiving counts as an event only here."""
    global lamport
    if not own:
        lamport = max(lamport, msg["lamport"]) + 1
        for n, c in msg["vc"].items():
            vc[n] = max(vc.get(n, 0), c)
        vc[NODE_ID] += 1
    log.append({"text": msg["text"], "from": msg["from"], "lamport": msg["lamport"], "vc": msg["vc"]})
    count[msg["from"]] += 1


def can_deliver(msg):
    return all(count.get(n, 0) >= c for n, c in msg["seen"].items())


def receive_chat(msg):
    for field in ("text", "from", "lamport", "vc", "seen"):
        msg[field]                              # a broken message fails here, before it changes anything
    pending.append(msg)
    progress = True
    while progress:                             # every delivery can unblock waiting messages
        progress = False
        for m in list(pending):
            if can_deliver(m):
                pending.remove(m)
                deliver(m)
                progress = True


# ----------------------------------------------------------------------------- Part 4: store

store = {}                                      # key -> list of {"value", "vc"}
used = {}                                       # key -> highest own counter this node has used


def before(x, y):
    """True if clock x happened before clock y."""
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) <= y.get(k, 0) for k in keys) and x != y


def same(x, y):
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) == y.get(k, 0) for k in keys)


def add_version(key, version):
    """Keep every version that no other version is after. Concurrent versions are a conflict: keep both."""
    versions = store.setdefault(key, [])
    if any(same(v["vc"], version["vc"]) or before(version["vc"], v["vc"]) for v in versions):
        return                                  # already have it, or it is old
    store[key] = [v for v in versions if not before(v["vc"], version["vc"])] + [version]


def put(key, value, context):
    with lock:
        clock = {k: v for k, v in context.items() if v}
        mine = max([used.get(key, 0), clock.get(NODE_ID, 0)] +
                   [v["vc"].get(NODE_ID, 0) for v in store.get(key, [])]) + 1
        used[key] = mine                        # never use the same counter twice for a key
        clock[NODE_ID] = mine
        version = {"value": value, "vc": clock}
        add_version(key, version)
        broadcast({"kind": "kv", "key": key, "version": version})   # replicate in the background


# ----------------------------------------------------------------------------- Part 6: snapshot

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "recording", "done"}


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount                       # the money leaves at once
        channels[to].send({"kind": "transfer", "amount": amount})


def start_snapshot(sid, marker_from=None):
    """Record my balance, start recording incoming channels, send a marker on every outgoing one."""
    snap = {"balance": balance, "in_flight": {p: [] for p in PEER_NAMES},
            "recording": set(PEER_NAMES), "done": False}
    if marker_from:
        snap["recording"].discard(marker_from)  # that channel is empty in the snapshot
    snap["done"] = not snap["recording"]
    snapshots[sid] = snap
    broadcast({"kind": "marker", "id": sid})


def receive_marker(sender, sid):
    if sid not in snapshots:
        start_snapshot(sid, marker_from=sender)
    else:
        snap = snapshots[sid]
        snap["recording"].discard(sender)       # stop recording this channel
        snap["done"] = not snap["recording"]


def receive_transfer(sender, amount):
    global balance
    balance += amount
    for snap in snapshots.values():
        if sender in snap["recording"]:         # money that was in flight when the snapshot started
            snap["in_flight"][sender].append(amount)


# ----------------------------------------------------------------------------- incoming messages

def receive(msg):
    sender = msg["sender"]
    with lock:
        if msg["seq"] <= last_seq[sender]:
            return                              # duplicate of a message I already processed
        kind = msg["kind"]
        if kind == "chat":
            receive_chat(msg)
        elif kind == "kv":
            add_version(msg["key"], msg["version"])
        elif kind == "transfer":
            receive_transfer(sender, msg["amount"])
        elif kind == "marker":
            receive_marker(sender, msg["id"])
        last_seq[sender] = msg["seq"]           # only now: if processing failed, the retry is not a duplicate


# ----------------------------------------------------------------------------- HTTP API

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        path = self.path
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if path == "/log":
            with lock:
                return self.reply(200, {"messages": list(log)})
        if path.startswith("/kv/"):
            key = urllib.parse.unquote(path[4:])
            with lock:
                return self.reply(200, {"versions": list(store.get(key, []))})
        if path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if path.startswith("/snapshot/"):
            with lock:
                snap = snapshots.get(path[len("/snapshot/"):])
                if snap is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, {"done": snap["done"], "balance": snap["balance"],
                                        "in_flight": {p: list(a) for p, a in snap["in_flight"].items()}})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/internal":
            try:
                receive(self.body())
            except (KeyError, TypeError, ValueError) as e:
                return self.reply(400, {"error": f"bad message: {e!r}"})   # the sender retries
            return self.reply(200, {"ok": True})
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":
            b = self.body()
            transfer(b["to"], int(b["amount"]))
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            sid = uuid.uuid4().hex[:8]
            with lock:
                start_snapshot(sid)
            return self.reply(200, {"id": sid})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            b = self.body()
            put(urllib.parse.unquote(self.path[4:]), b["value"], b.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer((BIND, 8000), Handler).serve_forever()

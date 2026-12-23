"""Typed workload replies, acknowledgement history, and direct writer probes."""

from binascii import crc_hqx
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import random
import sqlite3
import threading
import time
from uuid import uuid4

from qualification import percentiles
from wire_checks.replication import OK
from wire_checks.runner import frame

from .deployment import NETWORK_ERRORS, RANGES, checked, endpoint


TAGS = ("b", "d", "a")
RETRY = {b"MOVED", b"TRYAGAIN", b"CLUSTERDOWN", b"LOADING", b"READONLY", b"MASTERDOWN"}
TRANSACTION = """redis.call('SET', KEYS[1], ARGV[1])
if ARGV[3] == '0' then
  redis.call('SET', KEYS[2], ARGV[2])
else
  redis.call('SET', KEYS[2], ARGV[2], 'PXAT', ARGV[3])
end
return 'recorded'"""


def slot(tag):
    return crc_hqx(tag.encode(), 0) % 16384


def tag_for(i, start=0):
    low, high = RANGES[i]
    return next(str(n) for n in range(start, start + 16384) if low <= slot(str(n)) <= high)


def key(tag, suffix):
    return "{" + tag + "}:" + suffix


def data_value(index, width):
    return random.Random(index).randbytes(width)


class Evidence:
    SAMPLE_LIMIT = 8192

    def __init__(self):
        self.lock = threading.Lock()
        self.latency = defaultdict(list)
        self.counts = Counter()
        self.windows = defaultdict(lambda: deque(maxlen=self.SAMPLE_LIMIT))
        self.events = defaultdict(lambda: deque(maxlen=self.SAMPLE_LIMIT))
        self.errors = Counter()
        self.random = random.Random(0)

    def reply(self, i, operation, addr, started):
        now = time.monotonic()
        elapsed = (now - started) * 1000
        with self.lock:
            index = i, operation
            self.counts[index] += 1
            samples = self.latency[index]
            if len(samples) < self.SAMPLE_LIMIT:
                samples.append(elapsed)
            elif (position := self.random.randrange(self.counts[index])) < self.SAMPLE_LIMIT:
                samples[position] = elapsed
            self.windows[index].append(elapsed)
            self.events[index].append((now, addr, elapsed))

    def failure(self, reason):
        with self.lock:
            self.errors[reason] += 1

    def summary(self, window=False):
        with self.lock:
            series = self.windows if window else self.latency
            result = {f"{i}-{op}": percentiles(val) | {"samples": len(val) if window else self.counts[i, op],
                                                       "latency_samples": len(val)}
                      for (i, op), val in series.items() if val}
            if window:
                series.clear()
            return {"latency_ms": result, "errors": dict(self.errors)}

    def between(self, since, until):
        with self.lock:
            return {f"{i}-{op}": percentiles(values) | {"samples": len(values)}
                    for (i, op), times in self.events.items()
                    if (values := [ms for t, _, ms in times if since <= t < until])}

    def first(self, i, op, addr, after):
        with self.lock:
            return next((round((t - after) * 1000, 3) for t, a, _ in self.events[i, op]
                         if a == addr and t >= after), None)


class History:
    def __init__(self, path):
        self.path = path
        with self.open() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS writes (
                    id INTEGER PRIMARY KEY, key TEXT UNIQUE, value BLOB, target TEXT,
                    model_key TEXT, model_value BLOB, deadline INTEGER,
                    outcome TEXT NOT NULL DEFAULT 'uncertain'
                )
            """)

    def bind(self, deployment):
        with self.open() as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS deployment (id TEXT PRIMARY KEY)")
            db.execute("INSERT INTO deployment SELECT ? WHERE NOT EXISTS(SELECT id FROM deployment)",
                       (deployment,))
            checked(db.execute("SELECT id FROM deployment").fetchall(), [(deployment,)])

    @contextmanager
    def open(self):
        db = sqlite3.connect(self.path, timeout=30)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA fullfsync=ON")
            yield db
        finally:
            db.close()

    @staticmethod
    def intent(db, k, value, addr, model_key, model_value, deadline):
        with db:
            row = db.execute("INSERT INTO writes (key,value,target,model_key,model_value,deadline)"
                             " VALUES (?,?,?,?,?,?)",
                             (k, value, endpoint(addr), model_key, model_value, deadline))
        return row.lastrowid

    @staticmethod
    def finish(db, row, outcome):
        with db:
            db.execute("UPDATE writes SET outcome=? WHERE id=?", (outcome, row))

    def verify(self, dep, slots=None):
        counts = Counter()
        live_model = {}
        live_bytes = 0
        db_only = object()
        with self.open() as db, Router(dep) as route:
            rows = db.execute("SELECT key,value,model_key,model_value,deadline,outcome FROM writes "
                              "WHERE outcome != 'rejected' ORDER BY id")
            while batch := rows.fetchmany(256):
                selected = [row for row in batch if slots is None or slot(row[0][1:row[0].index("}")]) in slots]
                tags = defaultdict(list)
                for k, *_ in selected:
                    tags[k[:k.index("}")+1]].append(k)
                found = {}
                for keys in tags.values():
                    found.update(zip(keys, route.get_many(keys), strict=True))
                for k, value, model_key, model_value, deadline, outcome in selected:
                    counts[outcome] += 1
                    reply = found[k]
                    if reply == (b"$", None) and outcome == "uncertain":
                        continue
                    checked(reply, (b"$", value))
                    counts["present"] += 1
                    counts["uncertain_present"] += outcome == "uncertain"
                    live_bytes += len(k.encode()) + len(value)
                    if model_key:
                        live_model[model_key] = model_value, deadline
            for k, (value, deadline) in live_model.items():
                # A reply can cross an absolute expiry. Only accept both possibilities
                # when the observed command interval straddles the deadline.
                before = time.time_ns() // 1_000_000
                reply = route.get(k)
                after = time.time_ns() // 1_000_000
                expected = (b"$", value) if not deadline or before < deadline else (b"$", None)
                alternate = (b"$", None) if deadline and before < deadline <= after else db_only
                if reply != alternate:
                    checked(reply, expected)
                if reply[1] is not None:
                    live_bytes += len(k.encode()) + len(value)
                counts["model_keys"] += 1
        return dict(counts) | {"live_logical_bytes": live_bytes}


class Router:
    """Use normal MOVED replies. Redis endpoints must belong to this run."""

    def __init__(self, dep):
        self.dep = dep
        self.allowed = set(sum(dep.nodes, []))
        self.routes = {}
        self.conn = {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def get_connection(self, addr):
        if addr not in self.conn:
            context = self.dep.client(addr, timeout=2)
            self.conn[addr] = (context.__enter__(), context)
        return self.conn[addr][0]

    def drop(self, addr):
        if addr in self.conn:
            _, context = self.conn.pop(addr)
            context.__exit__(None, None, None)

    def attempt(self, k, args, before=None):
        tag = k[1:k.index("}")]
        s = slot(tag)
        options = sorted(self.allowed)
        primary = next(i for i, (a, b) in enumerate(RANGES) if a <= s <= b)
        addr = self.routes.get(s, self.dep.nodes[primary][0])
        try:
            conn = self.get_connection(addr)
        except NETWORK_ERRORS:
            self.routes[s] = options[(options.index(addr) + 1) % len(options)]
            return addr, None, None
        row = before(addr) if before else None
        try:
            reply = conn.command(*args)
        except NETWORK_ERRORS:
            self.drop(addr)
            self.routes[s] = options[(options.index(addr) + 1) % len(options)]
            return addr, None, row
        if reply[0] == b"-" and reply[1].startswith(b"MOVED "):
            _, reported, destination = reply[1].decode().split()
            host, port = destination.rsplit(":", 1)
            new = host, int(port)
            if new not in self.allowed or int(reported) != s:
                raise ValueError(f"unexpected redirect {reply[1]!r}")
            self.routes[s] = new
        return addr, reply, row

    def get_reply(self, k, args, expected, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            _, reply, _ = self.attempt(k, args)
            if reply is not None and reply[0] == expected:
                return reply[1]
            if retry_reason(reply) is None:
                raise ValueError(f"incorrect read reply: {reply!r}")
            time.sleep(.02)
        raise TimeoutError(f"read did not recover for {k}")

    def get(self, k):
        return b"$", self.get_reply(k, ("GET", k), b"$")

    def get_many(self, keys):
        return self.get_reply(keys[0], ("MGET", *keys), b"*")

    def close(self):
        for addr in list(self.conn):
            self.drop(addr)


def retry_reason(reply):
    if reply is None:
        return "disconnected_or_timeout"
    if reply[0] == b"-" and (code := reply[1].split(b" ", 1)[0]) in RETRY:
        return code.decode()
    return None


class Traffic:
    def __init__(self, dep, history, tags=TAGS, *, mixed=False, rate=None, workers=1):
        self.dep, self.history, self.tags, self.mixed = dep, history, tags, mixed
        self.rate, self.workers = rate, workers
        self.stop = threading.Event()
        self.evidence = Evidence()
        self.pool = ThreadPoolExecutor(max_workers=len(tags) * workers)
        self.futures = []

    def __enter__(self):
        self.stop.clear()
        for i, tag in enumerate(self.tags):
            put(self.dep, key(tag, "read-anchor"), b"anchor")
            for worker in range(self.workers):
                self.futures.append(self.pool.submit(self.load, i, tag, worker))
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.pool.shutdown()
        self.check()

    def check(self):
        for future in self.futures:
            if future.done():
                future.result()

    def load(self, i, tag, worker):
        anchor = key(tag, "read-anchor")
        generator = random.Random(i * 71 + worker)
        n = 0
        with self.history.open() as db, Router(self.dep) as route:
            try:
                while not self.stop.is_set():
                    cycle = time.monotonic()
                    write = not self.mixed or generator.randrange(10) == 0
                    if write:
                        self.write(route, db, i, tag, worker, n)
                    started = time.monotonic()
                    if not self.mixed or not write:
                        addr, reply, _ = route.attempt(anchor, ("GET", anchor))
                        if reply == (b"$", b"anchor"):
                            self.evidence.reply(i, "read", addr, started)
                        elif reason := retry_reason(reply):
                            self.evidence.failure(reason)
                        else:
                            raise ValueError(f"incorrect anchor read: {reply!r}")
                    n += 1
                    interval = self.workers * len(self.tags) / self.rate if self.rate else .02
                    self.stop.wait(max(0, cycle + interval - time.monotonic()))
            finally:
                route.close()

    def write(self, route, db, i, tag, worker, n):
        token = uuid4().hex
        k = key(tag, f"ack-{token}")
        value = bytes.fromhex(token)
        model_key, model_value, deadline = None, None, 0
        command, expected = ("SET", k, value), OK
        if self.mixed:
            model_key = key(tag, f"model-{worker}-{n % 31}")
            model_value = value * 64
            deadline = time.time_ns() // 1_000_000 + 60000 if n % 3 else 0
            command = ("EVAL", TRANSACTION, 2, k, model_key, value, model_value, deadline)
            expected = (b"$", b"recorded")
        started = time.monotonic()
        addr, reply, row = route.attempt(k, command, lambda target: self.history.intent(
            db, k, value, target, model_key, model_value, deadline))
        if reply == expected:
            self.history.finish(db, row, "ack")
            self.evidence.reply(i, "write", addr, started)
        elif reason := retry_reason(reply):
            if reply is not None and row is not None:
                self.history.finish(db, row, "rejected")
            self.evidence.failure(reason)
        else:
            raise ValueError(f"incorrect write reply: {reply!r}")


def put(dep, k, value):
    with Router(dep) as route:
        try:
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                _, reply, _ = route.attempt(k, ("SET", k, value))
                if reply == OK:
                    return
                if retry_reason(reply) is None:
                    raise ValueError(f"incorrect SET reply: {reply!r}")
                time.sleep(.03)
            raise TimeoutError(f"SET did not recover for {k}")
        finally:
            route.close()


class FenceProbe:
    """Direct, non-redirected unique writes, bracketed on the same endpoints."""

    def __init__(self, dep, indices):
        self.dep, self.indices = dep, indices
        self.stop = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=len(indices))
        self.futures = []

    def __enter__(self):
        self.futures = [self.pool.submit(self.watch, i) for i in self.indices]
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.pool.shutdown()
        for result in self.futures:
            result.result()

    def watch(self, i):
        dep = self.dep
        hits = [0, 0]
        with Router(dep) as direct:
            try:
                def try_write(j):
                    addr = dep.nodes[i][j]
                    token = uuid4().hex
                    k = key(TAGS[i], "fence-" + token)
                    try:
                        conn = direct.get_connection(addr)
                        conn.sock.settimeout(1)
                        reply = conn.command("SET", k, token, "PX", 60000)
                        if reply == OK:
                            hits[j] += 1
                            return True
                        if retry_reason(reply) is None:
                            raise ValueError(f"unexpected direct probe reply: {reply!r}")
                    except NETWORK_ERRORS:
                        direct.drop(addr)
                    return False

                while not self.stop.is_set():
                    for first in (0, 1):
                        if try_write(first) and try_write(1-first) and try_write(first):
                            raise RuntimeError(f"both endpoints accepted bracketed writes for shard {i}")
                    self.stop.wait(.035)
            finally:
                direct.close()
        return hits

    def observations(self):
        return {i: future.result() for i, future in zip(self.indices, self.futures, strict=True)}


def c_load(dep, shape, count, address, evidence):
    operation, clients, depth = shape
    anchor = key(TAGS[0], "c-anchor")
    value = data_value(931, 1024)
    put(dep, anchor, value)

    def worker(i):
        latency = defaultdict(list)
        k = key(TAGS[0], f"c-load-{i}")
        with dep.client(address, timeout=20) as conn:
            for offset in range(0, count, depth):
                group = []
                for n in range(offset, min(count, offset+depth)):
                    write = operation == "set" or operation == "mixed" and n % 10 == 0
                    group.append(("write", ("SET", k, value), OK) if write
                                 else ("read", ("GET", anchor), (b"$", value)))
                started = time.monotonic()
                conn.sock.sendall(b"".join(frame(*args) for _, args, _ in group))
                for kind, _, expected in group:
                    checked(conn.reply(), expected)
                    latency[kind].append((time.monotonic() - started) * 1000)
                    evidence.reply(0, kind, address, started)
            if operation != "get":
                checked(conn.command("GET", k), (b"$", value))
        return latency

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        series = list(pool.map(worker, range(clients)))
    elapsed = time.monotonic() - started
    combined = {kind: [v for worker_samples in series for v in worker_samples.get(kind, [])]
                for kind in ("read", "write")}
    return {"workload": operation, "clients": clients, "pipeline": depth, "commands": count * clients,
            "commands_per_second": round(count * clients / elapsed, 3), "seconds": elapsed,
            "latency_ms": {k: percentiles(v) for k, v in combined.items() if v},
            "incorrect_replies": 0, "errors": 0}

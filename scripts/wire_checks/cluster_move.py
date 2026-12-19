"""Offline slot transfers between three TLS shards with replicas."""

import argparse
from contextlib import ExitStack
import statistics
import tempfile
import time
from pathlib import Path

from tls_fixture import fixture

from .changes import effects, head, payload
from .cluster import LOCAL_RANGES, NODE_IDS, OK, SETTINGS, moved, refuse_open, slot_of, wait_for as until
from .replication import Gate, PASSWORD, fixed_port, kill, node_settings, wait_for
from .runner import Client, daemon, frame


RETRY = (b"-", b"TRYAGAIN Cluster slot is undergoing an offline transfer")
DEADLINE = 2_100_000_000_000


def command(client, *args):
    reply = client.command(*args)
    assert reply[0] != b"-", (args, reply)
    return reply


def seed(c, tag):
    def k(name):
        return tag + name
    for args in (
        ("SET", k(b"binary\0"), b"\0\xff", "PXAT", DEADLINE),
        ("SETBIT", k(b"bitmap"), 91, 1),
        ("PFADD", k(b"hll"), "one", "two"),
        ("HSET", k(b"hash"), "a", b"\0value", "b", "other"),
        ("HPEXPIREAT", k(b"hash"), DEADLINE, "FIELDS", 1, "a"),
        ("RPUSH", k(b"list"), "a", b"\xff", "c"),
        ("SADD", k(b"set"), "y", "z"),
        ("ZADD", k(b"sorted"), "-3.5", "x", 10, "y"),
        ("GEOADD", k(b"geo"), 20, 40, "where"),
        ("JSON.SET", k(b"json"), "$", '{"a":[1,2]}'),
        ("BF.ADD", k(b"bloom"), "member"),
        ("SIADD", k(b"int"), 4, 9),
        ("TDIGEST.CREATE", k(b"digest")),
        ("TDIGEST.ADD", k(b"digest"), 2, 9),
        ("TS.CREATE", k(b"ts")),
        ("TS.CREATE", k(b"rollup")),
        ("TS.CREATERULE", k(b"ts"), k(b"rollup"), "AGGREGATION", "sum", 10),
        ("TS.ADD", k(b"ts"), 1, 11),
        ("TS.ADD", k(b"ts"), 12, 2),
        ("XADD", k(b"stream"), "1-0", "a", b"\0value"),
        ("XGROUP", "CREATE", k(b"stream"), "group", 0),
        ("XREADGROUP", "GROUP", "group", "member", "STREAMS", k(b"stream"), ">"),
        ("SET", k(b"counter"), 0),
    ):
        command(c, *args)
    queries = [
        ("GET", k(b"binary\0")), ("PEXPIRETIME", k(b"binary\0")), ("GET", k(b"bitmap")),
        ("PFCOUNT", k(b"hll")), ("HGETALL", k(b"hash")),
        ("HPEXPIRETIME", k(b"hash"), "FIELDS", 2, "a", "b"),
        ("LRANGE", k(b"list"), 0, -1), ("SMEMBERS", k(b"set")),
        ("ZRANGE", k(b"sorted"), 0, -1, "WITHSCORES"), ("GEOPOS", k(b"geo"), "where"),
        ("JSON.GET", k(b"json")), ("BF.INFO", k(b"bloom")), ("BF.EXISTS", k(b"bloom"), "member"),
        ("SIRANGE", k(b"int"), 0, 100), ("TDIGEST.QUANTILE", k(b"digest"), 0, .5, 1),
        ("TS.RANGE", k(b"ts"), "-", "+"), ("TS.RANGE", k(b"rollup"), "-", "+"),
        ("XRANGE", k(b"stream"), "-", "+"), ("XPENDING", k(b"stream"), "group"),
        ("GET", k(b"counter")), ("CLUSTER", "GETKEYSINSLOT", slot_of(c, k(b"counter")), 100),
    ]
    return queries


def snapshot(client, queries):
    results = {}
    for args in queries:
        tag, value = command(client, *args)
        if args[0] in ("SMEMBERS",) or args[:2] == ("CLUSTER", "GETKEYSINSLOT"):
            value = sorted(value)
        results[args] = tag, value
    return results


def status(client, slot):
    tag, fields = command(client, "CLUSTERX", "MIGRATION", slot)
    assert tag == b"*" and len(fields) == 5
    return fields[0][1], fields[1][1], fields[2][1]


class ClusterFixture:
    def __init__(self, stack, root, partitions):
        tls, self.trust, ca = fixture(root)
        self.config = node_settings(tls, ca) | SETTINGS
        self.stack = stack
        self.root = root
        self.lifetimes = [None] * 6
        self.procs = [None] * 6
        self.listeners = [None] * 6
        self.addresses = [None] * 6
        self.clients = [None] * 6
        self.ids = NODE_IDS + ("d" * 40, "e" * 40, "f" * 40)
        for i in range(6):
            self.start(i)
        self.addresses = self.listeners.copy()
        self.gates = {}
        if partitions:
            for i in (0, 1):
                gate = stack.enter_context(Gate(self.listeners[i]))
                self.gates[i] = gate
                self.addresses[i] = gate.server_address
        description = self.description()
        for i, client in enumerate(self.clients):
            assert client.command("CLUSTERX", "SETNODEID", self.ids[i]) == OK
            assert client.command("CLUSTERX", "SETNODES", description, 1) == OK
        for i in range(3):
            assert self.clients[i + 3].command("REPLICAOF", *self.addresses[i]) == OK
            wait_for(self.clients[i], self.clients[i + 3])

    def description(self, moved_slots=()):
        # The fixture moves slots only from the first to the second primary.
        shifted = set(moved_slots)
        owners = [index for index, (start, end) in enumerate(LOCAL_RANGES) for _ in range(start, end + 1)]
        for slot in shifted:
            assert owners[slot] == 0
            owners[slot] = 1
        ranges = ["", "", ""]
        start = 0
        for end in range(1, len(owners) + 1):
            if end == len(owners) or owners[start] != owners[end]:
                ranges[owners[start]] += f" {start}-{end - 1}"
                start = end
        lines = [
            f"{self.ids[i]} {host} {port} master -{ranges[i]}"
            if i < 3 else f"{self.ids[i]} {host} {port} slave {self.ids[i - 3]}"
            for i, (host, port) in enumerate(self.addresses)
        ]
        return "\n".join(lines)

    def start(self, i):
        self.lifetimes[i] = self.stack.enter_context(ExitStack())
        port = fixed_port(self.listeners[i]) if self.listeners[i] else {}
        lifetimes = self.lifetimes[i]
        process, address = lifetimes.enter_context(daemon(self.root / f"node-{i}", **(self.config | port)))
        client = lifetimes.enter_context(Client(address, self.trust))
        assert client.command("AUTH", "operator", SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) == OK
        self.listeners[i], self.procs[i], self.clients[i] = address, process, client

    def kill(self, i):
        kill(self.procs[i])
        self.lifetimes[i].close()

    def restart(self, i):
        self.kill(i)
        self.start(i)

    def publish(self, slots, version):
        desc = self.description(slots)
        for client in self.clients:
            assert client.command("CLUSTERX", "SETNODES", desc, version) == OK


def normal_moves(cluster):
    source, target, observer, old_replica, new_replica, _ = cluster.clients
    samples = []
    slots = []
    keys = []
    for attempt in range(3):
        key = next(f"{{pause{n}}}key" for n in range(attempt * 100, attempt * 100 + 100)
                   if 0 <= slot_of(source, f"{{pause{n}}}") <= 5460 and slot_of(source, f"{{pause{n}}}") not in slots)
        slot = slot_of(source, key)
        assert source.command("SET", key, 41) == OK
        parts = [item for n in range(128) for item in (f"{key}:{n}", b"x" * 256)]
        assert source.command("MSET", *parts) == OK
        before = time.monotonic()
        assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1]) == OK
        fence_reply = time.monotonic()
        assert source.command("INCR", key) == RETRY
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0]) == OK
        activation_reply = time.monotonic()
        assert target.command("INCR", key) == (b":", 42)
        first_ack = time.monotonic()
        assert target.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 129)
        assert source.command("DBSIZE") == (b":", 0)
        assert target.command("DBSIZE") == (b":", 129 * (attempt + 1))
        assert target.command("RANDOMKEY")[1].startswith(b"{pause")
        assert target.command("MGET", *parts[::2]) == (b"*", [(b"$", b"x" * 256)] * 128)
        samples.append(((activation_reply - fence_reply) * 1000, (first_ack - before) * 1000))
        slots.append(slot)
        keys.append(key)
        cluster.publish(slots, attempt + 2)
        wait_for(target, new_replica)
        assert new_replica.command("READONLY") == OK
        assert new_replica.command("GET", key) == (b"$", b"42")
        assert new_replica.command("DBSIZE") == (b":", 129 * (attempt + 1))
        assert old_replica.command("READONLY") == OK
        assert old_replica.command("GET", key) == moved(slot, cluster.addresses[1])
        assert observer.command("GET", key) == moved(slot, cluster.addresses[1])
    assert [target.command("GET", key) for key in keys] == [(b"$", b"42")] * 3
    oversized = next(f"{{oversized{n}}}" for n in range(100) if slot_of(source, f"{{oversized{n}}}") < 5461)
    slot = slot_of(source, oversized)
    keys = [prefix + oversized.encode() for prefix in (b"a", b"m\0", b"m1", b"z")]
    source_other = b"b{bar}"
    target_other = next(f"b{{retained{n}}}" for n in range(100)
                        if 5461 <= slot_of(target, f"b{{retained{n}}}") <= 10922)
    assert source.command("SET", source_other, b"source only") == OK
    assert target.command("SET", target_other, b"target only") == OK
    values = [bytes([n]) * (768 * 1024) for n in range(len(keys))]
    for key, value in zip(keys, values):
        assert source.command("SET", key, value) == OK
    assert command(source, "CLUSTERX", "MIGRATE", slot, cluster.ids[1]) == OK
    for copied in range(1, len(keys)):
        # Use a new connection for each step. The position belongs to the transfer.
        with Client(cluster.listeners[1], cluster.trust) as step:
            assert step.command("AUTH", "operator", SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) == OK
            assert command(step, "CLUSTERX", "IMPORT", slot, cluster.ids[0], "STEP") == (b"+", b"CONTINUE")
        parts = (b"$", str(copied).encode())
        assert command(source, "CLUSTERX", "MIGRATION", slot, "PROGRESS") == (
            b"*", [(b"$", b"sealed"), parts, (b"$", None)],
        )
        assert command(target, "CLUSTERX", "MIGRATION", slot, "PROGRESS") == (
            b"*", [(b"$", b"receiving"), parts, (b":", copied)],
        )
        assert target.command("DBSIZE") == (b":", 388)
    assert command(target, "CLUSTERX", "IMPORT", slot, cluster.ids[0], "STEP") == OK
    assert source.command("GET", source_other) == (b"$", b"source only")
    assert target.command("GET", target_other) == (b"$", b"target only")
    for key, value in zip(keys, values):
        assert target.command("GET", key) == (b"$", value)
    cluster.publish([*slots, slot], 5)
    wait_for(target, new_replica)
    for key, value in zip(keys, values):
        assert new_replica.command("GET", key) == (b"$", value)
    print("cluster: offline pause ms from fence reply to activation reply", [round(row[0], 2) for row in samples])
    print(f"cluster: median {statistics.median(row[0] for row in samples):.2f} ms; seal request through first write ACK",
          [round(row[1], 2) for row in samples])


def captured_rows(client, start, stop):
    stream, first = start
    assert stop[0] == stream
    records = {}
    for offset in range(first, stop[1]):
        for key, value in effects(payload(client, stream, offset)):
            if not 0x10 <= key[0] <= 0x42 or key[0] == 0x40:
                continue
            if value is None:
                records.pop(key, None)
            else:
                records[key] = value
    return records


def fault_move(cluster, baseline=None):
    source, target, observer, old_replica, new_replica, _ = cluster.clients
    tag = b"{b}"
    key = tag + b"counter"
    slot = slot_of(source, key)
    source_start, target_start = head(source), head(target)
    queries = seed(source, tag)
    for index in range(4):
        wide = tag + f"wide{index}".encode()
        assert source.command("SET", wide, bytes([index]) * (400 * 1024)) == OK
        queries.append(("GET", wide))
    # Split one collection over multiple chunks as well as splitting roots.
    wide_hash = tag + b"zhash"
    for begin in range(0, 1500, 300):
        fields = [item for index in range(begin, begin + 300) for item in (f"f{index}", f"v{index}")]
        assert source.command("HSET", wide_hash, *fields) == (b":", 300)
    queries.append(("HGETALL", wide_hash))
    stable = snapshot(source, queries)
    expected_rows = captured_rows(source, source_start, head(source))
    assert expected_rows
    assert source.command("SET", "{bar}unrelated", "kept") == OK
    # Only the peer holding a durable prepared image can authorize release.
    with Client(cluster.listeners[0], cluster.trust) as blocked:
        assert blocked.command("AUTH", PASSWORD) == OK
        blocked.sock.sendall(frame("BLPOP", tag + b"parked", 10))
        def parked():
            tag_, lines = source.command("CLIENT", "LIST")
            return tag_ == b"$" and b"cmd=blpop" in lines
        until(parked)
        assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1]) == OK
        assert blocked.reply() == RETRY
    phase, transfer, version = status(source, slot)
    assert (phase, version) == (b"sealed", 2)
    assert source.command("INCR", key) == RETRY
    assert source.command("GET", key) == stable[("GET", key)]
    assert source.command("GET", "{bar}unrelated") == (b"$", b"kept")
    assert source.command("CLUSTERX", "SLOTRELEASE", slot, transfer)[0] == b"-"
    cluster.gates[0].cut()
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0])[0] == b"-"
    assert target.command("INCR", key) == moved(slot, cluster.addresses[0])
    assert source.command("GET", key) == (b"$", b"0")
    cluster.kill(0)
    if baseline:
        refuse_open(cluster.root / "node-0", cluster.config, b"Error: Format",
                    b"unknown or invalid Kvslate storage format", binary=baseline)
    cluster.start(0)
    cluster.restart(1)
    cluster.gates[0].resume()
    target = cluster.clients[1]
    source = cluster.clients[0]
    assert status(source, slot) == (b"sealed", transfer, 2)
    assert source.command("INCR", key) == RETRY
    assert snapshot(source, queries) == stable
    with cluster.gates[0].lock:
        cluster.gates[0].bytes_left = 64 * 1024
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "PREPARE")[0] == b"-"
    assert target.command("CLUSTERX", "MIGRATION", slot) == (b"$", None)
    cluster.gates[0].resume()

    wait_for(source, old_replica)
    with cluster.gates[0].lock:
        cluster.gates[0].bytes_left = 650 * 1024
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "PREPARE")[0] == b"-"
    assert status(target, slot) == (b"receiving", transfer, 2)
    assert target.command("DBSIZE") == (b":", 0)
    wait_for(target, new_replica)
    assert new_replica.command("DBSIZE") == (b":", 0)
    cluster.restart(0)
    cluster.restart(1)
    cluster.restart(4)
    source, target = cluster.clients[:2]
    new_replica = cluster.clients[4]
    assert status(source, slot) == (b"sealed", transfer, 2)
    assert status(target, slot) == (b"receiving", transfer, 2)
    cluster.gates[0].resume()

    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "PREPARE") == OK
    assert status(target, slot) == (b"prepared", transfer, 2)
    assert target.command("INCR", key) == RETRY
    cursor = b"0"
    while True:
        tag_, (cursor_reply, keys_reply) = command(target, "SCAN", cursor)
        assert tag_ == b"*" and keys_reply == (b"*", [])
        cursor = cursor_reply[1]
        if cursor == b"0":
            break
    assert target.command("KEYS", "*") == (b"*", [])
    assert target.command("RANDOMKEY") == (b"$", None)
    assert target.command("DBSIZE") == (b":", 0)
    assert target.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)
    cluster.gates[1].cut()
    assert source.command("CLUSTERX", "SLOTRELEASE", slot, transfer)[0] == b"-"
    assert source.command("GET", key) == (b"$", b"0")
    assert target.command("INCR", key) == RETRY
    cluster.gates[1].resume()
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    assert status(source, slot) == (b"sealed", transfer, 2)
    assert status(target, slot) == (b"prepared", transfer, 2)
    assert source.command("CLUSTERX", "SLOTRELEASE", slot, transfer) == OK
    assert source.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)
    assert source.command("INCR", key) == moved(slot, cluster.addresses[1])
    assert target.command("INCR", key) == RETRY

    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    assert status(source, slot) == (b"released", transfer, 2)
    assert status(target, slot) == (b"prepared", transfer, 2)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0]) == OK
    assert status(target, slot) == (b"active", transfer, 2)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0]) == OK
    copied_rows = captured_rows(target, target_start, head(target))
    changed = [row for row in copied_rows.keys() & expected_rows.keys() if copied_rows[row] != expected_rows[row]]
    assert copied_rows == expected_rows, (copied_rows.keys() - expected_rows.keys(),
                                          expected_rows.keys() - copied_rows.keys(), changed)
    assert snapshot(target, queries) == stable
    for args in (("FT._LIST",), ("FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "a", "TAG"),
                 ("FT.SEARCH", "idx", "*")):
        assert target.command(*args) == (b"-", b"ERR search commands are unsupported in Kvslate cluster mode")
    assert target.command("INCR", key) == (b":", 1)
    assert target.command("TS.ADD", tag + b"ts", 25, 6) == (b":", 25)
    tag_, rollup = target.command("TS.RANGE", tag + b"rollup", "-", "+")
    assert tag_ == b"*" and [point[1][0][1] for point in rollup] == [0, 10], rollup
    assert [float(point[1][1][1]) for point in rollup] == [11.0, 2.0], rollup
    cluster.publish([slot], 2)
    wait_for(target, new_replica)
    assert new_replica.command("READONLY") == OK
    assert new_replica.command("GET", key) == (b"$", b"1")
    assert observer.command("GET", key) == moved(slot, cluster.addresses[1])
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    assert status(source, slot) == (b"released", transfer, 2)
    assert status(target, slot) == (b"active", transfer, 2)
    assert target.command("GET", key) == (b"$", b"1")
    assert source.command("GET", key) == moved(slot, cluster.addresses[1])
    print("cluster: all type families, deadlines, rollup links and stream groups survive offline transfer and SIGKILL at each phase")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--baseline-binary", type=Path)
    options = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        cluster = ClusterFixture(stack, Path(directory), partitions=options.faults)
        if options.faults:
            fault_move(cluster, options.baseline_binary)
        else:
            normal_moves(cluster)


if __name__ == "__main__":
    main()

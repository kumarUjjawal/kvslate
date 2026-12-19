"""Static cluster wire contract. Run --faults and --clients for the local gates."""

import argparse
from binascii import crc_hqx
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import subprocess
import tempfile
import time
from uuid import uuid4

from .runner import ROOT, Client, DEFAULT_BINARY, admin, daemon, fixture_env, frame, published_container_address

OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
NIL = (b"$", None)
CROSSSLOT = (b"-", b"CROSSSLOT Keys in request don't hash to the same slot")
EXECABORT = (b"-", b"EXECABORT Transaction discarded because of previous errors.")
VERSION_ERROR = (b"-", b"ERR Invalid cluster version")
SETTINGS = {"KVSLATE_CLUSTER": "1", "KVSLATE_OPERATOR_PASSWORD": "fixture-cluster-operator"}
NODE_IDS = tuple(byte * 40 for byte in "abc")
LOCAL_RANGES = ((0, 5460), (5461, 10922), (10923, 16383))


def wait_for(check, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(.05)
    raise AssertionError("fixture condition did not become true")


def moved(slot, endpoint, kind="MOVED"):
    host, port = endpoint
    return b"-", f"{kind} {slot} {host}:{port}".encode()


def slot_of(client, key):
    tag, slot = client.command("CLUSTER", "KEYSLOT", key)
    assert tag == b":"
    return slot


def topology(ids, addresses, ranges):
    return "\n".join(
        f"{node} {host} {port} master - {start}-{end}"
        for node, (host, port), (start, end) in zip(ids, addresses, ranges, strict=True)
    )


@contextmanager
def reference(image_name, port, *command):
    pin = (ROOT / "scripts" / f"{image_name}-image").read_text().strip()
    name = f"kvslate-cluster-{image_name}-{uuid4().hex[:12]}"
    container = subprocess.check_output([
        "docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1::{port}",
        pin, *command,
    ], text=True).strip()
    try:
        address = published_container_address(container, port)
        ip = subprocess.check_output([
            "docker", "inspect", "-f", "{{.NetworkSettings.Networks.bridge.IPAddress}}", container,
        ], text=True).strip()

        def ready():
            try:
                with Client(address) as client:
                    return client.command("PING") == (b"+", b"PONG")
            except (OSError, AssertionError):
                return False

        wait_for(ready)
        with Client(address) as client:
            yield client, ip
    finally:
        subprocess.run(["docker", "stop", container], stdout=subprocess.DEVNULL, check=True)


def operator_pin():
    a, b, _ = NODE_IDS
    with reference("kvrocks", 6666, "--cluster-enabled", "yes") as (client, _):
        address = ("127.0.0.1", 6666), ("127.0.0.1", 6667)
        desc = topology((a, b), address, ((0, 8191), (8192, 16383)))
        assert client.command("CLUSTERX", "VERSION") == (b"$", b"-1")
        assert client.command("CLUSTERX", "MYID") == (b"$", b"")
        assert client.command("CLUSTERX", "SETNODEID", a) == OK
        assert client.command("CLUSTERX", "MYID") == (b"$", a.encode())
        assert client.command("CLUSTERX", "SETNODES", desc, 1) == OK
        assert client.command("CLUSTERX", "SETNODES", desc, 1) == OK
        assert client.command("CLUSTERX", "SETNODES", desc, 0) == VERSION_ERROR
        assert client.command("CLUSTERX", "SETSLOT", 0, "NODE", a, 2) == OK
        assert client.command("CLUSTERX", "SETSLOT", "1-2", "NODE", a, 3) == OK
        assert client.command("CLUSTERX", "SETSLOT", 0, "NODE", a, 3) == VERSION_ERROR
        assert client.command("CLUSTERX", "VERSION") == (b"$", b"3")
        assert client.command("CLUSTERX", "MIGRATE", 0, "d" * 40) == (
            b"-", b"ERR Can't find the destination node id",
        )
        assert client.command("CLUSTERX", "FLUSHSLOTS", 0) == OK
        assert client.command("CLUSTERX", "SETNODES", desc, 0, "FORCE") == OK
        assert client.command("CLUSTERX", "VERSION") == (b"$", b"0")
    print("cluster: pinned operator protocol")


def mapping(reply, protocol):
    tag, items = reply
    if protocol == 2:
        assert tag == b"*" and len(items) % 2 == 0, reply
        items = zip(items[::2], items[1::2])
    else:
        assert tag == b"%", reply
    items = list(items)
    assert all(key[0] == b"$" for key, _ in items), reply
    return {key[1]: value for key, value in items}


def text_reply(reply, protocol):
    tag, text = reply
    assert tag == (b"$" if protocol == 2 else b"="), reply
    if protocol == 3:
        assert text.startswith(b"txt:"), reply
        text = text[4:]
    return text


def discovery(client, ids, addresses, ranges, local, epoch=None):
    for protocol in (2, 3):
        hello = mapping(client.command("HELLO", protocol), protocol)
        assert hello[b"mode"] == (b"$", b"cluster"), hello
        assert client.command("CLUSTER", "MYID") == (b"$", ids[local].encode())
        tag, ranges_reply = client.command("CLUSTER", "SLOTS")
        assert tag == b"*" and len(ranges_reply) == len(ranges)
        for (range_tag, data), node, (host, port), (first, last) in zip(
            ranges_reply, ids, addresses, ranges, strict=True,
        ):
            assert range_tag == b"*" and data[:2] == [(b":", first), (b":", last)], data
            endpoint_tag, endpoint = data[2]
            assert endpoint_tag == b"*" and endpoint[:3] == [
                (b"$", host.encode()), (b":", port), (b"$", node.encode()),
            ], data
            assert endpoint[3][0] == (b"*" if protocol == 2 else b"%"), data
        tag, shards = client.command("CLUSTER", "SHARDS")
        assert tag == b"*" and len(shards) == len(ranges)
        observed = {}
        for item in shards:
            shard = mapping(item, protocol)
            slots = shard[b"slots"]
            nodes_tag, nodes = shard[b"nodes"]
            assert nodes_tag == b"*" and len(nodes) == 1
            node = mapping(nodes[0], protocol)
            assert node[b"role"] == (b"$", b"master"), node
            assert node[b"health"] == (b"$", b"online"), node
            assert node[b"replication-offset"][0] == b":", node
            assert node[b"ip"] == node[b"endpoint"], node
            observed[node[b"id"][1].decode()] = (slots, node[b"endpoint"], node[b"port"])
        for node, (host, port), (first, last) in zip(ids, addresses, ranges, strict=True):
            assert observed[node] == ((b"*", [(b":", first), (b":", last)]), (b"$", host.encode()), (b":", port))
        lines = text_reply(client.command("CLUSTER", "NODES"), protocol)
        rows = {line.split()[0].decode(): line.split()[1:] for line in lines.splitlines()}
        assert rows.keys() == set(ids)
        for i, (node, (host, port), (first, last)) in enumerate(zip(ids, addresses, ranges, strict=True)):
            fields = rows[node]
            assert fields[0].startswith(f"{host}:{port}@".encode()), fields
            assert fields[1] == (b"myself,master" if i == local else b"master"), fields
            assert fields[6:] == [b"connected", f"{first}-{last}".encode()], fields
            if epoch is not None:
                assert fields[5] == str(epoch).encode(), fields
        info = text_reply(client.command("CLUSTER", "INFO"), protocol)
        fields = dict(line.split(b":", 1) for line in info.splitlines())
        assert fields[b"cluster_state"] == b"ok" and fields[b"cluster_slots_ok"] == b"16384"
        assert fields[b"cluster_known_nodes"] == str(len(ids)).encode()
        if epoch is not None:
            assert fields[b"cluster_my_epoch"] == str(epoch).encode()
    client.command("HELLO", 2)


def slot_contract(client, peer_address):
    local, remote = b"{b}key\x00\xff", b"{a}key"
    slot = slot_of(client, local)
    other = slot_of(client, remote)
    for key in (b"", b"123456789", b"x{}", b"x{}{a}", b"x{\x00\xff}y", b"x{{a}}y", b"x{abc", b"\x00\xff"):
        candidate = key
        if b"{" in key:
            _, tag = key.split(b"{", 1)
            inside, end, _ = tag.partition(b"}")
            if end and inside:
                candidate = inside
        assert slot_of(client, key) == crc_hqx(candidate, 0) % 16384, key
    assert client.command("GET", remote) == moved(other, peer_address)
    assert client.command("MSET", local, "v", remote, "w") == CROSSSLOT
    for name in ("READONLY", "READWRITE", "ASKING"):
        assert client.command(name) == OK
    assert client.command("GET", remote) == moved(other, peer_address)
    assert client.command("SELECT", 0) == OK
    assert client.command("SELECT", 1) == (b"-", b"ERR SELECT is not allowed in cluster mode")
    assert client.command("SET", local, b"\xff\x00") == OK
    assert client.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 1)
    assert client.command("CLUSTER", "GETKEYSINSLOT", slot, 2) == (b"*", [(b"$", local)])
    assert client.command("CLUSTER", "GETKEYSINSLOT", slot, 0) == (b"*", [])
    assert client.command("CLUSTER", "COUNTKEYSINSLOT", -1) == (b"-", b"ERR Invalid slot")
    assert client.command("CLUSTER", "GETKEYSINSLOT", 16384, 0) == (
        b"-", b"ERR Invalid slot or number of keys",
    )
    assert client.command("DEL", local) == (b":", 1)
    assert client.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)
    assert client.command("MULTI") == OK
    assert client.command("SET", local, "v") == QUEUED
    assert client.command("SET", remote, "w") == moved(other, peer_address)
    assert client.command("EXEC") == EXECABORT
    assert client.command("GET", local) == NIL
    assert client.command("MULTI") == OK
    assert client.command("SET", local, "v") == QUEUED
    assert client.command("SET", "{bar}other", "w") == QUEUED
    assert client.command("EXEC") == CROSSSLOT
    assert client.command("GET", local) == NIL
    assert client.command("GET", "{bar}other") == NIL


def large_slot_contract(client):
    keys = [f"{{b}}scan:{index:05d}".encode() for index in range(4200)]
    slot = slot_of(client, keys[0])
    for first in range(0, len(keys), 400):
        batch = [item for key in keys[first:first + 400] for item in (key, b"value")]
        assert client.command("MSET", *batch) == OK
    count = client.command("CLUSTER", "COUNTKEYSINSLOT", slot)
    assert count == (b":", len(keys)), count
    assert client.command("CLUSTER", "GETKEYSINSLOT", slot, 4098) == (
        b"*", [(b"$", key) for key in keys[:4098]],
    )
    for first in range(0, len(keys), 400):
        assert client.command("DEL", *keys[first:first + 400]) == (b":", min(400, len(keys) - first))
    assert client.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)

    keys = [b"{b}" + bytes([65 + index]) * 450_000 for index in range(5)]
    for key in keys:
        assert client.command("SET", key, b"value") == OK
    assert client.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 5)
    assert client.command("CLUSTER", "GETKEYSINSLOT", slot, 5) == (
        b"*", [(b"$", key) for key in keys[:4]],
    )
    for key in keys:
        assert client.command("DEL", key) == (b":", 1)


def redis_pin():
    command = (
        "redis-server", "--cluster-enabled", "yes", "--save", "", "--appendonly", "no",
        "--cluster-node-timeout", "5000",
    )
    with reference("redis", 6379, *command) as (a, ip_a), reference("redis", 6379, *command) as (b, ip_b):
        ids = tuple(client.command("CLUSTER", "MYID")[1].decode() for client in (a, b))
        ranges = ((0, 8191), (8192, 16383))
        for client, (first, last) in zip((a, b), ranges, strict=True):
            assert client.command("CLUSTER", "ADDSLOTSRANGE", first, last) == OK
        assert a.command("CLUSTER", "MEET", ip_b, 6379) == OK
        wait_for(lambda: all(b"cluster_state:ok" in client.command("CLUSTER", "INFO")[1] for client in (a, b)))
        addresses = ((ip_a, 6379), (ip_b, 6379))
        discovery(a, ids, addresses, ranges, 0)
        slot_contract(a, addresses[1])
        local, imported, missing = "{b}local", "{b}imported", "{b}missing"
        slot = slot_of(a, local)
        assert a.command("SET", local, "on-source") == OK
        assert a.command("CLUSTER", "SETSLOT", slot, "MIGRATING", ids[1]) == OK
        assert b.command("CLUSTER", "SETSLOT", slot, "IMPORTING", ids[0]) == OK
        ask = moved(slot, addresses[1], "ASK")
        redirect = moved(slot, addresses[0])
        split = (b"-", b"TRYAGAIN Multiple keys request during rehashing of slot")

        assert a.command("SET", imported, "on-target") == ask
        assert b.command("SET", imported, "on-target") == redirect
        assert b.command("ASKING") == OK
        assert b.command("SET", imported, "on-target") == OK
        assert b.command("GET", imported) == redirect
        assert a.command("GET", local) == (b"$", b"on-source")
        assert a.command("GET", imported) == ask
        assert a.command("MGET", missing, imported) == ask
        assert a.command("MGET", local, imported) == split
        assert a.command("EVAL", "return 1", 2, local, imported) == split
        assert a.command("BLPOP", missing, 1) == ask
        for args, reply in (
            (("GET", imported), (b"$", b"on-target")),
            (("GET", local), NIL),
            (("MGET", local, imported), split),
            (("MGET", local, missing), split),
            (("BLPOP", missing, .01), (b"*", None)),
            (("EVAL", "return 1", 2, local, imported), split),
        ):
            assert b.command("ASKING") == OK
            assert b.command(*args) == reply
            assert b.command("GET", imported) == redirect

        assert a.command("MULTI") == OK
        assert a.command("GET", local) == QUEUED
        assert a.command("GET", imported) == ask
        assert a.command("EXEC") == EXECABORT
        assert b.command("ASKING") == OK
        assert b.command("MULTI") == OK
        assert b.command("GET", local) == QUEUED
        assert b.command("GET", imported) == QUEUED
        assert b.command("EXEC") == split
        assert b.command("MULTI") == OK
        assert b.command("ASKING") == QUEUED
        assert b.command("GET", imported) == redirect
        assert b.command("EXEC") == EXECABORT
    print("cluster: pinned Redis discovery, routing and one-shot ASK")


def install(client, index, desc):
    assert client.command("CLUSTERX", "VERSION") == (b"$", b"-1")
    assert client.command("GET", "key") == (b"-", b"CLUSTERDOWN Hash slot not served")
    assert client.command("CLUSTERX", "SETNODEID", NODE_IDS[index])[0] == b"-"
    assert client.command("AUTH", "operator", SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) == OK
    assert client.command("CLUSTERX", "SETNODEID", NODE_IDS[index]) == OK
    assert client.command("CLUSTERX", "SETNODES", desc, 1) == OK


@contextmanager
def three_shards():
    with tempfile.TemporaryDirectory() as root, ExitStack() as stack:
        paths = [Path(root) / name for name in ("one", "two", "three")]
        processes, addresses = zip(*(stack.enter_context(daemon(path, **SETTINGS)) for path in paths))
        clients = tuple(stack.enter_context(Client(address)) for address in addresses)
        desc = topology(NODE_IDS, addresses, LOCAL_RANGES)
        for index, client in enumerate(clients):
            install(client, index, desc)
        yield paths, processes, addresses, clients, desc


def cross_slot_families(client):
    a, b = "{b}target", "{a}other"
    vectors = [
        ("MGET", a, b), ("MSET", a, "x", b, "y"), ("MSETNX", a, "x", b, "y"),
        ("MSETEX", 2, a, "x", b, "y"), ("DEL", a, b), ("UNLINK", a, b),
        ("EXISTS", a, b), ("RENAME", a, b), ("RENAMENX", a, b), ("COPY", a, b),
        ("BITOP", "OR", a, b), ("PFCOUNT", a, b), ("PFMERGE", a, b),
        ("SMOVE", a, b, "member"), ("SDIFF", a, b), ("SINTER", a, b), ("SUNION", a, b),
        ("SINTERCARD", 2, a, b), ("SINTERSTORE", a, b), ("SDIFFSTORE", a, b), ("SUNIONSTORE", a, b),
        ("LMOVE", a, b, "LEFT", "RIGHT"), ("RPOPLPUSH", a, b), ("LMPOP", 2, a, b, "LEFT"),
        ("SORT", a, "STORE", b), ("BLPOP", a, b, 0), ("BRPOP", a, b, 0),
        ("BLMOVE", a, b, "LEFT", "RIGHT", 0), ("BRPOPLPUSH", a, b, 0),
        ("BLMPOP", 0, 2, a, b, "LEFT"), ("ZINTER", 2, a, b), ("ZUNION", 2, a, b),
        ("ZDIFF", 2, a, b), ("ZINTERCARD", 2, a, b), ("ZRANGESTORE", a, b, 0, 1),
        ("ZINTERSTORE", a, 1, b), ("ZUNIONSTORE", a, 1, b), ("ZDIFFSTORE", a, 1, b),
        ("ZMPOP", 2, a, b, "MIN"), ("BZMPOP", 0, 2, a, b, "MIN"),
        ("BZPOPMIN", a, b, 0), ("BZPOPMAX", a, b, 0),
        ("GEORADIUS", a, 0, 0, 100, "m", "STORE", b),
        ("GEORADIUSBYMEMBER", a, "point", 100, "m", "STOREDIST", b),
        ("GEOSEARCHSTORE", a, b, "FROMMEMBER", "point", "BYRADIUS", 100, "m"),
        ("XREAD", "STREAMS", a, b, 0, 0), ("XREADGROUP", "GROUP", "g", "c", "STREAMS", a, b, ">", ">"),
        ("JSON.MGET", a, b, "$"), ("JSON.MSET", a, "$", "1", b, "$", "2"),
        ("TDIGEST.MERGE", a, 1, b), ("TS.MADD", a, 1, 2, b, 3, 4),
        ("TS.CREATERULE", a, b, "AGGREGATION", "sum", 100),
        ("WATCH", a, b), ("EVAL", "return 1", 2, a, b), ("EVAL_RO", "return 1", 2, a, b),
        ("EVALSHA", "a" * 40, 2, a, b), ("FCALL", "noop", 2, a, b),
        ("SSUBSCRIBE", a, b),
    ]
    for args in vectors:
        result = client.command(*args)
        assert result == CROSSSLOT, (args, result)
    assert client.command("GET", a) == NIL
    assert client.command("MULTI") == OK
    assert client.command("SET", a, "partial") == QUEUED
    assert client.command("MSET", a, "x", b, "y") == CROSSSLOT
    assert client.command("EXEC") == EXECABORT
    script = "redis.call('SET',KEYS[1],'x'); redis.pcall('SET',ARGV[1],'y'); return 1"
    error = (b"-", b"ERR script attempted an undeclared key")
    assert client.command("EVAL", script, 1, a, b) == error
    assert client.command("GET", a) == NIL
    assert client.command("MULTI") == OK
    assert client.command("SET", a, "partial") == QUEUED
    assert client.command("EVAL", script, 1, a, b) == QUEUED
    assert client.command("EXEC") == error
    assert client.command("GET", a) == NIL
    library = (
        "#!lua name=cluster_check\nredis.register_function('cluster_call', "
        "function(keys, args) redis.call('SET',keys[1],'x'); "
        "redis.pcall('SET',args[1],'y'); return 1 end)"
    )
    assert client.command("FUNCTION", "LOAD", library) == (b"$", b"cluster_check")
    assert client.command("FCALL", "cluster_call", 1, a, b) == error
    assert client.command("GET", a) == NIL
    print(f"cluster: {len(vectors)} cross-slot vectors and atomic rejection")


def local_wire():
    with three_shards() as (_, _, addresses, clients, desc):
        a, b, c = clients
        discovery(a, NODE_IDS, addresses, LOCAL_RANGES, 0, epoch=1)
        slot_contract(a, addresses[2])
        large_slot_contract(a)
        cross_slot_families(a)
        tag, metadata = a.command("COMMAND", "INFO", "spublish", "cluster", "ft.search")
        assert tag == b"*"
        assert metadata[0][1][:2] == [(b"$", b"spublish"), (b":", 3)]
        assert metadata[1][1][0] == (b"$", b"cluster")
        assert metadata[2] == NIL
        assert a.command("COMMAND", "GETKEYS", "SPUBLISH", "ch", "msg") == (b"*", [(b"$", b"ch")])
        assert a.command("CLUSTERX", "SETNODES", desc, 0) == VERSION_ERROR
        assert a.command("CLUSTERX", "SETNODES", desc, 1) == OK
        changed = topology(NODE_IDS, addresses, ((0, 5459), (5460, 10922), (10923, 16383)))
        assert a.command("CLUSTERX", "SETNODES", changed, 2)[0] == b"-"
        assert a.command("CLUSTERX", "SETSLOT", "1-2", "NODE", NODE_IDS[0], 2) == OK
        assert a.command("CLUSTERX", "SETSLOT", 0, "NODE", NODE_IDS[0], 2) == VERSION_ERROR
        assert a.command("CLUSTERX", "SETNODES", desc, 3) == OK
        assert a.command("CLUSTERX", "VERSION") == (b"$", b"3")
        discovery(a, NODE_IDS, addresses, LOCAL_RANGES, 0, epoch=1)
        for args in (
            ("CLUSTERX", "MIGRATE", 0, NODE_IDS[1]), ("CLUSTERX", "FLUSHSLOTS", 0),
            ("CLUSTERX", "SETNODES", desc, 0, "FORCE"), ("REPLICAOF", *addresses[1]),
            ("NAMESPACE", "GET", "tenant"), ("FLUSHALL",), ("FT._LIST",),
            ("PUBLISH", "ch", "msg"), ("SUBSCRIBE", "ch"), ("SORT", "{b}key", "BY", "score:*"),
        ):
            assert a.command(*args)[0] == b"-", args
        channel = b"{b}channel"
        slot = slot_of(a, channel)
        assert b.command("SSUBSCRIBE", channel) == moved(slot, addresses[0])
        assert c.command("SPUBLISH", channel, "payload") == moved(slot, addresses[0])
        with Client(addresses[0]) as consumer:
            assert consumer.command("SSUBSCRIBE", channel) == (
                b"*", [(b"$", b"ssubscribe"), (b"$", channel), (b":", 1)],
            )
            assert a.command("SPUBLISH", channel, "payload") == (b":", 1)
            assert consumer.reply() == (b"*", [(b"$", b"smessage"), (b"$", channel), (b"$", b"payload")])
            consumer.command("SUNSUBSCRIBE", channel)
            consumer.command("HELLO", 3)
            assert consumer.command("SSUBSCRIBE", channel)[0] == b">"
            assert a.command("SPUBLISH", channel, "payload") == (b":", 1)
            assert consumer.reply() == (b">", [(b"$", b"smessage"), (b"$", channel), (b"$", b"payload")])
        key = "{b}wait"
        assert b.command("BLPOP", key, 0) == moved(slot, addresses[0])
        with Client(addresses[0]) as consumer:
            consumer.sock.sendall(frame("BLPOP", key, 3))
            assert a.command("LPUSH", key, "value") == (b":", 1)
            assert consumer.reply() == (b"*", [(b"$", key.encode()), (b"$", b"value")])
        assert a.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)
        assert a.command("HSET", "{b}hash", "field", "value") == (b":", 1)
        assert a.command("HPEXPIRE", "{b}hash", 0, "FIELDS", 1, "field") == (b"*", [(b":", 2)])
        assert a.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)
        for key in ("{b}first", "{b}second"):
            assert a.command("TS.CREATE", key) == OK
        assert a.command("TS.MADD", "{b}first", 1, 12, "{b}second", 2, 13) == (b"*", [(b":", 1), (b":", 2)])
    print("cluster: static topology, discovery, slot index and sharded Pub/Sub")


def refuse_open(path, settings, *messages, binary=DEFAULT_BINARY):
    result = subprocess.run(
        [binary], env=fixture_env(path, settings), capture_output=True, timeout=20,
    )
    assert result.returncode and b"READY" not in result.stdout, result.stdout
    assert any(message in result.stderr for message in messages), result.stderr


def fault_checks(baseline):
    with three_shards() as (paths, processes, addresses, clients, desc):
        probes = []
        for index, client in enumerate(clients):
            start, end = LOCAL_RANGES[index]
            tag = next(f"{{shard-{n}}}" for n in range(100) if start <= slot_of(client, f"{{shard-{n}}}") <= end)
            key = tag + "binary"
            absolute = 2_100_000_000_000
            assert client.command("SET", key, b"\xff\x00v", "PXAT", absolute) == OK
            assert client.command("HSET", tag + "hash", "first", b"\x00x", "second", "y") == (b":", 2)
            assert client.command("HPEXPIREAT", tag + "hash", absolute, "FIELDS", 1, "first") == (b"*", [(b":", 1)])
            assert client.command("XADD", tag + "stream", "5-0", "f", "v") == (b"$", b"5-0")
            assert client.command("XGROUP", "CREATE", tag + "stream", "g", 0) == OK
            assert client.command("XREADGROUP", "GROUP", "g", "c", "STREAMS", tag + "stream", ">")[0] == b"*"
            queries = [
                ("GET", key), ("PEXPIRETIME", key),
                ("HGETALL", tag + "hash"), ("HPEXPIRETIME", tag + "hash", "FIELDS", 1, "first"),
                ("XRANGE", tag + "stream", "-", "+"), ("XPENDING", tag + "stream", "g"),
                ("CLUSTER", "GETKEYSINSLOT", slot_of(client, key), 10),
                ("CLUSTER", "MYID"), ("CLUSTER", "NODES"),
            ]
            probes.append([(args, client.command(*args)) for args in queries])
            assert client.command("CLUSTERX", "SETNODES", desc, 4) == OK
        for process in processes:
            process.kill()
            assert process.wait(timeout=10) < 0
        for index, (path, endpoint) in enumerate(zip(paths, addresses, strict=True)):
            refuse_open(path, {}, b"cluster prefixes require KVSLATE_CLUSTER=1")
            if baseline:
                refuse_open(
                    path, {}, b"Error: Format", b"unknown or invalid Kvslate storage format", binary=baseline,
                )
            settings = {**SETTINGS, "KVSLATE_LISTEN": f"{endpoint[0]}:{endpoint[1]}"}
            with daemon(path, **settings) as (_, address), Client(address) as client:
                assert checkpoint_version(client) == b"4"
                for args, expected in probes[index]:
                    result = client.command(*args)
                    assert result == expected, (args, result, expected)
                assert client.command("AUTH", "operator", SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) == OK
                assert client.command("CLUSTERX", "SETNODES", desc, 3) == VERSION_ERROR
                assert client.command("CLUSTERX", "SETNODEID", "f" * 40)[0] == b"-"
            checkpoint = admin(path, {}, "checkpoint")
            refusal = subprocess.run(
                [DEFAULT_BINARY, "restore", checkpoint, "refused"],
                env=fixture_env(path, {}), capture_output=True, timeout=120,
            )
            assert refusal.returncode and b"restoring a cluster prefix as a writer is unsupported" in refusal.stderr

    with tempfile.TemporaryDirectory() as directory:
        data = Path(directory) / "source"
        rollback = Path(directory) / "rollback"
        rollback.mkdir()
        with daemon(data, binary=baseline or DEFAULT_BINARY) as (_, address), Client(address) as client:
            assert client.command("SET", "legacy", b"\xff\x00", "PXAT", 2_100_000_000_000) == OK
        refuse_open(data, SETTINGS, b"cluster activation requires an empty")
        checkpoint = admin(data, {}, "checkpoint")
        admin(data, {}, "restore", checkpoint, "kvslate", "--local-dir", str(rollback))
        with daemon(rollback, binary=baseline or DEFAULT_BINARY) as (_, address), Client(address) as client:
            assert client.command("GET", "legacy") == (b"$", b"\xff\x00")
            assert client.command("PTTL", "legacy")[1] > 0
    with tempfile.TemporaryDirectory() as directory:
        data = Path(directory) / "source"
        rollback = Path(directory) / "rollback"
        rollback.mkdir()
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("PING") == (b"+", b"PONG")
        checkpoint = admin(data, {}, "checkpoint")
        with daemon(data, **SETTINGS) as (_, address), Client(address) as client:
            assert checkpoint_version(client) == b"-1"
        admin(data, {}, "restore", checkpoint, "kvslate", "--local-dir", str(rollback))
        with daemon(rollback, binary=baseline or DEFAULT_BINARY) as (_, address), Client(address) as client:
            assert client.command("SET", "resumed", "ok") == OK
            assert client.command("GET", "resumed") == (b"$", b"ok")
    print("cluster: three SIGKILL reopens, stale topology, format activation and checkpoint rollback")


def checkpoint_version(client):
    tag, version = client.command("CLUSTERX", "VERSION")
    assert tag == b"$"
    return version


PYTHON_CLIENT = """
import os
from redis.cluster import RedisCluster

host, port = os.environ["KVSLATE_CLUSTER_TEST_ENDPOINT"].split(":")
keys = [f"cluster-py:{{{i}}}" for i in range(60)]
for protocol in (2, 3):
    with RedisCluster(host=host, port=int(port), protocol=protocol,
                      socket_connect_timeout=3, socket_timeout=5) as client:
        assert len(client.get_nodes()) == 3
        values = [b"\\x00\\xff" + key.encode() for key in keys]
        with client.pipeline() as pipeline:
            for key, value in zip(keys, values):
                pipeline.set(key, value)
            assert pipeline.execute() == [True] * len(keys)
            for key in keys:
                pipeline.get(key)
            assert pipeline.execute() == values
        with client.pipeline() as pipeline:
            for key in keys:
                pipeline.delete(key)
            assert pipeline.execute() == [1] * len(keys)
"""


GO_CLIENT = r"""
package main

import (
    "context"
    "fmt"
    "os"
    "time"

    "github.com/redis/go-redis/v9"
)

func run(ctx context.Context, protocol int) error {
    client := redis.NewClusterClient(&redis.ClusterOptions{
        Addrs: []string{os.Getenv("KVSLATE_CLUSTER_TEST_ENDPOINT")},
        Protocol: protocol,
        DialTimeout: 3*time.Second,
        ReadTimeout: 5*time.Second,
    })
    defer client.Close()
    ranges, err := client.ClusterSlots(ctx).Result()
    if err != nil { return err }
    if len(ranges) != 3 { return fmt.Errorf("got %d ranges", len(ranges)) }
    const total = 60
    keys := make([]string, total)
    pipe := client.Pipeline()
    for i := range keys {
        keys[i] = fmt.Sprintf("cluster-go:{%d}", i)
        pipe.Set(ctx, keys[i], "\xff\x00" + keys[i], 0)
    }
    if _, err = pipe.Exec(ctx); err != nil { return err }
    reads := make([]*redis.StringCmd, total)
    for i, key := range keys {
        reads[i] = pipe.Get(ctx, key)
    }
    if _, err = pipe.Exec(ctx); err != nil { return err }
    for i, read := range reads {
        if read.Val() != "\xff\x00" + keys[i] { return fmt.Errorf("value mismatch for %s", keys[i]) }
        pipe.Del(ctx, keys[i])
    }
    _, err = pipe.Exec(ctx)
    return err
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    for _, protocol := range []int{2, 3} {
        if err := run(ctx, protocol); err != nil { panic(err) }
    }
}
"""


def real_clients():
    with three_shards() as (_, _, addresses, _, _), tempfile.TemporaryDirectory() as data:
        host, port = addresses[0]
        env = {**os.environ, "KVSLATE_CLUSTER_TEST_ENDPOINT": f"{host}:{port}", "GOWORK": "off"}
        subprocess.run([
            "uv", "run", "--no-project", "--with", "redis==6.4.0", "python", "-c", PYTHON_CLIENT,
        ], env=env, check=True, timeout=120)
        path = Path(data)
        (path / "go.mod").write_text(
            "module kvslate-cluster-check\n\ngo 1.24.0\n\nrequire github.com/redis/go-redis/v9 v9.12.1\n"
        )
        (path / "main.go").write_text(GO_CLIENT)
        subprocess.run(["go", "run", "-mod=mod", "."], cwd=path, env=env, check=True, timeout=120)
    print("cluster: redis-py 6.4.0 and go-redis 9.12.1 on three shards in RESP2 and RESP3")


def redis_replica_pin():
    command = (
        "redis-server", "--cluster-enabled", "yes", "--save", "", "--appendonly", "no",
        "--repl-diskless-sync-delay", "0",
    )
    with reference("redis", 6379, *command) as (primary, host), reference("redis", 6379, *command) as (replica, peer):
        primary_id = primary.command("CLUSTER", "MYID")[1]
        replica_id = replica.command("CLUSTER", "MYID")[1]
        assert primary.command("CLUSTER", "ADDSLOTSRANGE", 0, 16383) == OK
        assert primary.command("CLUSTER", "MEET", peer, 6379) == OK
        wait_for(lambda: primary_id in replica.command("CLUSTER", "NODES")[1]
                 and b"cluster_state:ok" in primary.command("CLUSTER", "INFO")[1])
        assert replica.command("CLUSTER", "REPLICATE", primary_id) == OK
        wait_for(lambda: b"master_link_status:up" in replica.command("INFO", "replication")[1])
        key = "{replicated}key"
        slot = slot_of(primary, key)
        assert primary.command("SET", key, "value") == OK
        assert primary.command("WAIT", 1, 4000) == (b":", 1)
        wait_for(lambda: len(primary.command("CLUSTER", "SLOTS")[1][0][1]) == 4)
        assert replica.command("GET", key) == moved(slot, (host, 6379))
        assert replica.command("READONLY") == OK
        assert replica.command("GET", key) == (b"$", b"value")
        assert replica.command("SET", key, "denied") == moved(slot, (host, 6379))
        for protocol in (2, 3):
            assert mapping(replica.command("HELLO", protocol), protocol)[b"role"] == (b"$", b"replica")
            tag, ranges = primary.command("CLUSTER", "SLOTS")
            assert tag == b"*" and len(ranges) == 1
            assert [entry[1][2][1] for entry in ranges[0][1][2:]] == [primary_id, replica_id]
            tag, shards = replica.command("CLUSTER", "SHARDS")
            assert tag == b"*" and len(shards) == 1
            nodes = [mapping(node, protocol) for node in mapping(shards[0], protocol)[b"nodes"][1]]
            assert [node[b"role"][1] for node in nodes] == [b"master", b"replica"]
            assert nodes[1][b"health"] == (b"$", b"online")
            lines = text_reply(replica.command("CLUSTER", "NODES"), protocol).splitlines()
            row = next(line.split() for line in lines if line.startswith(replica_id))
            assert row[2:4] == [b"myself,slave", primary_id] and len(row) == 8
        assert replica.command("READWRITE") == OK
        assert replica.command("GET", key) == moved(slot, (host, 6379))
    print("cluster: pinned Redis replica discovery and connection routing")


def replica_checks(faults=False):
    from tls_fixture import fixture
    from .replication import node_settings, fixed_port, kill, wait_for as wait_replica, PASSWORD

    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        tls, trust, ca = fixture(root)
        config = node_settings(tls, ca) | SETTINGS
        ids = NODE_IDS + ("d" * 40, "e" * 40, "f" * 40)
        paths = [root / f"node-{i}" for i in range(len(ids))]
        lifetimes = [stack.enter_context(ExitStack()) for _ in ids]
        processes, addresses = zip(*(
            lifetime.enter_context(daemon(path, **config))
            for path, lifetime in zip(paths, lifetimes)
        ))
        clients = [stack.enter_context(Client(addr, trust)) for addr in addresses]
        primaries = topology(NODE_IDS, addresses[:3], LOCAL_RANGES)
        replicas = "\n".join(
            f"{child} {host} {port} slave {parent}"
            for child, (host, port), parent in zip(ids[3:], addresses[3:], NODE_IDS)
        )
        description = f"{primaries}\n{replicas}"
        for i, client in enumerate(clients):
            assert client.command("AUTH", PASSWORD) == OK
            assert client.command("AUTH", "operator", SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) == OK
            assert client.command("CLUSTERX", "SETNODEID", ids[i]) == OK
            if i < 3:
                assert client.command("CLUSTERX", "SETNODES", primaries, 1) == OK
            assert client.command("CLUSTERX", "SETNODES", description, 2) == OK
        keys = []
        for i, (start, end) in enumerate(LOCAL_RANGES):
            primary, follower = clients[i], clients[i + 3]
            key = next(f"copy-{{r{n}}}" for n in range(100) if start <= slot_of(primary, f"copy-{{r{n}}}") <= end)
            keys.append(key)
            slot = slot_of(primary, key)
            assert follower.command("REPLICAOF", *addresses[(i + 1) % 3])[0] == b"-"
            assert primary.command("REPLICAOF", *addresses[(i + 1) % 3])[0] == b"-"
            denied = primary.command("REPLCONF", "KVSLATE-ID", ids[i], ids[(i + 1) % 3 + 3])
            assert denied[0] == b"-", denied
            assert primary.command("REPLCONF", "KVSLATE-ID")[0] == b"-"
            assert primary.command("SET", key, b"\0\xff", "PXAT", 2_100_000_000_000) == OK
            assert follower.command("GET", key) == moved(slot, addresses[i])
            assert follower.command("REPLICAOF", *addresses[i]) == OK
            wait_replica(primary, follower)
            for protocol in (2, 3):
                hello = mapping(follower.command("HELLO", protocol), protocol)
                assert hello[b"role"] == (b"$", b"replica")
                assert follower.command("GET", key) == moved(slot, addresses[i])
                assert follower.command("READONLY") == OK
                assert follower.command("GET", key) == (b"$", b"\0\xff")
                assert follower.command("PEXPIRETIME", key) == (b":", 2_100_000_000_000)
                assert follower.command("SET", key, "denied") == moved(slot, addresses[i])
                assert follower.command("SPUBLISH", key, "msg") == moved(slot, addresses[i])
                assert follower.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 1)
                tag, ranges = follower.command("CLUSTER", "SLOTS")
                assert tag == b"*" and len(ranges) == 3
                endpoints = ranges[i][1][2:]
                assert [entry[1][2][1] for entry in endpoints] == [ids[i].encode(), ids[i + 3].encode()]
                tag, shards = follower.command("CLUSTER", "SHARDS")
                assert tag == b"*" and len(shards) == 3
                nodes = [mapping(item, protocol) for item in mapping(shards[i], protocol)[b"nodes"][1]]
                assert [node[b"role"][1] for node in nodes] == [b"master", b"replica"]
                assert nodes[1][b"health"] == (b"$", b"online")
                lines = text_reply(follower.command("CLUSTER", "NODES"), protocol).splitlines()
                row = next(line.split() for line in lines if line.startswith(ids[i + 3].encode()))
                assert row[2:4] == [b"myself,slave", ids[i].encode()] and len(row) == 8, row
                assert follower.command("READWRITE") == OK
                assert follower.command("GET", key) == moved(slot, addresses[i])
            follower.command("HELLO", 2)
            assert follower.command("REPLICAOF", "NO", "ONE")[0] == b"-"
            assert primary.command("APPEND", key, "tail") == (b":", 6)
            wait_replica(primary, follower)
        if faults:
            key = keys[0]
            kill(processes[0])
            lifetimes[0].close()
            assert clients[3].command("READONLY") == OK
            assert clients[3].command("GET", key) == (b"$", b"\0\xfftail")
            assert clients[3].command("DEL", key) == moved(slot_of(clients[3], key), addresses[0])
            kill(processes[3])
            lifetimes[3].close()
            _, address = stack.enter_context(daemon(paths[3], **(config | fixed_port(addresses[3]))))
            with Client(address, trust) as restarted:
                assert restarted.command("AUTH", PASSWORD) == OK
                assert restarted.command("READONLY") == OK
                assert restarted.command("GET", key) == (b"$", b"\0\xfftail")
                assert restarted.command("CLUSTERX", "VERSION") == (b"$", b"2")
                other = keys[1]
                assert restarted.command("GET", other) == moved(slot_of(restarted, other), addresses[1])
    print("cluster: TLS replica binding, discovery, READONLY/READWRITE and durable replica visibility")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--clients", action="store_true")
    parser.add_argument("--baseline-binary", type=Path)
    options = parser.parse_args()
    operator_pin()
    redis_pin()
    local_wire()
    replica_checks(options.faults)
    if options.faults:
        redis_replica_pin()
        fault_checks(options.baseline_binary)
    if options.clients:
        real_clients()

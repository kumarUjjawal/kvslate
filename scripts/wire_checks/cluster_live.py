"""Qualify live copy, bounded catch-up and fenced slot ownership."""

import argparse
from contextlib import ExitStack
from pathlib import Path
import tempfile
import time

from .changes import head
from .cluster import NIL, OK, moved, slot_of, wait_for
from .cluster_move import ClusterFixture, DEADLINE, captured_rows, seed, snapshot, status
from .runner import Client, frame
from .replication import PASSWORD, wait_for as wait_replica

LIVE_RETRY = (b"-", b"TRYAGAIN Cluster slot is undergoing a live transfer")


def cursor(client, slot):
    kind, value = client.command("CLUSTERX", "MIGRATION", slot)
    assert kind == b"*" and len(value) == 5, value
    return int(value[4][1])


def prepare(target, slot, source):
    def attempt():
        reply = target.command("CLUSTERX", "IMPORT", slot, source, "LIVE", "PREPARE")
        if reply in (LIVE_RETRY, (b"-", b"TRYAGAIN Kvslate is removing a prior slot copy")):
            return False
        assert reply == OK, reply
        return True

    wait_for(attempt)


def live_move(cluster, large=False, faults=False):
    source, target, observer = cluster.clients[:3]
    tag = b"{b}"
    key = tag + b"counter"
    slot = slot_of(source, key)
    source_start, target_start = head(source), head(target)
    queries = seed(source, tag)
    old_key = tag + b"delete-me"
    assert source.command("SET", old_key, "old") == OK
    extra = []
    if large or faults:
        extra = [tag + f"payload-{i}".encode() for i in range(48)]
        for part in extra:
            size = 12 * 1024 if large else 32 * 1024
            assert source.command("SET", part, b"\x00\xff" * size) == OK
        queries.extend(("GET", part) for part in extra)
        # A large TLS reply can reach the socket's write limit. Each prepare
        # reads a fresh image with no subsequent request on that peer connection.
        for _ in range(12 if large else 0):
            assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
            prepare(target, slot, cluster.ids[0])
            assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "ABORT") == OK
    start = time.monotonic()
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    _, token, _ = status(source, slot)
    assert source.command("INCR", key) == (b":", 1)
    assert target.command("INCR", key) == moved(slot, cluster.addresses[0])
    if faults:
        cluster.gates[0].cut()
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE")[0] == b"-"
        assert source.command("INCR", key) == (b":", 2)
        cluster.restart(0)
        source = cluster.clients[0]
        cluster.gates[0].resume()
        assert status(source, slot) == (b"copying", token, 2)
    if faults:
        wait_replica(source, cluster.clients[3])
        with cluster.gates[0].lock:
            cluster.gates[0].bytes_left = 650 * 1024
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE")[0] == b"-"
        assert status(target, slot) == (b"receiving", token, 2)
        assert target.command("DBSIZE") == (b":", 0)
        wait_replica(target, cluster.clients[4])
        assert cluster.clients[4].command("DBSIZE") == (b":", 0)
        cluster.restart(0)
        cluster.restart(1)
        source, target = cluster.clients[:2]
        assert source.command("GET", key) == (b"$", b"2")
        assert status(target, slot) == (b"receiving", token, 2)
        cluster.gates[0].resume()
    prepare(target, slot, cluster.ids[0])
    assert status(target, slot) == (b"catching-up", token, 2)
    assert target.command("GET", key) == moved(slot, cluster.addresses[0])
    assert target.command("SCAN", 0) == (b"*", [(b"$", b"0"), (b"*", [])])
    before_catch = cursor(target, slot)
    future = (1 << 64) - 1
    assert source.command("CLUSTERX", "SLOTLIVEFENCE", slot, token, future) == (b"$", b"restart")

    assert source.command("HSET", tag + b"hash", "a", b"\xffafter", "binary\x00", b"c\x00") == (b":", 1)
    # HSET clears a previous field deadline.
    assert source.command("HPEXPIREAT", tag + b"hash", DEADLINE - 1, "FIELDS", 1, "a") == (
        b"*", [(b":", 1)],
    )
    assert source.command("DEL", old_key) == (b":", 1)
    assert source.command("SET", tag + b"new", b"after-copy", "PXAT", DEADLINE) == OK
    assert source.command("XADD", tag + b"stream", "2-0", "v", "after") == (b"$", b"2-0")
    assert source.command("XREADGROUP", "GROUP", "group", "member", "STREAMS", tag + b"stream", ">")[0] == b"*"
    assert source.command("XACK", tag + b"stream", "group", "1-0") == (b":", 1)
    assert source.command("RPUSH", tag + b"list", "after") == (b":", 4)
    assert source.command("SADD", tag + b"set", "additional") == (b":", 1)
    assert source.command("ZREM", tag + b"sorted", "y") == (b":", 1)
    assert source.command("JSON.SET", tag + b"json", "$.a", "[2,3,4]") == OK
    if faults:
        cluster.gates[0].cut()
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE")[0] == b"-"
        cluster.restart(0)
        cluster.restart(1)
        source, target = cluster.clients[:2]
        assert cursor(target, slot) == before_catch
        cluster.gates[0].resume()
    prepare(target, slot, cluster.ids[0])
    catch_end = cursor(target, slot)
    assert catch_end >= before_catch + 11, (before_catch, catch_end)

    assert source.command("INCR", key)[0] == b":"
    queries.extend([("GET", old_key), ("GET", tag + b"new"), ("PEXPIRETIME", tag + b"new")])
    values = snapshot(source, queries)
    expected = captured_rows(source, source_start, head(source))
    # A stale or premature route cannot transfer authority.
    assert source.command("CLUSTERX", "SETNODES", cluster.description([slot]), 2)[0] == b"-"
    assert target.command("CLUSTERX", "SETNODES", cluster.description([slot]), 2)[0] == b"-"

    with Client(cluster.listeners[0], cluster.trust) as blocked:
        assert blocked.command("AUTH", PASSWORD) == OK
        blocked.sock.sendall(frame("BLPOP", tag + b"missing", 5))
        wait_for(lambda: b"cmd=blpop" in source.command("CLIENT", "LIST")[1])
        # Watch the durable fence reply independently of staging and route publication.
        fence_request = time.monotonic()
        kind, tail = source.command("CLUSTERX", "SLOTLIVEFENCE", slot, token, catch_end)
        assert kind == b"$" and tail not in (b"restart", None), tail
        fence_reply = time.monotonic()
        assert blocked.reply() == LIVE_RETRY
    assert source.command("INCR", key) == LIVE_RETRY
    assert source.command("GET", key) == values[("GET", key)]
    assert source.command("CLUSTERX", "SLOTRELEASE", slot, token)[0] == b"-"
    if faults:
        cluster.gates[0].cut()
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE")[0] == b"-"
        cluster.restart(0)
        cluster.restart(1)
        source, target = cluster.clients[:2]
        cluster.gates[0].resume()
        assert status(source, slot) == (b"sealed", token, 2)
        assert source.command("INCR", key) == LIVE_RETRY
        assert source.command("CLUSTERX", "SLOTLIVEFENCE", slot, token, catch_end) == (b"$", tail)
        cluster.gates[1].cut()
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE")[0] == b"-"
        assert status(target, slot) == (b"prepared", token, 2)
        assert target.command("INCR", key) == LIVE_RETRY
        cluster.gates[1].resume()
        assert source.command("CLUSTERX", "SLOTRELEASE", slot, token) == OK
        assert source.command("INCR", key) == moved(slot, cluster.addresses[1])
        assert target.command("INCR", key) == LIVE_RETRY
        cluster.restart(0)
        cluster.restart(1)
        source, target = cluster.clients[:2]
        fence_reply = time.monotonic()

    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == OK
    activation = time.monotonic()
    assert status(target, slot) == (b"active", token, 2)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == OK
    assert source.command("GET", key) == moved(slot, cluster.addresses[1])
    assert snapshot(target, queries) == values
    assert captured_rows(target, target_start, head(target)) == expected
    assert target.command("CLUSTER", "COUNTKEYSINSLOT", slot)[1] == len(values[("CLUSTER", "GETKEYSINSLOT", slot, 100)][1])
    assert source.command("CLUSTERX", "ABORT", slot, token)[0] == b"-"
    assert observer.command("GET", key) == moved(slot, cluster.addresses[0])
    cluster.publish([slot], 2)
    assert observer.command("GET", key) == moved(slot, cluster.addresses[1])
    if faults:
        new_replica = cluster.clients[4]
        wait_replica(target, new_replica)
        assert new_replica.command("READONLY") == OK
        assert snapshot(new_replica, queries) == values
        assert cluster.clients[3].command("GET", key) == moved(slot, cluster.addresses[1])
        cluster.restart(1)
        assert snapshot(cluster.clients[1], queries) == values
        print("live cluster: durable phase recovery and exact row comparison")
    else:
        print(f"live cluster: {len(extra)} additional keys, {24 * len(extra)} KiB payload,"
              f" total {(activation - start) * 1e3:.2f} ms,"
              f" fence request to activation {(activation - fence_request) * 1e3:.2f} ms,"
              f" fence reply to activation {(activation - fence_reply) * 1e3:.2f} ms")


def abort_and_restart(cluster):
    source, target = cluster.clients[:2]
    key = b"{b}counter"
    slot = slot_of(source, key)
    assert source.command("SET", key, 0) == OK
    draft = b"{b}draft"
    for begin in range(0, 1500, 300):
        pairs = [item for field in range(begin, begin + 300) for item in (f"f{field:04d}", "draft")]
        assert source.command("HSET", draft, *pairs) == (b":", 300)
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    prepare(target, slot, cluster.ids[0])
    assert source.command("INCR", key) == (b":", 1)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "ABORT") == OK
    assert target.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert source.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert source.command("HDEL", draft, "f1499") == (b":", 1)
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    prepare(target, slot, cluster.ids[0])
    start = cursor(target, slot)
    for value in range(2, 4103):
        source.sock.sendall(frame("INCR", key))
        assert source.reply() == (b":", value)
    assert head(source)[1] > start + 4096
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE") == (
        b"-", b"ERR live slot change history expired; transfer aborted",
    )
    assert source.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert target.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    prepare(target, slot, cluster.ids[0])
    assert cursor(target, slot) == head(source)[1]
    assert source.command("INCR", key) == (b":", 4103)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == OK
    assert target.command("INCR", key) == (b":", 4104)
    assert target.command("HGET", draft, "f1499") == NIL
    assert target.command("HLEN", draft) == (b":", 1499)
    print("live cluster: operator abort, capture eviction, and snapshot restart")


def split_change_record(cluster):
    source, target = cluster.clients[:2]
    slot = slot_of(source, "{b}")
    keys = [b"{b}" + b"\0" * 400_000, b"{b}another"]
    values = [b"long key", b"another key"]
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    prepare(target, slot, cluster.ids[0])
    first = cursor(target, slot)
    # Escaping doubles the first physical key, so this one legal request
    # produces a capture record that needs multiple catch-up parts.
    pairs = [item for pair in zip(keys, values) for item in pair]
    reply = source.command("MSET", *pairs)
    assert reply == OK, reply
    final = head(source)[1]
    assert final == first + 1
    prepare(target, slot, cluster.ids[0])
    assert cursor(target, slot) == first
    assert target.command("DBSIZE") == (b":", 0)
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    assert cursor(target, slot) == first
    prepare(target, slot, cluster.ids[0])
    assert cursor(target, slot) == final
    assert target.command("DBSIZE") == (b":", 0)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == OK
    for key, value in zip(keys, values):
        assert target.command("GET", key) == (b"$", value)
    print("live cluster: split a single capture record and resumed from the saved effect")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    for case in (("faults", "abort") if args.faults else ("small", "large", "split")):
        with tempfile.TemporaryDirectory() as root, ExitStack() as stack:
            cluster = ClusterFixture(stack, Path(root), partitions=case == "faults")
            if case == "abort":
                abort_and_restart(cluster)
            elif case == "split":
                split_change_record(cluster)
            else:
                live_move(cluster, large=case == "large", faults=case == "faults")


if __name__ == "__main__":
    main()

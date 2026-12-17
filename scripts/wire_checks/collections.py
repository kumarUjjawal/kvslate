from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import select
import socket
import tempfile
from threading import Barrier

from . import lists, scans, sets, zsets
from .runner import Client, compare, daemon, frame, reference


def small_reads_under_load(address, client):
    members = [(b"$", str(i).encode()) for i in range(10)]
    values = [value for _, value in members]
    pairs = [part for value in values for part in (value, value)]
    scores = [part for value in values for part in (0, value)]
    assert client.command("HSET", "small-hash", *pairs) == (b":", 10)
    assert client.command("RPUSH", "small-list", *values) == (b":", 10)
    assert client.command("SADD", "small-set", *values) == (b":", 10)
    assert client.command("ZADD", "small-zset", *scores) == (b":", 10)
    medium = [(b"$", str(i).encode()) for i in range(256)]
    assert client.command("RPUSH", "medium-list", *(value for _, value in medium)) == (b":", 256)
    commands = (
        (("HGETALL", "small-hash"), [part for member in members for part in (member, member)]),
        (("LRANGE", "small-list", 0, -1), members),
        (("SMEMBERS", "small-set"), members),
        (("ZRANGE", "small-zset", 0, -1), members),
    )

    def read_concurrently():
        with ExitStack() as stack, ThreadPoolExecutor(max_workers=16) as workers:
            peers = [stack.enter_context(Client(address)) for _ in range(16)]
            start = Barrier(len(peers))

            def read(peer):
                start.wait()
                for _ in range(20):
                    for args, expected in commands:
                        tag, reply = peer.command(*args)
                        assert tag == b"*", (args, tag, reply)
                        assert (sorted(reply) if args[0] == "SMEMBERS" else reply) == expected, args

            list(workers.map(read, peers))

    value = b"x" * 900_000
    for i in range(1, 13):
        assert client.command("RPUSH", "stalled-list", value) == (b":", i)
    large = frame("LRANGE", "stalled-list", 0, -1)
    with Client(address) as left, Client(address) as right, Client(address) as waiting:
        for stalled in (left, right):
            stalled.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
            stalled.sock.sendall(large)
            assert stalled.reader.readline() == b"*12\r\n"
        waiting.sock.sendall(large + frame("PING"))
        read_concurrently()
        assert client.command("LRANGE", "medium-list", 0, -1) == (b"*", medium)
        assert not select.select([waiting.sock], [], [], 0)[0]
        left.sock.shutdown(socket.SHUT_RDWR)
        assert waiting.reply() == (b"*", [(b"$", value)] * 12)
        assert waiting.reply() == (b"+", b"PONG")
    read_concurrently()


def seed_large_reads(client):
    members = [f"{i:016d}".encode() for i in range(4100)]
    for offset in range(0, len(members), 500):
        batch = members[offset:offset + 500]
        assert client.command("RPUSH", "large-list", *batch) == (b":", offset + len(batch))
        assert client.command("SADD", "large-set", *batch) == (b":", len(batch))
        fields = [part for member in batch for part in (member, member)]
        scores = [part for member in batch for part in (0, member)]
        assert client.command("HSET", "large-hash", *fields) == (b":", len(batch))
        assert client.command("ZADD", "large-zset", *scores) == (b":", len(batch))


def large_reads(actual, redis, protocol):
    for command in (
        ("LRANGE", "large-list", 0, -1),
        ("LINDEX", "large-list", -1),
        ("LPOS", "large-list", "0000000000004099"),
        ("SMEMBERS", "large-set"),
        ("SMISMEMBER", "large-set", "0000000000004099", "missing"),
        ("HGETALL", "large-hash"),
        ("ZRANGE", "large-zset", 0, -1),
        ("ZRANGE", "large-zset", "+", "-", "BYLEX", "REV"),
        ("ZRANK", "large-zset", "0000000000004099"),
        ("ZCOUNT", "large-zset", "-inf", "+inf"),
    ):
        expected = redis.command(*command)
        result = actual.command(*command)
        assert result[0] == expected[0], (command, result[0], expected[0])
        if command[0] == "SMEMBERS" or command[0] == "HGETALL" and protocol == 3:
            assert sorted(result[1]) == sorted(expected[1]), command
        elif command[0] == "HGETALL":
            actual_pairs = dict(zip(result[1][::2], result[1][1::2], strict=True))
            expected_pairs = dict(zip(expected[1][::2], expected[1][1::2], strict=True))
            assert actual_pairs == expected_pairs, command
        else:
            assert result == expected, command


def direct_writes(client):
    count = (b":", 4100)
    assert client.command("COPY", "large-list", "large-copy") == (b":", 1)
    assert client.command("RENAME", "large-copy", "large-renamed") == (b"+", b"OK")
    assert client.command("LREM", "large-renamed", 0, "0000000000000000") == (b":", 1)
    assert client.command("LTRIM", "large-list", -1, -1) == (b"+", b"OK")
    assert client.command("SUNIONSTORE", "large-union", "large-set") == count
    tag, members = client.command("SPOP", "large-union", 4100)
    assert tag == b"~" and len(set(members)) == 4100
    assert client.command("ZUNIONSTORE", "large-zunion", 1, "large-zset") == count
    assert client.command("ZREMRANGEBYSCORE", "large-zunion", "-inf", "+inf") == count
    tag, members = client.command("ZPOPMIN", "large-zset", 4100)
    assert tag == b"*" and members[-1] == (b"*", [(b"$", b"0000000000004099"), (b",", 0.0)])
    assert len(members) == 4100


def large_pipeline(client):
    ok, queued = (b"+", b"OK"), (b"+", b"QUEUED")
    limit = (b"-", b"ERR Kvslate response exceeds its size limit")
    value = b"x" * 720_000
    for i in range(1, 4):
        assert client.command("RPUSH", "wide-list", value) == (b":", i)
    read = frame("LRANGE", "wide-list", 0, -1)
    client.sock.sendall(read + frame("PING"))
    assert client.reply() == (b"*", [(b"$", value)] * 3)
    assert client.reply() == (b"+", b"PONG")
    client.sock.sendall(frame("MULTI") + read + frame("EXEC"))
    assert [client.reply() for _ in range(3)] == [ok, queued, (b"*", [limit])]
    script = "local r=redis.pcall('LRANGE',KEYS[1],0,-1);return r.err"
    assert client.command("EVAL", script, 1, "wide-list") == (b"$", limit[1])


def collections():
    families = (sets, lists, zsets)
    with tempfile.TemporaryDirectory() as data, reference() as ref:
        with daemon(data) as (writer, address), Client(address) as actual, Client(ref) as redis:
            for family in (sets, lists, scans, zsets):
                compare(actual, redis, family.VECTORS)
            scans.bounded(actual)
            lists.bounded(actual)
            small_reads_under_load(address, actual)
            for client in (actual, redis):
                seed_large_reads(client)
            large_reads(actual, redis, 2)
            for client in (actual, redis):
                assert client.command("HELLO", 3)[0] == b"%"
            for family in families:
                compare(actual, redis, family.RESP3)
            large_reads(actual, redis, 3)
            large_pipeline(actual)
            direct_writes(actual)
            writer.kill()
            writer.wait()
        with daemon(data) as (_, address), Client(address) as client:
            for family in families:
                family.reopened(client)
            assert client.command("LLEN", "large-renamed") == (b":", 4099)
            assert client.command("LINDEX", "large-renamed", 0) == (b"$", b"0000000000000001")
            assert client.command("LINDEX", "large-list", 0) == (b"$", b"0000000000004099")
            for key in ("large-zset", "large-zunion", "large-union", "large-copy"):
                assert client.command("EXISTS", key) == (b":", 0)
    count = len(scans.VECTORS) + sum(len(family.VECTORS) + len(family.RESP3) for family in families)
    print(f"collections: {count} typed differential cases, work limits, and durable reopen passed")

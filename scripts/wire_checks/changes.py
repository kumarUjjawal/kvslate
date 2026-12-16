"""Resolve changes through the serving engine and replay after process loss."""

import argparse
import random
import struct
import subprocess
import tempfile
import time
from pathlib import Path

from .runner import Client, DEFAULT_BINARY, admin, daemon, fixture_env, frame
from .waiters import OK, QUEUED, parked

SETTINGS = dict(KVSLATE_CHANGE_CAPTURE="1", KVSLATE_OPERATOR_PASSWORD="capture-operator",
                KVSLATE_FLUSH_MS="5", KVSLATE_PASSWORD="capture-default")
DIAG = "KVSLATE.CHANGES"
RESYNC = (b"-", b"RESYNC full snapshot required")
SCRIPT = b"-- unique invocation marker\nreturn redis.call('INCR', KEYS[1])"
LIB = b"#!lua name=capture\nredis.register_function('capture_add', function(keys, args) return redis.call('INCRBY', keys[1], args[1]) end)"
LIB_KEEP = b"#!lua name=keep\nredis.register_function('kept', function(keys, args) return redis.call('GET', keys[1]) end)"


def query(c, *args):
    result = c.command(*args)
    assert result[0] != b"-", (args, result)
    return result[1]


def authenticate(c):
    assert c.command("AUTH", SETTINGS["KVSLATE_PASSWORD"]) == OK


def operator(c):
    assert c.command("AUTH", "operator", SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) == OK


def head(c):
    tag, values = c.command(DIAG, "HEAD")
    assert tag == b"*" and len(values) == 2, (tag, values)
    return values[0][1], int(values[1][1])


def payload(c, stream, offset):
    headers = query(c, DIAG, "READ", stream, offset, 1)
    assert len(headers) == 1 and int(headers[0][1][0][1]) == offset, headers
    return b"".join(query(c, DIAG, "PAGE", stream, offset, page)
                    for page in range(headers[0][1][2][1]))


def effects(record):
    assert record[:1] == b"\x01"
    position = 1
    key = b""
    while position < len(record):
        shared, suffix, length = struct.unpack_from(">III", record, position)
        position += 12
        key = key[:shared] + record[position:position + suffix]
        position += suffix
        value = None
        if length != 0xffffffff:
            value = record[position:position + length]
            assert len(value) == length
            position += length
        yield key, value
    assert position == len(record)


def one(c, *args):
    stream, before = head(c)
    result = c.command(*args)
    assert result[0] != b"-", (args, result)
    assert head(c) == (stream, before + 1), (args, before, head(c))
    return result, payload(c, stream, before)


def topology(c, address):
    query(c, "NAMESPACE", "ADD", "capture-tenant", "capture-token")
    with Client(address) as tenant:
        assert tenant.command("AUTH", "capture-token") == OK
        assert c.command("SET", "cross-tenant", "move") == OK
        assert c.command("MOVEX", "cross-tenant", "capture-token") == (b":", 1)
        assert tenant.command("GET", "cross-tenant") == (b"$", b"move")
        assert tenant.command("FLUSHDB") == OK
    query(c, "NAMESPACE", "SET", "capture-tenant", "rotated")
    query(c, "NAMESPACE", "DEL", "capture-tenant")
    query(c, "NAMESPACE", "ADD", "retained", "retained-token")
    with Client(address) as tenant:
        assert tenant.command("AUTH", "retained-token") == OK
        assert tenant.command("SET", "scoped", "before-flushall") == OK
        assert c.command("FLUSHALL") == OK
        assert tenant.command("GET", "scoped") == (b"$", None)
        assert tenant.command("SET", "scoped", "after-flushall") == OK
    assert c.command("SET", "cross-db", "moves") == OK
    assert c.command("MOVE", "cross-db", 2) == (b":", 1)
    assert c.command("SELECT", 2) == OK
    assert c.command("COPY", "cross-db", "copied", "DB", 3) == (b":", 1)
    assert c.command("RENAME", "cross-db", "renamed") == OK
    dump = query(c, "DUMP", "renamed")
    assert c.command("RESTORE", "restored", 2100000000000, dump, "ABSTTL") == OK
    assert c.command("SELECT", 0) == OK


def scripts_and_exec(c, peer):
    stream, first = head(c)
    assert c.command("MULTI") == OK
    assert c.command("SET", "from-exec", "41") == QUEUED
    assert c.command("EVAL", SCRIPT, 1, "from-exec") == QUEUED
    assert c.command("HGET", "from-exec", "f") == QUEUED
    tag, replies = c.command("EXEC")
    assert tag == b"*" and replies[:2] == [OK, (b":", 42)] and replies[2][0] == b"-", replies
    assert head(c) == (stream, first + 1)
    record = payload(c, stream, first)
    assert b"unique invocation marker" not in record and b"42" in record
    assert c.command("WATCH", "from-exec") == OK
    assert peer.command("SET", "from-exec", "modified") == OK
    stream, first = head(c)
    assert c.command("MULTI") == OK
    assert c.command("SET", "discarded", "no") == QUEUED
    assert c.command("EXEC") == (b"*", None)
    assert head(c) == (stream, first)

    result, record = one(c, "FUNCTION", "LOAD", LIB)
    assert result == (b"$", b"capture") and LIB in record
    result, record = one(c, "FCALL", "capture_add", 1, "function-value", 3)
    assert result == (b":", 3) and LIB not in record and b"function-value" in record
    result, record = one(c, "EVAL", SCRIPT, 1, "function-value")
    assert result == (b":", 4) and SCRIPT not in record
    blob = query(c, "FUNCTION", "DUMP")
    assert one(c, "FUNCTION", "DELETE", "capture")[0] == OK
    assert one(c, "FUNCTION", "RESTORE", blob)[0] == OK
    assert one(c, "FUNCTION", "FLUSH")[0] == OK
    assert one(c, "FUNCTION", "LOAD", LIB_KEEP)[0] == (b"$", b"keep")

    stream, first = head(c)
    assert c.command("EVAL", "redis.call('SET', KEYS[1], 'before-error'); error('stop')",
                     1, "script-partial")[0] == b"-"
    assert head(c) == (stream, first + 1)
    assert c.command("GET", "script-partial") == (b"$", b"before-error")
    query(c, "SCRIPT", "LOAD", SCRIPT)
    assert head(c) == (stream, first + 1)


def waiters(c, other):
    parked(other, ("BLPOP", "blocked-list", 0))
    assert c.command("RPUSH", "blocked-list", "first", "remaining") == (b":", 2)
    assert other.reply() == (b"*", [(b"$", b"blocked-list"), (b"$", b"first")])

    parked(other, ("BZPOPMIN", "blocked-zset", 0))
    assert c.command("ZADD", "blocked-zset", 1, "first", 2, "remaining") == (b":", 2)
    assert other.reply() == (b"*", [(b"$", b"blocked-zset"), (b"$", b"first"), (b"$", b"1")])

    assert c.command("XGROUP", "CREATE", "stream", "group", "0", "MKSTREAM") == OK
    parked(other, ("XREADGROUP", "GROUP", "group", "consumer", "BLOCK", 0, "STREAMS", "stream", ">"))
    query(c, "XADD", "stream", "*", "field", "value")
    assert other.reply()[0] == b"*"
    assert query(c, "XPENDING", "stream", "group")[0] == (b":", 1)
    query(c, "XGROUP", "CREATECONSUMER", "stream", "group", "other")
    assert c.command("XADD", "explicit-stream", "99-0", "x", "y") == (b"$", b"99-0")
    assert c.command("XGROUP", "CREATE", "explicit-stream", "g", 0) == OK
    query(c, "XREADGROUP", "GROUP", "g", "member", "STREAMS", "explicit-stream", ">")
    assert c.command("XACK", "explicit-stream", "g", "99-0") == (b":", 1)


def expire(c):
    query(c, "SET", "swept-key", "expired")
    query(c, "HSET", "swept-hash", "expired", "v", "surviving", "w")
    query(c, "RPUSH", "reclaimed-list", "one", "two")
    stream, first = head(c)
    query(c, "UNLINK", "reclaimed-list")
    now = time.time_ns() // 1_000_000
    assert c.command("PEXPIREAT", "swept-key", now + 140) == (b":", 1)
    assert c.command("HPEXPIREAT", "swept-hash", now + 140, "FIELDS", 1, "expired") == (b"*", [(b":", 1)])
    root_expired = field_expired = reclaimed = False
    for _ in range(80):
        _, end = head(c)
        for offset in range(first, end):
            for row, value in effects(payload(c, stream, offset)):
                if value is None:
                    root_expired |= row.startswith(b"\x10") and b"swept-key" in row
                    field_expired |= row.startswith(b"\x20") and b"swept-hash" in row and b"expired" in row
                    reclaimed |= row.startswith(b"\x20") and b"reclaimed-list" in row
        if root_expired and field_expired and reclaimed:
            break
        first = end
        time.sleep(.025)
    assert root_expired and field_expired and reclaimed
    assert c.command("EXISTS", "swept-key") == (b":", 0)
    assert c.command("HGETALL", "swept-hash") == (b"*", [(b"$", b"surviving"), (b"$", b"w")])


def seeded(c, rng, count):
    commands = [
        lambda i: ("INCRBY", f"counter:{i % 4}", rng.randrange(1, 80)),
        lambda i: ("HSET", "hash", rng.randbytes(3), rng.randbytes(8)),
        lambda i: ("LPUSH", "list", rng.randbytes(8)),
        lambda i: ("SADD", "set", rng.randbytes(4)),
        lambda i: ("ZADD", "zset", rng.randrange(-90, 90), rng.randbytes(5)),
        lambda i: ("JSON.SET", "json", "$", f'{{"i":{i}}}'),
        lambda i: ("BF.ADD", "bloom", rng.randbytes(8)),
        lambda i: ("SIADD", "integers", rng.randrange(2048)),
        lambda i: ("TDIGEST.ADD", "td", rng.randrange(42)),
        lambda i: ("TS.ADD", "series", "*", rng.randrange(1000), "ON_DUPLICATE", "LAST"),
    ]
    for i in range(count):
        query(c, *commands[i % len(commands)](i))


def recovery(binary):
    rng = random.Random(772309)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, binary=binary, **SETTINGS) as (_, addr), Client(addr) as c, Client(addr) as peer:
            authenticate(c)
            authenticate(peer)
            assert c.command(DIAG, "HEAD")[0] == b"-"
            operator(c)
            stream, start = head(c)
            assert start == 1
            assert c.command(DIAG, "REGISTER", "verify", stream, start) == OK
            scripts_and_exec(c, peer)
            topology(c, addr)
            waiters(c, peer)
            expire(c)
            big = rng.randbytes(140_000)
            start = head(c)[1]
            assert c.command("SET", b"large\0", big, "PXAT", 2100000000000) == OK
            end = head(c)[1]
            assert any(big in payload(c, stream, offset) for offset in range(start, end))
            query(c, "TDIGEST.CREATE", "td")
            seeded(c, rng, 60)
            query(c, "SPOP", "set", 2)
            query(c, "SETBIT", "bitmap", 100, 1)
            query(c, "PFADD", "hll", "hello", "world")
            query(c, "GEOADD", "geo", -1.2, 2.3, "place")
            query(c, "TS.CREATE", "raw")
            query(c, "TS.CREATE", "rollup")
            query(c, "TS.CREATERULE", "raw", "rollup", "AGGREGATION", "sum", 10)
            query(c, "TS.ADD", "raw", 3, 1.25)
            query(c, "TS.ADD", "raw", 6, 2.5)
            query(c, "TS.ADD", "raw", 12, 1)
            assert c.command("TS.GET", "rollup") == (b"*", [(b"*", [(b":", 0), (b",", 3.75)])])
            assert c.command("SET", "known", "acknowledged") == OK
            assert c.command(DIAG, "REGISTER", "durable-ack", stream, head(c)[1]) == OK

        for cut in range(4):
            with daemon(data, binary=binary, **SETTINGS) as (proc, addr), Client(addr) as c:
                operator(c)
                assert c.command(DIAG, "CONSUMER", "verify") == (b"*", [(b"$", stream), (b"$", b"1")])
                assert c.command("GET", "known") == (b"$", b"acknowledged")
                assert c.command("SET", f"ack:{cut}", "stable") == OK
                _, acknowledged = head(c)
                assert c.command(DIAG, "ACK", "durable-ack", stream, acknowledged) == OK
                # Kill at seeded cuts while a pipelined tail may still be
                # applying or flushing. Replies from that tail are uncertain.
                c.sock.sendall(b"".join(frame("INCR", f"tail:{cut}:{i % 5}") for i in range(60)))
                time.sleep(rng.uniform(.0001, .021))
                proc.kill()
                assert proc.wait(timeout=15) == -9
            with daemon(data, binary=binary, **SETTINGS) as (_, addr), Client(addr) as c:
                operator(c)
                observed_stream, next_offset = head(c)
                assert observed_stream == stream and next_offset >= acknowledged
                assert c.command(DIAG, "CONSUMER", "durable-ack") == (
                    b"*", [(b"$", stream), (b"$", str(acknowledged).encode())]
                )
                assert c.command("GET", f"ack:{cut}") == (b"$", b"stable")
                assert c.command("PEXPIRETIME", b"large\0") == (b":", 2100000000000)
                assert c.command("SET", f"after:{cut}", "continues") == OK

        result = admin(data, SETTINGS, "verify-changes", "replayed", binary=binary)
        assert int(result.split()[1]) >= 100, result
        checkpoint = admin(data, SETTINGS, "checkpoint", binary=binary)
        point = admin(data, SETTINGS, "checkpoint-position", checkpoint, binary=binary)
        checkpoint_stream, checkpoint_next = point.split()
        assert checkpoint_stream.encode() == stream
        with daemon(data, binary=binary, **SETTINGS) as (_, addr), Client(addr) as c:
            operator(c)
            assert head(c) == (stream, int(checkpoint_next))
            assert c.command(DIAG, "REGISTER", "bootstrap", stream, checkpoint_next) == OK
            assert c.command("SET", "after-checkpoint", "tail") == OK
            assert b"after-checkpoint" in payload(c, stream, int(checkpoint_next))
            assert c.command(DIAG, "ACK", "bootstrap", stream, int(checkpoint_next) + 1) == OK
            assert c.command(DIAG, "DROP", "bootstrap") == OK
        assert admin(data, SETTINGS, "restore", checkpoint, "restored", binary=binary).startswith("restored ")
        restored = dict(SETTINGS, KVSLATE_LOCAL_PREFIX="restored")
        with daemon(data, binary=binary, **restored) as (_, addr), Client(addr) as c:
            operator(c)
            restored_stream, next_offset = head(c)
            assert restored_stream != stream and next_offset == 1
            assert c.command("GET", "after-checkpoint") == (b"$", None)
            assert c.command("GET", "known") == (b"$", b"acknowledged")
        replayed = dict(SETTINGS, KVSLATE_LOCAL_PREFIX="replayed", KVSLATE_CHANGE_CAPTURE="0")
        with daemon(data, binary=binary, **replayed) as (_, addr), Client(addr) as c:
            authenticate(c)
            assert c.command("FCALL", "kept", 1, "known") == (b"$", b"acknowledged")
            assert c.command("GET", b"large\0") == (b"$", big)
            assert c.command("XINFO", "GROUPS", "stream")[0] == b"*"
    print(f"change capture: {result}, four SIGKILL cuts and checkpoint continuation")


def upgrade(binary, baseline):
    off = dict(SETTINGS, KVSLATE_CHANGE_CAPTURE="0")
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, binary=baseline or binary, **off) as (_, addr), Client(addr) as c:
            authenticate(c)
            assert c.command("SET", "legacy", "unchanged", "PXAT", 2100000000000) == OK
            assert c.command(DIAG, "HEAD") == (
                b"-", b"ERR unknown command" if baseline else
                b"ERR KVSLATE.CHANGES requires KVSLATE_CHANGE_CAPTURE=1",
            )
        checkpoint = admin(data, off, "checkpoint", binary=binary)
        with daemon(data, binary=binary, **SETTINGS) as (proc, addr), Client(addr) as c:
            operator(c)
            stream, start = head(c)
            assert start == 1
            assert c.command("GET", "legacy") == (b"$", b"unchanged")
            assert c.command("SET", "new", "retained") == OK
            _, next_offset = head(c)
            proc.kill()
            assert proc.wait(timeout=15) == -9
        if baseline:
            old = subprocess.run([baseline], env=fixture_env(data, off), capture_output=True, timeout=20)
            assert old.returncode != 0 and b"format" in old.stderr.lower() and b"READY" not in old.stdout, old
        with daemon(data, binary=binary, **off) as (_, addr), Client(addr) as c:
            authenticate(c)
            assert c.command("GET", "new") == (b"$", b"retained")
            assert c.command("SET", "off-write", "requires-bootstrap") == OK
        with daemon(data, binary=binary, **SETTINGS) as (_, addr), Client(addr) as c:
            operator(c)
            new_stream, next_start = head(c)
            assert new_stream != stream and next_start == next_offset
            assert c.command(DIAG, "READ", stream, next_offset, 1) == RESYNC
            assert c.command("GET", "off-write") == (b"$", b"requires-bootstrap")
            assert c.command("PEXPIRETIME", "legacy") == (b":", 2100000000000)
        assert admin(data, off, "restore", checkpoint, "rollback", binary=binary).startswith("restored ")
        rollback = dict(off, KVSLATE_LOCAL_PREFIX="rollback")
        with daemon(data, binary=baseline or binary, **rollback) as (_, addr), Client(addr) as c:
            authenticate(c)
            assert c.command("GET", "legacy") == (b"$", b"unchanged")
            assert c.command("PEXPIRETIME", "legacy") == (b":", 2100000000000)
            assert c.command("GET", "new") == (b"$", None)
    print("change capture: upgrade, switch discontinuity and checkpoint rollback passed"
          + (" with the pre-capture daemon" if baseline else ""))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=DEFAULT_BINARY)
    parser.add_argument("--baseline-binary", type=Path)
    args = parser.parse_args()
    recovery(args.binary.resolve())
    upgrade(args.binary.resolve(), args.baseline_binary and args.baseline_binary.resolve())

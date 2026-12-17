import tempfile
import time

from .runner import Client, daemon, frame, reference


OK = (b"+", b"OK")


def expiry_and_unlink(address, implementation):
    rocks = implementation == "kvrocks"
    key = b"expiry\x00\xff"
    with Client(address) as client, Client(address) as other:
        for protocol in (2, 3):
            assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            assert client.command("EXPIRETIME", key) == (b":", -2)
            assert client.command("UNLINK", key) == (b":", 0)
            assert client.command("HSET", key, b"\x00", b"\xff") == (b":", 1)
            assert client.command("EXPIRETIME", key) == (b":", -1)
            client.sock.sendall(
                frame("PEXPIREAT", key, 2000000000499)
                + frame("EXPIRETIME", key)
                + frame("PEXPIREAT", key, 2000000000500)
                + frame("EXPIRETIME", key)
                + frame("UNLINK", key, key, "missing")
            )
            assert [client.reply() for _ in range(5)] == [
                (b":", 1), (b":", 2000000000), (b":", 1),
                (b":", 2000000000 if rocks else 2000000001),
                (b":", 2 if rocks else 1),
            ]
            assert client.command("WATCH", key) == OK
            assert client.command("MULTI") == OK
            for args in [("SET", key, "v"), ("EXPIREAT", key, 2000000000),
                         ("EXPIRETIME", key), ("UNLINK", key)]:
                assert client.command(*args) == (b"+", b"QUEUED")
            assert client.command("EXEC") == (b"*", [OK, (b":", 1), (b":", 2000000000), (b":", 1)])
            assert other.command("SET", key, "old") == OK
            assert client.command("WATCH", key) == OK
            assert other.command("UNLINK", key) == (b":", 1)
            assert client.command("MULTI") == OK
            assert client.command("SET", key, "new") == (b"+", b"QUEUED")
            abort_tag = b"_" if protocol == 3 else (b"$" if rocks else b"*")
            assert client.command("EXEC") == (abort_tag, None)
            assert client.command("EXPIRETIME", key) == (b":", -2)
            for name in ("expiretime", "unlink"):
                error = b"ERR wrong number of arguments"
                if not rocks:
                    error += f" for '{name}' command".encode()
                assert client.command(name) == (b"-", error)


def unlink_reopen():
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            expiry_and_unlink(address, server)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            expiry_and_unlink(address, "kvslate")
            with Client(address) as client, Client(address) as oversized:
                assert client.command("HSET", "retired", "old", "stale") == (b":", 1)
                # A separate socket lets the decoder reject the oversized frame and close.
                assert oversized.command("UNLINK", "retired", *([b"x"] * 1023))[0] == b"-"
                assert client.command("HGET", "retired", "old") == (b"$", b"stale")
                assert client.command("UNLINK", "retired", *([b"x"] * 1022)) == (b":", 1)
                assert client.command("HSET", "retired", "new", "survives") == (b":", 1)
                assert client.command("SET", "deadline", "v", "PXAT", 2000000000500) == OK
                proc.kill()
                proc.wait()
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("HGETALL", "retired") == (b"*", [(b"$", b"new"), (b"$", b"survives")])
            assert client.command("EXPIRETIME", "deadline") == (b":", 2000000001)
    print("keys: EXPIRETIME and UNLINK checked against both pins, at the frame limit and after SIGKILL")


def expiry_reopen():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            with Client(address) as client:
                assert client.command("SET", "restart-ttl", "v", "PX", 60000) == (b"+", b"OK")
                assert client.command("SET", "restart-expired", "v", "PX", 150) == (b"+", b"OK")
                proc.kill()
                proc.wait()
        time.sleep(0.2)
        with daemon(data) as (_, address), Client(address) as client:
            tag, remaining = client.command("PTTL", "restart-ttl")
            assert tag == b":" and 0 < remaining < 60000
            assert client.command("GET", "restart-expired") == (b"$", None)
    print("keys: TTL replay passed")
    unlink_reopen()


def setup_operator(client):
    assert client.command("AUTH", "operator", "keyspace-test-secret") == OK


OPERATOR = {"KVSLATE_OPERATOR_PASSWORD": "keyspace-test-secret", "KVSLATE_POINT_READ_SLOTS": "2"}
KEY = b"key\x00\xff"
QUEUED = (b"+", b"QUEUED")


def keyspace_transcript(address, implementation):
    rocks = implementation == "kvrocks"
    with Client(address) as client, Client(address) as other:
        if implementation == "kvslate":
            assert other.command("FLUSHALL")[0] == b"-"
            setup_operator(client)
            setup_operator(other)
        for protocol in (2, 3):
            assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            null = (b"_" if protocol == 3 else b"$", None)
            empty_random = (b"$", b"") if rocks else null
            for name in ("FLUSHDB", "FLUSHALL"):
                assert client.command(name) == OK
                assert client.command(name, "SYNC") == (
                    (b"-", b"ERR wrong number of arguments") if rocks else OK
                )
                assert client.command(name, "ASYNC") == (
                    (b"-", b"ERR wrong number of arguments") if rocks else OK
                )
                assert client.command(name, "unknown")[0] == b"-"
            assert client.command("RANDOMKEY") == empty_random
            client.sock.sendall(frame("SET", KEY, "v") + frame("RANDOMKEY"))
            assert [client.reply(), client.reply()] == [OK, (b"$", KEY)]
            assert client.command("DBSIZE", "SCAN") == (
                (b"-", b"ERR wrong number of arguments for 'dbsize' command")
                if implementation == "redis" else OK
            )
            deadline = time.monotonic() + 5
            while (count := client.command("DBSIZE")) != (b":", 1):
                assert rocks and time.monotonic() < deadline, count
                time.sleep(0.02)
            tag, info = client.command("INFO", "keyspace")
            assert tag == (b"$" if protocol == 2 else b"=")
            assert b"keys=1,expires=0,avg_ttl=0" in info, (implementation, info)
            assert client.command("DBSIZE", "invalid")[0] == b"-"
            assert client.command("RANDOMKEY", KEY)[0] == b"-"
            assert client.command("WATCH", KEY) == OK
            assert client.command("MULTI") == OK
            for args in (("DBSIZE",), ("FLUSHDB",), ("RANDOMKEY",)):
                assert client.command(*args) == QUEUED
            assert client.command("EXEC") == (
                b"*",
                [(b":", 1), (b"-", b"ERR Not implemented: DeleteRange unsupported in WriteBatchWithIndex"),
                 (b"$", KEY)] if rocks else [(b":", 1), OK, empty_random],
            )
            assert client.command("SET", KEY, "v") == OK
            assert client.command("WATCH", KEY) == OK
            assert other.command("FLUSHALL") == OK
            assert client.command("MULTI") == OK
            assert client.command("GET", KEY) == QUEUED
            assert client.command("EXEC") == (b"_" if protocol == 3 else b"$" if rocks else b"*", None)
            assert client.command("RANDOMKEY") == empty_random


def keyspace_recovery():
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            keyspace_transcript(address, server)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **OPERATOR) as (proc, address):
            keyspace_transcript(address, "kvslate")
            with Client(address) as client, Client(address) as watcher:
                setup_operator(client)
                assert client.command("HSET", KEY, b"old\x00", b"lost\xff") == (b":", 1)
                assert client.command("PEXPIRE", KEY, 600000) == (b":", 1)
                assert watcher.command("WATCH", b"absent") == OK
                assert client.command("FLUSHDB") == OK
                assert watcher.command("MULTI") == OK
                assert watcher.command("GET", b"absent") == QUEUED
                assert watcher.command("EXEC") == (b"*", None)
                for start in range(0, 4096, 500):
                    pairs = [part for i in range(start, min(4096, start + 500))
                             for part in (f"limit:{i:04}", "v")]
                    assert client.command("MSET", *pairs) == OK
                assert client.command("DBSIZE") == (b":", 4096)
                assert client.command("RANDOMKEY")[1].startswith(b"limit:")
                assert client.command("SET", "overflow", "untouched") == OK
                assert client.command("DBSIZE") == (b":", 4097)
                assert client.command("DBSIZE", "SCAN") == OK
                tag, sampled = client.command("RANDOMKEY")
                assert tag == b"$" and client.command("EXISTS", sampled) == (b":", 1)
                assert client.command("GET", "overflow") == (b"$", b"untouched")
                cursor = client.command("SCAN", 0, "COUNT", 1)[1][0][1]
                assert cursor != b"0"
                assert client.command("FLUSHALL") == OK
                assert client.command("SCAN", cursor)[0] == b"-"
                assert client.command("GET", "overflow") == (b"$", None)
                assert client.command("HSET", KEY, b"new\x00", b"kept\xff") == (b":", 1)
                proc.kill()
                assert proc.wait(timeout=20) == -9
        with daemon(data, **OPERATOR) as (_, address), Client(address) as client:
            assert client.command("DBSIZE") == (b":", 1)
            assert client.command("RANDOMKEY") == (b"$", KEY)
            assert client.command("HGET", KEY, b"old\x00") == (b"$", None)
            assert client.command("HGET", KEY, b"new\x00") == (b"$", b"kept\xff")
            assert client.command("PTTL", KEY) == (b":", -1)
            assert client.command("GET", "limit:0001") == (b"$", None)
    print("keyspace counts, random keys, flushes, bounds and SIGKILL passed")


def scanned_keys(client):
    position = b"0"
    keys = set()
    while True:
        tag, (cursor, page) = client.command("SCAN", position)
        assert tag == b"*" and cursor[0] == b"$" and page[0] == b"*"
        keys.update(key for tag, key in page[1] if tag == b"$")
        position = cursor[1]
        if position == b"0":
            return keys


def count_workload():
    import random

    rng = random.Random(3881)
    settings = {**OPERATOR, "KVSLATE_PASSWORD": "default-secret"}
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **settings) as (_, address), Client(address) as client, Client(address) as tenant:
            setup_operator(client)
            assert client.command("NAMESPACE", "ADD", "count-fixture", "count-tenant") == OK
            assert tenant.command("AUTH", "count-tenant") == OK
            for i in range(180):
                key = f"\x00{i % 23}"
                dest = f"\xff{rng.randrange(23)}"
                action = rng.choice(("SET", "DEL", "RENAME", "COPY", "MOVE", "PEXPIREAT", "EVAL"))
                args = {
                    "SET": (key, i), "DEL": (key,), "RENAME": (key, dest),
                    "COPY": (key, dest, "REPLACE"), "MOVE": (key, 1),
                    "PEXPIREAT": (key, 1),
                    "EVAL": ("redis.call('SET',KEYS[1],ARGV[1]); return redis.call('DBSIZE')", 1, dest, i),
                }[action]
                reply = client.command(action, *args)
                if action == "EVAL":
                    assert reply == (b":", len(scanned_keys(client))), reply
                if i % 11 == 0:
                    assert tenant.command("SET", dest, i) == OK
            assert client.command("MULTI") == OK
            assert client.command("SET", "transaction-new", 1) == QUEUED
            assert client.command("DBSIZE") == QUEUED
            assert client.command("DEL", "transaction-new") == QUEUED
            assert client.command("DBSIZE") == QUEUED
            expected = len(scanned_keys(tenant))
            assert tenant.command("DBSIZE") == (b":", expected)
            tag, replies = client.command("EXEC")
            count = (b":", len(scanned_keys(client)))
            assert tag == b"*" and replies == [OK, (b":", count[1] + 1), (b":", 1), count]
        for kill in (True, False):
            with daemon(data, **settings) as (proc, address), Client(address) as client, Client(address) as tenant:
                setup_operator(client)
                assert tenant.command("AUTH", "count-tenant") == OK
                assert tenant.command("DBSIZE") == (b":", expected)
                assert f"db0:keys={expected},expires=0,avg_ttl=0".encode() in tenant.command("INFO", "keyspace")[1]
                for db in (0, 1):
                    assert client.command("SELECT", db) == OK
                    assert client.command("DBSIZE") == (b":", len(scanned_keys(client)))
                if kill:
                    assert client.command("SET", "before-kill", "acknowledged") == OK
                    proc.kill()
                    assert proc.wait(timeout=20) == -9
                else:
                    assert client.command("GET", "before-kill") == (b"$", b"acknowledged")
    print("persistent counts match full scans after a random workload, a restart and SIGKILL")


def count_expiry():
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address), Client(address) as client:
        assert client.command("SET", "persistent", "v") == OK
        deadline_ms = time.time_ns() // 1_000_000 + 1500
        for start in range(0, 512, 64):
            client.sock.sendall(
                frame("MULTI") + b"".join(
                    frame("SET", f"expiration:{i:04}", "v", "PXAT", deadline_ms)
                    for i in range(start, start + 64)
                ) + frame("EXEC")
            )
            assert client.reply() == OK
            assert [client.reply() for _ in range(64)] == [QUEUED] * 64
            assert client.reply() == (b"*", [OK] * 64)
        assert client.command("DBSIZE") == (b":", 513)
        # Wait for the absolute deadline. Maintenance removes only 32 roots in a step.
        time.sleep(max(0, (deadline_ms + 5 - time.time_ns() // 1_000_000) / 1000))
        assert client.command("GET", "expiration:0511") == (b"$", None)
        tag, stored = client.command("DBSIZE")
        assert tag == b":" and 1 < stored <= 513
        assert client.command("RANDOMKEY") == (b"$", b"persistent")
        assert client.command("KEYS", "*") == (b"*", [(b"$", b"persistent")])
        deadline = time.monotonic() + 10
        while (count := client.command("DBSIZE")) != (b":", 1):
            assert count[0] == b":" and time.monotonic() < deadline, count
            time.sleep(0.02)
    print("unswept roots remain in DBSIZE while RANDOMKEY and KEYS skip them")


def count_rollback(baseline):
    import subprocess

    from .runner import admin, fixture_env

    with tempfile.TemporaryDirectory() as data, tempfile.TemporaryDirectory() as restored:
        with daemon(data, binary=baseline) as (_, address), Client(address) as client:
            for start in range(0, 9000, 500):
                pairs = [part for i in range(start, start + 500) for part in (f"legacy:{i:05}", "v")]
                assert client.command("MSET", *pairs) == OK
        checkpoint = admin(data, {}, "checkpoint")
        with daemon(data) as (proc, address), Client(address) as client:
            assert client.command("DBSIZE") == (b"$", None)
            assert client.command("DEL", "legacy:00000", "legacy:08999") == (b":", 2)
            assert client.command("SET", "legacy:00000b", "v") == OK
            assert client.command("SET", "legacy:08999b", "v") == OK
            proc.kill()
            assert proc.wait(timeout=20) == -9
        old = subprocess.run([baseline], env=fixture_env(data, {}), capture_output=True, timeout=20)
        assert old.returncode != 0 and b"READY" not in old.stdout and b"Error: Format" in old.stderr, old
        with daemon(data) as (_, address), Client(address) as client:
            deadline = time.monotonic() + 10
            while (reply := client.command("DBSIZE")) == (b"$", None):
                assert time.monotonic() < deadline
                time.sleep(0.02)
            assert reply == (b":", len(scanned_keys(client))) == (b":", 9000)
            assert client.command("EXISTS", "legacy:00000b", "legacy:08999b") == (b":", 2)
        assert admin(data, {}, "restore", checkpoint, "kvslate", "--local-dir", restored).startswith("restored ")
        with daemon(restored, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("EXISTS", "legacy:00000", "legacy:08999") == (b":", 2)
            assert client.command("EXISTS", "legacy:00000b", "legacy:08999b") == (b":", 0)
        with daemon(restored) as (_, address), Client(address) as client:
            deadline = time.monotonic() + 10
            while b"db0:keys=9000,expires=0" not in client.command("INFO", "keyspace")[1]:
                assert time.monotonic() < deadline
                time.sleep(0.02)
            assert client.command("DBSIZE") == (b":", 9000)
    print("count activation resumes after SIGKILL and the old binary opens a restored pre-upgrade checkpoint")


def epoch_rollback(baseline):
    import subprocess

    from .runner import admin, fixture_env

    with tempfile.TemporaryDirectory() as source, tempfile.TemporaryDirectory() as rollback:
        with daemon(source, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("SET", KEY, b"legacy\x00value") == OK
            assert client.command("ZADD", "old", 1, "member") == (b":", 1)
            assert client.command("PEXPIREAT", KEY, 2000000000000) == (b":", 1)
        with daemon(source, **OPERATOR) as (_, address), Client(address) as client:
            assert client.command("GET", KEY) == (b"$", b"legacy\x00value")
            assert client.command("DBSIZE") == (b":", 2)
        with daemon(source, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("GET", KEY) == (b"$", b"legacy\x00value")
        checkpoint = admin(source, OPERATOR, "checkpoint")
        with daemon(source, **OPERATOR) as (proc, address), Client(address) as client:
            setup_operator(client)
            assert client.command("FLUSHDB") == OK
            assert client.command("ZADD", "new", 2, "other") == (b":", 1)
            proc.kill()
            assert proc.wait(timeout=20) == -9
        old = subprocess.run([baseline], env=fixture_env(source, {}), capture_output=True, timeout=20)
        assert old.returncode != 0 and b"READY" not in old.stdout and b"Error: Format" in old.stderr, old
        with daemon(source, **OPERATOR) as (_, address), Client(address) as client:
            assert client.command("GET", KEY) == (b"$", None)
            assert client.command("ZSCORE", "new", "other") == (b"$", b"2")
        assert admin(source, OPERATOR, "restore", checkpoint, "kvslate", "--local-dir", rollback).startswith("restored ")
        with daemon(rollback, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("GET", KEY) == (b"$", b"legacy\x00value")
            assert client.command("PEXPIRETIME", KEY) == (b":", 2000000000000)
            assert client.command("ZSCORE", "old", "member") == (b"$", b"1")
            assert client.command("EXISTS", "new") == (b":", 0)
    print("keyspace format 2 to 10 upgrade, old-writer rejection and checkpoint rollback passed")


VALUE_CASES = [
    (("SET", b"value\x00\xff"), ("GET",), (b"$", b"value\x00\xff")),
    (("HSET", b"f\x00", b"v\xff"), ("HGET", b"f\x00"), (b"$", b"v\xff")),
    (("SADD", b"m\x00\xff", b""), ("SISMEMBER", b"m\x00\xff"), (b":", 1)),
    (("RPUSH", b"same\x00", b"same\x00", b"tail\xff"), ("LRANGE", 0, -1),
     (b"*", [(b"$", b"same\x00"), (b"$", b"same\x00"), (b"$", b"tail\xff")])),
    (("ZADD", "-inf", b"m\x00", "1.125", b"m\xff"), ("ZRANGE", 0, -1),
     (b"*", [(b"$", b"m\x00"), (b"$", b"m\xff")])),
]
DEADLINE = 2000000000123
EXTENDED_VALUE_CASES = VALUE_CASES + [
    (("BF.MADD", *range(40)), ("BF.MEXISTS", 0, 17, 39), (b"*", [(b":", 1)] * 3)),
    (("SIADD", 3, 16, 245), ("SICARD",), (b":", 3)),
]


def relocate_transcript(address, implementation):
    rocks = implementation == "kvrocks"
    value_cases = VALUE_CASES if implementation == "redis" else EXTENDED_VALUE_CASES
    with Client(address) as client, Client(address) as other:
        for protocol in (2, 3):
            assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            missing = (b"_" if protocol == 3 else b"$", None)
            for index, (create, read, expected) in enumerate(value_cases):
                source = b"relocate\x00" + bytes([protocol, index])
                copy = b"copy\xff" + bytes([protocol, index])
                dest = b"dest\xff" + bytes([protocol, index])

                if create[0] == "BF.MADD":
                    assert client.command("BF.RESERVE", source, 0.001, 4) == OK
                assert client.command(create[0], source, *create[1:])[0] in (b"+", b":", b"*")
                if create[0] == "BF.MADD":
                    assert client.command("BF.INFO", source, "FILTERS")[1] > 1
                assert client.command("PEXPIREAT", source, DEADLINE) == (b":", 1)
                client.sock.sendall(
                    frame("COPY", source, copy, "DB", 0)
                    + frame(read[0], copy, *read[1:])
                    + frame("PEXPIRETIME", copy)
                )
                results = [client.reply() for _ in range(3)]
                assert results == [(b":", 1), expected, (b":", DEADLINE)], (create[0], results)
                assert client.command("COPY", source, copy) == (b":", 0)
                assert client.command("RENAMENX", source, copy) == (b":", 0)
                assert client.command("RENAMENX", copy, dest) == (b":", 1)
                assert client.command("RENAMENX", dest, copy) == (b":", 1)
                assert client.command("RENAME", source, source) == OK
                assert client.command("RENAMENX", source, source) == (b":", 0)
                assert client.command("COPY", source, source) == (
                    (b":", 0) if rocks else (b"-", b"ERR source and destination objects are the same")
                )
                assert client.command("COPY", source, source, "REPLACE") == (
                    (b":", 1) if rocks else (b"-", b"ERR source and destination objects are the same")
                )
                assert client.command("SET", dest, "previous-type") == OK
                assert client.command("COPY", source, dest) == (b":", 0)
                assert client.command("COPY", source, dest, "REPLACE") == (b":", 1)
                assert client.command(read[0], dest, *read[1:]) == expected
                assert client.command("SET", dest, "previous-type") == OK
                assert client.command("WATCH", copy) == OK
                assert client.command("MULTI") == OK
                for args in (
                    ("RENAME", source, dest), ("COPY", dest, copy, "REPLACE"),
                    (read[0], copy, *read[1:]), ("PEXPIRETIME", dest),
                ):
                    assert client.command(*args) == QUEUED
                result = client.command("EXEC")
                assert result == (b"*", [OK, (b":", 1), expected, (b":", DEADLINE)]), result
                assert client.command("GET", source) == missing
                assert client.command(read[0], dest, *read[1:]) == expected
                assert client.command("PEXPIRETIME", copy) == (b":", DEADLINE)
                if create[0] in ("BF.MADD", "SIADD"):
                    script = "return redis.call('RENAME',KEYS[1],KEYS[2])"
                    assert client.command("EVAL", script, 2, dest, source) == ((b"$", b"OK") if rocks else OK)
                    assert client.command(read[0], source, *read[1:]) == expected
                    assert client.command("RENAME", source, dest) == OK
                assert client.command("COPY", source, dest) == (
                    (b"-", b"ERR no such key") if rocks else (b":", 0)
                )
                for command in ("RENAME", "RENAMENX"):
                    assert client.command(command, source, dest) == (b"-", b"ERR no such key")
                assert client.command("COPY", dest, dest + b"bad", "UNKNOWN")[0] == b"-"
                assert client.command("COPY", dest, dest + b"bad", "DB")[0] == b"-"
                assert client.command("EXISTS", dest + b"bad") == (b":", 0)
                assert client.command("WATCH", copy) == OK
                assert other.command("RENAME", dest, copy) == OK
                assert client.command("MULTI") == OK
                assert client.command("PING") == QUEUED
                assert client.command("EXEC") == (b"_" if protocol == 3 else b"$" if rocks else b"*", None)


def relocation_check():
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            relocate_transcript(address, server)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            relocate_transcript(address, "kvslate")
            with Client(address) as client:
                for start in range(0, 4087, 512):
                    values = [str(i) for i in range(start, min(start + 512, 4087))]
                    assert client.command("SADD", b"large\x00", *values) == (b":", len(values))
                assert client.command("COPY", b"large\x00", "checked") == (b":", 1)
                assert client.command("SADD", b"large\x00", "one-too-many") == (b":", 1)
                assert client.command("PEXPIREAT", b"large\x00", DEADLINE) == (b":", 1)
                assert client.command("SET", "previous", b"preserve\xff") == OK
                assert client.command("MULTI") == OK
                for args in (
                    ("RENAME", b"large\x00", "previous"),
                    ("RENAMENX", b"large\x00", "absent"),
                    ("COPY", b"large\x00", "previous", "REPLACE"),
                    ("SCARD", b"large\x00"), ("GET", "previous"), ("EXISTS", "absent"),
                ):
                    assert client.command(*args) == QUEUED
                error = (b"-", b"ERR Kvslate value exceeds its relocation or serialization work limit")
                assert client.command("EXEC") == (
                    b"*", [error, error, error, (b":", 4088), (b"$", b"preserve\xff"), (b":", 0)]
                )
                for start in range(0, 4088, 512):
                    values = range(start, min(start + 512, 4088))
                    assert client.command("SIADD", "large-si", *values) == (b":", len(values))
                assert client.command("MULTI") == OK
                assert client.command("RENAME", "large-si", "previous") == QUEUED
                assert client.command("EXEC") == (b"*", [error])
                assert client.command("SICARD", "large-si") == (b":", 4088)
                assert client.command("GET", "previous") == (b"$", b"preserve\xff")

                assert client.command("BF.ADD", "queued-bloom", "present") == (b":", 1)
                assert client.command("SIADD", "queued-si", 123) == (b":", 1)
                assert client.command("MULTI") == OK
                assert client.command("RENAME", "queued-bloom", "bloom-destination") == QUEUED
                assert client.command("MOVE", "queued-si", 2) == QUEUED
                proc.kill()
                assert proc.wait(timeout=20) == -9
        with daemon(data) as (_, address), Client(address) as client:
            for index, (_, read, expected) in enumerate(EXTENDED_VALUE_CASES):
                copy = b"copy\xff" + bytes([3, index])
                assert client.command(read[0], copy, *read[1:]) == expected
                assert client.command("PEXPIRETIME", copy) == (b":", DEADLINE)
            assert client.command("ZRANGEBYSCORE", b"copy\xff" + bytes([3, 4]), "-inf", "+inf") == (
                b"*", [(b"$", b"m\x00"), (b"$", b"m\xff")]
            )
            assert client.command("SCARD", "checked") == (b":", 4087)
            assert client.command("SCARD", b"large\x00") == (b":", 4088)
            assert client.command("PEXPIRETIME", b"large\x00") == (b":", DEADLINE)
            assert client.command("GET", "previous") == (b"$", b"preserve\xff")
            assert client.command("BF.EXISTS", "queued-bloom", "present") == (b":", 1)
            assert client.command("EXISTS", "bloom-destination") == (b":", 0)
            assert client.command("SICARD", "queued-si") == (b":", 1)
            assert client.command("SICARD", "large-si") == (b":", 4088)
            assert client.command("SELECT", 2) == OK
            assert client.command("EXISTS", "queued-si") == (b":", 0)
    print("keyspace relocation across seven types, bounds and SIGKILL passed")


def portable_check():
    from contextlib import ExitStack

    with tempfile.TemporaryDirectory() as data:
        with ExitStack() as stack:
            (proc, address) = stack.enter_context(daemon(data))
            servers = {
                name: stack.enter_context(Client(stack.enter_context(reference(name))))
                for name in ("redis", "kvrocks")
            }
            current = stack.enter_context(Client(address))
            servers["kvslate"] = current
            compressed = b"abc\x00\xff" * 16384
            cases = VALUE_CASES + [
                (("SET", compressed), ("GET",), (b"$", compressed)),
                (("SET", "-2147483647"), ("GET",), (b"$", b"-2147483647")),
                (("SADD", -32769, 2, 2147483648), ("SISMEMBER", 2147483648), (b":", 1)),
                (("RPUSH", b"a" * 9000, b"0", b"\xff" * 300), ("LINDEX", 0), (b"$", b"a" * 9000)),
            ]
            for protocol in (2, 3):
                for client in servers.values():
                    assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
                    assert client.command("DUMP", "missing") == (b"$" if protocol == 2 else b"_", None)
                for index, (create, read, expected) in enumerate(cases):
                    src = f"payload:{protocol}:{index}".encode() + b"\x00"
                    for name, sender in servers.items():
                        assert sender.command(create[0], src, *create[1:])[0] in (b"+", b":")
                        assert sender.command("PEXPIREAT", src, DEADLINE) == (b":", 1)
                        tag, dump = sender.command("DUMP", src)
                        assert tag == b"$" and dump[-10:-8] == (b"\x0b\x00" if name == "redis" else b"\x06\x00")
                        for target, receiver in servers.items():
                            if name != "kvslate" and target != "kvslate":
                                continue
                            dst = name.encode() + b"\xff:" + src
                            receiver.sock.sendall(
                                frame("RESTORE", dst, DEADLINE, dump, "REPLACE", "ABSTTL")
                                + frame(read[0], dst, *read[1:])
                                + frame("PEXPIRETIME", dst)
                            )
                            result = [receiver.reply() for _ in range(3)]
                            assert result[:2] == [OK, expected], (name, target, index, result)
                            assert result[2][0] == b":"
                            if target == "kvrocks":
                                assert 0 <= result[2][1] - DEADLINE <= 20, result
                            else:
                                assert result[2][1] == DEADLINE, result
                            assert receiver.command("RESTORE", dst, 0, dump) == (
                                (b"-", b"ERR target key name already exists.")
                                if target == "kvrocks" else (b"-", b"BUSYKEY Target key name already exists.")
                            )
                            assert receiver.command("RESTORE", dst, 10, dump, "ABSTTL", "REPLACE") == OK
                            assert receiver.command("EXISTS", dst) == (b":", 0)
                            assert receiver.command("RESTORE", dst, 0, dump, "REPLACE") == OK
                            assert receiver.command("PEXPIRETIME", dst) == (b":", -1)
                            assert receiver.command("RESTORE", dst, 600000, dump, "REPLACE") == OK
                            assert 0 < receiver.command("PTTL", dst)[1] <= 600000
                            assert receiver.command("RESTORE", dst, -1, dump, "REPLACE") == (
                                (b"-", b"ERR out of numeric range") if target == "kvrocks"
                                else (b"-", b"ERR Invalid TTL value, must be >= 0")
                            )
                        if index == 0:
                            corrupt = dump[:-1] + bytes([dump[-1] ^ 1])
                            assert current.command("SET", "kept", "original", "PXAT", DEADLINE) == OK
                            assert current.command("WATCH", "kept") == OK
                            assert current.command("MULTI") == OK
                            for args in (
                                ("DUMP", "kept"),
                                ("RESTORE", "kept", 0, corrupt, "REPLACE"),
                                ("RESTORE", "kept", 9223372036854775807, dump, "REPLACE"),
                                ("GET", "kept"), ("PEXPIRETIME", "kept"),
                            ):
                                assert current.command(*args) == QUEUED
                            result = current.command("EXEC")
                            assert result[0] == b"*" and result[1][0][0] == b"$", result
                            assert result[1][1:] == [
                                (b"-", b"ERR DUMP payload version or checksum are wrong"),
                                (b"-", b"ERR invalid expire time in 'restore' command"),
                                (b"$", b"original"), (b":", DEADLINE),
                            ], result

            for body in (b"\x15", b"\x00\x05a", b"\x02\x02\x01a\x01a", b"\x00\x00trailing"):
                envelope = body + b"\x06\x00"
                checksum = 0
                for byte in envelope:
                    checksum ^= byte
                    for _ in range(8):
                        checksum = (checksum >> 1) ^ (0x95ac9329ac4bc9b5 if checksum & 1 else 0)
                malformed = envelope + checksum.to_bytes(8, "little")
                assert current.command("RESTORE", "kept", 0, malformed, "REPLACE")[0] == b"-"
                assert current.command("GET", "kept") == (b"$", b"original")
            reference_client = servers["redis"]
            for i in range(0, 4089, 512):
                size = min(512, 4089 - i)
                assert reference_client.command("RPUSH", "oversized", *([b"x"] * size)) == (b":", i + size)
            dump = reference_client.command("DUMP", "oversized")[1]
            assert current.command("RESTORE", "kept", 0, dump, "REPLACE") == (
                b"-", b"ERR Kvslate value exceeds its relocation or serialization work limit"
            )
            assert current.command("GET", "kept") == (b"$", b"original")
            proc.kill()
            assert proc.wait(timeout=20) == -9
        with daemon(data) as (_, address), Client(address) as client:
            for index, (_, read, expected) in enumerate(cases):
                dest = f"redis\xff:payload:3:{index}".encode("latin1") + b"\x00"
                assert client.command(read[0], dest, *read[1:]) == expected
                assert 0 < client.command("PTTL", dest)[1] <= 600000
            assert client.command("GET", "kept") == (b"$", b"original")
            assert client.command("PEXPIRETIME", "kept") == (b":", DEADLINE)
    print("DUMP and RESTORE interoperate both ways with both pins for five types, with bounds and SIGKILL")


NAMESPACE_SETTINGS = {**OPERATOR, "KVSLATE_PASSWORD": "keyspace-default-secret"}
DEFAULT_TOKEN = "keyspace-default-secret"
BLUE_TOKEN = b"blue\x00\xff"
ROTATED = b"changed\x00\xff"
NS = b"tenant"


def namespace_admin(client, rocks):
    if rocks:
        assert client.command("CONFIG", "SET", "requirepass", DEFAULT_TOKEN) == OK
        assert client.command("AUTH", DEFAULT_TOKEN) == OK
    else:
        setup_operator(client)


def namespace_transcript(address, implementation, protocol):
    rocks = implementation == "kvrocks"
    denied = (b"-", b"ERR admin permission required to perform the command") if rocks else (
        b"-", b"NOPERM Kvslate operator capability required"
    )
    bad_auth = (b"-", b"ERR Invalid password") if rocks else (
        b"-", b"WRONGPASS invalid username-password pair or user is disabled."
    )
    revoked = (b"-", b"NOAUTH Kvslate namespace authentication has expired.")
    default = b"__namespace"
    null = (b"$" if protocol == 2 else b"_", None)
    with Client(address) as admin, Client(address) as tenant, Client(address) as default_user:
        namespace_admin(admin, rocks)
        assert default_user.command("AUTH", DEFAULT_TOKEN) == OK
        assert admin.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
        assert admin.command("NAMESPACE", "CURRENT") == (b"$", default)
        assert admin.command("NAMESPACE", "GET", NS) == null
        assert admin.command("NAMESPACE", "HELP") == (
            b"-", b"ERR NAMESPACE subcommand must be one of GET, SET, DEL, ADD and CURRENT"
        )
        assert admin.command("NAMESPACE", "DEL", NS) == (b"-", b"ERR the namespace was not found")
        assert admin.command("SET", KEY, "default-data") == OK
        assert admin.command("WATCH", KEY) == OK
        assert admin.command("MULTI") == OK
        for args in (("NAMESPACE", "ADD", NS, BLUE_TOKEN), ("NAMESPACE", "GET", NS)):
            assert admin.command(*args) == QUEUED
        assert admin.command("EXEC") == (b"*", [OK, (b"$", BLUE_TOKEN)])
        assert admin.command("NAMESPACE", "ADD", NS, "new") == (b"-", b"ERR the namespace already exists")
        assert admin.command("NAMESPACE", "ADD", b"other", BLUE_TOKEN) == (b"-", b"ERR the token already exists")
        assert admin.command("NAMESPACE", "SET", "extra", "extra-token") == OK
        tag, items = admin.command("NAMESPACE", "GET", "*")
        assert tag == b"*" and all(tag == b"$" for tag, _ in items)
        assert dict((k[1], v[1]) for k, v in zip(items[::2], items[1::2])) == {
            NS: BLUE_TOKEN, b"extra": b"extra-token", default: DEFAULT_TOKEN.encode() if rocks else b"",
        }
        assert tenant.command("HELLO", protocol, "AUTH", "default", BLUE_TOKEN)[0] == (
            b"*" if protocol == 2 else b"%"
        )
        assert tenant.command("AUTH", BLUE_TOKEN) == OK
        assert tenant.command("NAMESPACE", "CURRENT") == (b"$", NS)
        assert tenant.command("NAMESPACE", "GET", "*") == denied
        assert tenant.command("FLUSHALL") == denied
        if not rocks:
            assert default_user.command("NAMESPACE", "GET", "*") == denied
        assert tenant.command("GET", KEY) == null
        assert admin.command("WATCH", KEY) == OK
        tenant.sock.sendall(frame("SET", KEY, b"tenant\xff") + frame("GET", KEY))
        assert [tenant.reply(), tenant.reply()] == [OK, (b"$", b"tenant\xff")]
        assert admin.command("MULTI") == OK
        assert admin.command("GET", KEY) == QUEUED
        expect_exec = (b"$" if protocol == 2 else b"_", None) if rocks else (
            b"*", [(b"$", b"default-data")]
        )
        assert admin.command("EXEC") == expect_exec
        assert tenant.command("FLUSHDB") == OK
        assert tenant.command("GET", KEY) == null
        assert admin.command("GET", KEY) == (b"$", b"default-data")
        assert tenant.command("SET", KEY, b"before-rotation") == OK
        assert admin.command("NAMESPACE", "SET", NS, ROTATED) == OK
        assert tenant.command("GET", KEY) == ((b"$", b"before-rotation") if rocks else revoked)
        assert tenant.command("AUTH", BLUE_TOKEN) == bad_auth
        assert tenant.command("AUTH", ROTATED) == OK
        assert tenant.command("GET", KEY) == (b"$", b"before-rotation")
        assert admin.command("NAMESPACE", "DEL", NS) == OK
        assert admin.command("NAMESPACE", "ADD", NS, BLUE_TOKEN) == OK
        assert tenant.command("AUTH", BLUE_TOKEN) == OK
        assert tenant.command("GET", KEY) == ((b"$", b"before-rotation") if rocks else null)


def namespace_check():
    for protocol in (2, 3):
        with reference("kvrocks") as address:
            namespace_transcript(address, "kvrocks", protocol)
    with reference("redis") as address, Client(address) as client:
        assert client.command("COMMAND", "INFO", "NAMESPACE") == (b"*", [(b"$", None)])
    for protocol in (2, 3):
        with tempfile.TemporaryDirectory() as data, daemon(data, **NAMESPACE_SETTINGS) as (_, address):
            namespace_transcript(address, "kvslate", protocol)

    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **NAMESPACE_SETTINGS) as (proc, address):
            with Client(address) as admin, Client(address) as tenant:
                setup_operator(admin)
                assert admin.command("NAMESPACE", "ADD", NS, BLUE_TOKEN) == OK
                assert tenant.command("AUTH", BLUE_TOKEN) == OK
                for client in (admin, tenant):
                    for key in (b"a\x00", b"b\xff", KEY):
                        assert client.command("SET", key, "scope-data") == OK
                cursor = tenant.command("SCAN", 0, "TYPE", "string", "COUNT", 1)[1][0][1]
                assert cursor != b"0"
                assert admin.command("SCAN", cursor)[0] == b"-"
                assert admin.command("FLUSHALL") == OK
                assert tenant.command("SCAN", cursor)[0] == b"-"
                assert tenant.command("GET", KEY) == (b"$", None)
                assert admin.command("GET", KEY) == (b"$", None)
                for client, value in ((tenant, b"tenant"), (admin, b"default")):
                    assert client.command("HSET", KEY, b"f\x00", value) == (b":", 1)
                    assert client.command("PEXPIREAT", KEY, DEADLINE) == (b":", 1)
                assert admin.command("NAMESPACE", "SET", NS, ROTATED) == OK
                assert admin.command("NAMESPACE", "ADD", b"binary\x00\xff", b"token\x00\xff") == OK
                assert admin.command("NAMESPACE", "GET", b"binary\x00\xff") == (b"$", b"token\x00\xff")
                assert admin.command("NAMESPACE", "ADD", b"x" * 129, "oversized")[0] == b"-"
                assert admin.command("NAMESPACE", "ADD", "emptytoken", "")[0] == b"-"
                assert admin.command("NAMESPACE", "GET", "emptytoken") == (b"$", None)
                assert admin.command("MULTI") == OK
                for number in range(126):
                    assert admin.command("NAMESPACE", "ADD", f"limit-{number}", f"token-{number}") == QUEUED
                assert admin.command("EXEC") == (b"*", [OK] * 126)
                assert admin.command("NAMESPACE", "ADD", "namespace-overflow", "namespace-overflow-token") == (
                    b"-", b"ERR Kvslate namespace limit"
                )
                assert admin.command("NAMESPACE", "GET", "namespace-overflow") == (b"$", None)
                proc.kill()
                assert proc.wait(timeout=20) == -9
        with daemon(data, **NAMESPACE_SETTINGS) as (_, address), Client(address) as admin, Client(address) as tenant:
            setup_operator(admin)
            assert admin.command("NAMESPACE", "GET", NS) == (b"$", ROTATED)
            assert tenant.command("AUTH", BLUE_TOKEN)[0] == b"-"
            assert tenant.command("AUTH", ROTATED) == OK
            for client, value in ((tenant, b"tenant"), (admin, b"default")):
                assert client.command("HGET", KEY, b"f\x00") == (b"$", value)
                assert client.command("PEXPIRETIME", KEY) == (b":", DEADLINE)
                assert client.command("DBSIZE") == (b":", 1)
            assert tenant.command("UNLINK", KEY) == (b":", 1)
            assert admin.command("TYPE", KEY) == (b"+", b"hash")
    print("NAMESPACE token isolation, rotation, cursors, WATCH and SIGKILL passed")


def namespace_rollback(baseline):
    import subprocess

    from .runner import admin, fixture_env

    with tempfile.TemporaryDirectory() as source, tempfile.TemporaryDirectory() as rollback:
        with daemon(source, binary=baseline, **NAMESPACE_SETTINGS) as (_, address), Client(address) as client:
            setup_operator(client)
            assert client.command("FLUSHDB") == OK
            assert client.command("JSON.SET", "document", "$", b'{"key":1}') == OK
            assert client.command("HSET", KEY, b"f\x00", b"legacy") == (b":", 1)
            assert client.command("PEXPIREAT", KEY, DEADLINE) == (b":", 1)
        checkpoint = admin(source, NAMESPACE_SETTINGS, "checkpoint")
        with daemon(source, **NAMESPACE_SETTINGS) as (proc, address), Client(address) as client, Client(address) as tenant:
            setup_operator(client)
            assert client.command("HGET", KEY, b"f\x00") == (b"$", b"legacy")
            assert client.command("NAMESPACE", "ADD", NS, BLUE_TOKEN) == OK
            assert client.command("JSON.GET", "document") == (b"$", b'{"key":1}')
            assert client.command("MULTI") == OK
            assert client.command("DUMP", "document") == QUEUED
            assert client.command("JSON.GET", "document") == QUEUED
            tag, (dump, document) = client.command("EXEC")
            assert tag == b"*" and dump[0] == b"$" and dump[1]
            assert document == (b"$", b'{"key":1}')
            assert tenant.command("AUTH", BLUE_TOKEN) == OK
            assert tenant.command("HSET", KEY, b"f\x00", b"tenant") == (b":", 1)
            proc.kill()
            assert proc.wait(timeout=20) == -9
        old = subprocess.run([baseline], env=fixture_env(source, NAMESPACE_SETTINGS), capture_output=True, timeout=20)
        assert old.returncode != 0 and b"READY" not in old.stdout and b"Error: Format" in old.stderr, old
        assert admin(source, NAMESPACE_SETTINGS, "restore", checkpoint, "kvslate", "--local-dir", rollback).startswith("restored ")
        with daemon(rollback, binary=baseline, **NAMESPACE_SETTINGS) as (_, address), Client(address) as client:
            setup_operator(client)
            assert client.command("HGET", KEY, b"f\x00") == (b"$", b"legacy")
            assert client.command("PEXPIRETIME", KEY) == (b":", DEADLINE)
            assert client.command("JSON.GET", "document") == (b"$", b'{"key":1}')
            assert client.command("DBSIZE") == (b":", 2)
    print("Keyspace format 10 read, format 11 epoch-writer rejection and checkpoint rollback passed")


def numeric_moves(address, implementation):
    rocks = implementation == "kvrocks"
    value_cases = VALUE_CASES if implementation == "redis" else EXTENDED_VALUE_CASES
    with Client(address) as client, Client(address) as source_watch, Client(address) as target_watch:
        for protocol in (2, 3):
            assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            null = (b"$" if protocol == 2 else b"_", None)
            for index, (create, read, expected) in enumerate(value_cases):
                key = b"move\x00\xff" + bytes([protocol, index])
                assert client.command("SELECT", 0) == OK
                assert client.command(create[0], key, *create[1:])[0] in (b"+", b":", b"*")
                assert client.command("PEXPIREAT", key, DEADLINE) == (b":", 1)
                assert client.command("MOVE", key, 0) == (
                    (b":", 1) if rocks else (b"-", b"ERR source and destination objects are the same")
                )
                assert client.command("MOVE", key, -1) == (
                    (b":", 1) if rocks else (b"-", b"ERR DB index is out of range")
                )
                assert client.command("MOVE", key, "no")[0] == b"-"
                assert client.command(read[0], key, *read[1:]) == expected

                assert client.command("WATCH", key) == OK
                if implementation != "kvrocks":
                    assert source_watch.command("WATCH", key) == OK
                    assert target_watch.command("SELECT", 2) == OK
                    assert target_watch.command("WATCH", key) == OK
                assert client.command("MULTI") == OK
                assert client.command("MOVE", key, 2) == QUEUED
                assert client.command("EXISTS", key) == QUEUED
                assert client.command("EXEC") == (b"*", [(b":", 1), (b":", int(rocks))])

                assert client.command("SELECT", 2) == OK
                assert client.command(read[0], key, *read[1:]) == expected
                assert client.command("PEXPIRETIME", key) == (b":", DEADLINE)
                if rocks:
                    assert client.command("COPY", key, key + b"copy", "DB", 1) == (b"-", b"ERR syntax error")
                    continue
                for watcher in (source_watch, target_watch):
                    assert watcher.command("MULTI") == OK
                    assert watcher.command("PING") == QUEUED
                    assert watcher.command("EXEC") == (b"*", None)
                assert client.command("COPY", key, key, "DB", 1) == (b":", 1)
                assert client.command("MOVE", key, 1) == (b":", 0)
                assert client.command(read[0], key, *read[1:]) == expected
                client.sock.sendall(frame("SELECT", 1) + frame(read[0], key, *read[1:]) + frame("PTTL", key))
                result = [client.reply() for _ in range(3)]
                assert result[:2] == [OK, expected] and result[2][0] == b":" and result[2][1] > 0, result
                assert client.command("SELECT", 0) == OK
                assert client.command("GET", key) == null

            assert client.command("SELECT", 0) == OK
            assert client.command("SET", "db-marker", "default") == OK
            assert client.command("SELECT", 2) == OK
            assert client.command("SET", "db-marker", "second") == OK
            assert client.command("SELECT", 0) == OK
            assert client.command("MULTI") == OK
            assert client.command("SELECT", 2) == QUEUED
            assert client.command("GET", "db-marker") == QUEUED
            assert client.command("EXEC") == (b"*", [OK, (b"$", b"second")])
            assert client.command("GET", "db-marker") == (b"$", b"second")
            if not rocks:
                assert client.command("WATCH", "db-marker") == OK
                assert target_watch.command("SET", "db-marker", "modified") == OK
                assert client.command("MULTI") == OK
                assert client.command("SELECT", 0) == QUEUED
                assert client.command("EXEC") == (b"_" if protocol == 3 else b"*", None)
                assert client.command("GET", "db-marker") == (b"$", b"modified")


def token_moves(address, implementation):
    rocks = implementation == "kvrocks"
    with Client(address) as admin, Client(address) as tenant:
        namespace_admin(admin, rocks)
        assert admin.command("NAMESPACE", "ADD", NS, BLUE_TOKEN) == OK
        assert tenant.command("AUTH", BLUE_TOKEN) == OK
        for protocol in (2, 3):
            assert admin.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            for index, (create, read, expected) in enumerate(EXTENDED_VALUE_CASES):
                key = b"movex\x00\xff" + bytes([protocol, index])
                assert admin.command(create[0], key, *create[1:])[0] in (b"+", b":", b"*")
                assert admin.command("PEXPIREAT", key, DEADLINE) == (b":", 1)
                assert admin.command("MOVEX", key, "invalid") == (b"-", b"ERR Invalid password")
                assert admin.command("MOVEX", key, DEFAULT_TOKEN) == (b":", 0)
                assert admin.command("WATCH", key) == OK
                assert admin.command("MULTI") == OK
                for args in (("MOVEX", key, BLUE_TOKEN), ("EXISTS", key)):
                    assert admin.command(*args) == QUEUED
                assert admin.command("EXEC") == (b"*", [(b":", 1), (b":", 0)])
                assert tenant.command(read[0], key, *read[1:]) == expected
                assert tenant.command("PEXPIRETIME", key) == (b":", DEADLINE)
                assert admin.command("SET", key, "blocking-destination") == OK
                assert tenant.command("MOVEX", key, DEFAULT_TOKEN) == (b":", 0)
                assert tenant.command(read[0], key, *read[1:]) == expected
                assert admin.command("DEL", key) == (b":", 1)
                tenant.sock.sendall(frame("MOVEX", key, DEFAULT_TOKEN) + frame("EXISTS", key))
                assert [tenant.reply(), tenant.reply()] == [(b":", 1), (b":", 0)]
                assert admin.command(read[0], key, *read[1:]) == expected
                assert admin.command("PEXPIRETIME", key) == (b":", DEADLINE)
                assert tenant.command("MOVEX", key, DEFAULT_TOKEN) == (b":", 0)


def move_check():
    with reference("redis") as address, Client(address) as client:
        numeric_moves(address, "redis")
        assert client.command("COMMAND", "INFO", "MOVEX") == (b"*", [(b"$", None)])
    with reference("kvrocks") as address:
        numeric_moves(address, "kvrocks")
        token_moves(address, "kvrocks")
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            numeric_moves(address, "kvslate")
            with Client(address) as client:
                for start in range(0, 4088, 512):
                    values = [str(i) for i in range(start, min(start + 512, 4088))]
                    assert client.command("SADD", "oversized", *values) == (b":", len(values))
                assert client.command("PEXPIREAT", "oversized", DEADLINE) == (b":", 1)
                assert client.command("MOVE", "oversized", 2) == (
                    b"-", b"ERR Kvslate value exceeds its relocation or serialization work limit"
                )
                assert client.command("SELECT", 2) == OK
                assert client.command("SCARD", "oversized") == (b":", 0)
            proc.kill()
            assert proc.wait(timeout=20) == -9
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("SCARD", "oversized") == (b":", 4088)
            assert client.command("PEXPIRETIME", "oversized") == (b":", DEADLINE)
            for db in (1, 2):
                assert client.command("SELECT", db) == OK
                for index, (_, read, expected) in enumerate(EXTENDED_VALUE_CASES):
                    key = b"move\x00\xff" + bytes([3, index])
                    assert client.command(read[0], key, *read[1:]) == expected
                    assert client.command("PEXPIRETIME", key) == (b":", DEADLINE)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **NAMESPACE_SETTINGS) as (proc, address):
            token_moves(address, "kvslate")
            with Client(address) as admin, Client(address) as tenant:
                setup_operator(admin)
                assert tenant.command("AUTH", BLUE_TOKEN) == OK
                assert admin.command("JSON.SET", "document", "$", b'{"active":true}') == OK
                assert admin.command("MOVEX", "document", BLUE_TOKEN) == (b":", 1)
                assert tenant.command("JSON.GET", "document") == (b"$", b'{"active":true}')

            proc.kill()
            assert proc.wait(timeout=20) == -9
        with daemon(data, **NAMESPACE_SETTINGS) as (_, address), Client(address) as client, Client(address) as tenant:
            setup_operator(client)
            assert tenant.command("AUTH", BLUE_TOKEN) == OK
            for index, (_, read, expected) in enumerate(EXTENDED_VALUE_CASES):
                key = b"movex\x00\xff" + bytes([3, index])
                assert client.command(read[0], key, *read[1:]) == expected
                assert client.command("PEXPIRETIME", key) == (b":", DEADLINE)
                assert tenant.command("EXISTS", key) == (b":", 0)
            assert tenant.command("JSON.GET", "document") == (b"$", b'{"active":true}')
            for index, (_, read, expected) in enumerate(VALUE_CASES):
                key = b"movex\x00\xff" + bytes([3, index])
                assert client.command(read[0], key, *read[1:]) == expected
                assert client.command("PEXPIRETIME", key) == (b":", DEADLINE)
                assert tenant.command("EXISTS", key) == (b":", 0)
    print("MOVE and MOVEX compared with both applicable pins, including isolation and SIGKILL")


def logical_db_rollback(baseline):
    import subprocess

    from .runner import admin, fixture_env

    with tempfile.TemporaryDirectory() as source, tempfile.TemporaryDirectory() as rollback:
        with daemon(source, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("SET", KEY, b"legacy", "PXAT", DEADLINE) == OK
        checkpoint = admin(source, {}, "checkpoint")
        with daemon(source, **OPERATOR) as (_, address), Client(address) as client:
            setup_operator(client)
            assert client.command("MOVE", "absent", 2) == (b":", 0)
            assert client.command("SELECT", 2) == OK
            assert client.command("GET", KEY) == (b"$", None)
        with daemon(source, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("GET", KEY) == (b"$", b"legacy")
        with daemon(source, **OPERATOR) as (proc, address), Client(address) as client:
            setup_operator(client)
            assert client.command("SELECT", 2) == OK
            assert client.command("SET", KEY, "scoped") == OK
            proc.kill()
            assert proc.wait(timeout=20) == -9
        old = subprocess.run([baseline], env=fixture_env(source, {}), capture_output=True, timeout=20)
        assert old.returncode != 0 and b"READY" not in old.stdout and b"Error: Format" in old.stderr, old
        with daemon(source, **OPERATOR) as (_, address), Client(address) as client:
            setup_operator(client)
            assert client.command("GET", KEY) == (b"$", b"legacy")
            assert client.command("PEXPIRETIME", KEY) == (b":", DEADLINE)
            assert client.command("SELECT", 2) == OK
            assert client.command("GET", KEY) == (b"$", b"scoped")
            assert client.command("FLUSHDB") == OK
            assert client.command("GET", KEY) == (b"$", None)
            assert client.command("SELECT", 0) == OK
            assert client.command("GET", KEY) == (b"$", b"legacy")
        assert admin(source, {}, "restore", checkpoint, "kvslate", "--local-dir", rollback).startswith("restored ")
        with daemon(rollback, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("PEXPIRETIME", KEY) == (b":", DEADLINE)
            assert client.command("GET", KEY) == (b"$", b"legacy")
    print("Logical DB reads leave the format unchanged, scoped writes activate format 10, and rollback passed")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-binary")
    parser.add_argument("--count-baseline-binary")
    parser.add_argument("--namespace-baseline-binary")
    parser.add_argument("--group", choices=["all", "flush", "relocate", "portable", "namespace", "move"], default="all")
    args = parser.parse_args()
    if args.group in ("all", "flush"):
        keyspace_recovery()
        count_workload()
        count_expiry()
        if args.count_baseline_binary:
            count_rollback(args.count_baseline_binary)
        if args.baseline_binary:
            epoch_rollback(args.baseline_binary)
    if args.group in ("all", "relocate"):
        relocation_check()
    if args.group in ("all", "portable"):
        portable_check()
    if args.group in ("all", "namespace"):
        namespace_check()
        if args.namespace_baseline_binary:
            namespace_rollback(args.namespace_baseline_binary)
    if args.group in ("all", "move"):
        move_check()
        if args.baseline_binary:
            logical_db_rollback(args.baseline_binary)

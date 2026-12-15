"""Pinned TS sample, query, bounds, and recovery checks."""

import math
import os
import subprocess
import tempfile
import time

from .keys import OPERATOR, setup_operator
from .runner import Client, ROOT, admin, daemon, fixture_env, frame, reference


KEY = b"series:\x00\xff"
OK = b"+", b"OK"
QUEUED = b"+", b"QUEUED"
LIMIT = b"-", b"ERR Kvslate time-series work limit exceeded"
WRONG = b"-", b"ERR Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value"


def samples(*pairs):
    return b"*", [(b"*", [(b":", timestamp), (b",", value)]) for timestamp, value in pairs]


def same(a, b):
    if a[0] != b[0]:
        return False
    if a[0] == b",":
        return math.isclose(a[1], b[1], rel_tol=1e-13, abs_tol=1e-13) or math.isnan(a[1]) and math.isnan(b[1])
    if a[0] == b"*" and a[1] is not None and b[1] is not None:
        return len(a[1]) == len(b[1]) and all(same(left, right) for left, right in zip(a[1], b[1]))
    return a == b


def compare(actual, expected, commands):
    for command in commands:
        a, b = actual.command(*command), expected.command(*command)
        assert same(a, b), (command, a, b)


def single_commands():
    return [
        ("TS.GET", KEY), ("TS.INFO", KEY), ("TS.ALTER", KEY), ("TS.DEL", KEY, "-", "+"),
        ("TS.RANGE", KEY, "-", "+"), ("TS.REVRANGE", KEY, "-", "+"),
        ("TS.CREATE", KEY, "RETENTION", 20, "CHUNK_SIZE", 100, "ENCODING", "COMPRESSED",
         "LABELS", b"binary\x00", b"x\xff", "region", "one"),
        ("TYPE", KEY), ("SCAN", 0, "TYPE", "timeseries"),
        ("TS.INFO", KEY, "DEBUG"), ("TS.GET", KEY, "LATEST"), ("TS.CREATE", KEY),
        ("TS.ADD", KEY, 100, 1.25), ("TS.ADD", KEY, 90, -3.5),
        ("TS.ADD", KEY, 79, 99), ("TS.ADD", KEY, 80, 0.5),
        ("TS.ADD", KEY, 100, 9), ("TS.ADD", KEY, 100, 9, "ON_DUPLICATE", "FIRST"),
        ("TS.ADD", KEY, 100, 2.5, "ON_DUPLICATE", "LAST"),
        ("TS.ADD", KEY, 100, 10, "ON_DUPLICATE", "MIN"),
        ("TS.ADD", KEY, 100, -500, "ON_DUPLICATE", "MAX"),
        ("TS.ADD", KEY, 100, 0.25, "ON_DUPLICATE", "SUM"),
        ("TS.GET", KEY), ("TS.RANGE", KEY, 90, 100), ("TS.REVRANGE", KEY, "-", "+", "COUNT", 2),
        ("TS.ALTER", KEY, "RETENTION", 5, "CHUNK_SIZE", 75, "DUPLICATE_POLICY", "LAST",
         "LABELS", "region", "one", "role", "api"),
        ("TS.RANGE", KEY, "-", "+"), ("TS.INFO", KEY),
        ("TS.ALTER", KEY, "RETENTION", 0), ("TS.RANGE", KEY, "-", "+"),
        ("TS.INCRBY", KEY, 10, "TIMESTAMP", 101), ("TS.DECRBY", KEY, 4, "TIMESTAMP", 101),
        ("TS.INCRBY", KEY, 1, "TIMESTAMP", 100), ("TS.GET", KEY),
        ("TS.DECRBY", "new", 4, "TIMESTAMP", 0, "RETENTION", 3, "LABELS", "region", "two"),
        ("TS.ADD", "added", 0, 8, "DUPLICATE_POLICY", "SUM", "LABELS", "region", "two"),
        ("TS.MADD", KEY, 106, 6, "new", 3, 3, "missing", 2, 7, KEY, 105, 5, "new", 0, 1),
        ("COMMAND", "GETKEYS", "TS.MADD", "abc", 1, 2, "def", 2, 3),
        ("TS.DEL", KEY, 105, 106), ("TS.DEL", KEY, 1, 0),
        ("TS.DEL", KEY, "-", "+"), ("TS.INFO", KEY), ("TYPE", KEY),
        ("TS.ADD", KEY, b"4\x00", 1), ("TS.ADD", KEY, 20, b"1\xff"),
        ("TS.CREATE", "bad-option", "RETENTION", -1),
        ("TS.CREATE", "bad-option", "ENCODING", "wrong"),
        ("TS.CREATE", "bad-option", "DUPLICATE_POLICY", "wrong"),
    ]


def range_commands():
    setup = [
        ("TS.CREATE", "s1", "LABELS", "group", "x", "node", "z"),
        ("TS.CREATE", "s2", "LABELS", "group", "x", "node", "a"),
        ("TS.CREATE", "s3", "LABELS", "group", "y"),
        ("TS.MADD", "s1", 1, 2, "s1", 4, 4, "s1", 27, 8,
         "s2", 1, 3, "s2", 5, 6, "s2", 26, 10),
        ("TS.RANGE", "s1", "-", "+", "FILTER_BY_TS", 4, 27),
        ("TS.RANGE", "s1", "-", "+", "FILTER_BY_VALUE", 3, 8),
        ("TS.RANGE", "s1", "-", "+", "FILTER_BY_VALUE", 3, 2),
        ("TS.RANGE", "s1", "-", "+", "ALIGN", 0),
        ("TS.RANGE", "s1", "-", "+", "COUNT", 0),
        ("TS.RANGE", "s1", "-", "+", "AGGREGATION", "SUM", 0),
        ("TS.RANGE", "s1", "-", "+", "EMPTY"),
        ("TS.RANGE", "s1", "-", "+", "LATEST", "AGGREGATION", "SUM", 10,
         "ALIGN", 5, "BUCKETTIMESTAMP", "END", "EMPTY"),
        ("TS.RANGE", "s1", "-", "+", "AGGREGATION", "SUM", 10,
         "ALIGN", 5, "BUCKETTIMESTAMP", "MID", "EMPTY"),
        ("TS.REVRANGE", "s1", 1, 27, "AGGREGATION", "SUM", 10, "ALIGN", "-", "COUNT", 2),
    ]
    aggregate = [
        (name, "s1", "-", "+", "AGGREGATION", kind, 10, "EMPTY")
        for name in ("TS.RANGE", "TS.REVRANGE")
        for kind in ("AVG", "SUM", "MIN", "MAX", "COUNT", "RANGE", "FIRST",
                     "STD.P", "STD.S", "VAR.P", "VAR.S")
    ]
    return setup + aggregate + [
        ("TS.QUERYINDEX", "group=(y,x)"),
        ("TS.QUERYINDEX", "group='x'"),
        ("TS.QUERYINDEX", "group=(x,y)", "node!=z"),
        ("TS.QUERYINDEX", "group=(x,y)", "node="),
        ("TS.QUERYINDEX", "group=(x,y)", "node!="),
        ("TS.QUERYINDEX", "group=()", "node!="),
        ("TS.QUERYINDEX", "group!=x"),
        ("TS.QUERYINDEX", "group"),
        ("TS.MGET", "FILTER", "group=(x,y)"),
        ("TS.MGET", "WITHLABELS", "LATEST", "FILTER", "group=x"),
        ("TS.MGET", "SELECTED_LABELS", "node", "missing", "group", "FILTER", "group=x"),
        ("TS.MGET", "FILTER", "group=missing"),
        ("TS.MRANGE", "-", "+", "WITHLABELS", "FILTER", "group=(x,y)"),
        ("TS.MREVRANGE", "-", "+", "SELECTED_LABELS", "node", "FILTER", "group=x"),
        ("TS.MRANGE", "-", "+", "COUNT", 1, "AGGREGATION", "SUM", 10, "FILTER", "group=x"),
        ("TS.MRANGE", "-", "+", "FILTER", "group=x", "GROUPBY", "group", "REDUCE", "SUM"),
        ("TS.MREVRANGE", "-", "+", "WITHLABELS", "FILTER", "group=x", "GROUPBY", "group", "REDUCE", "MAX"),
    ]


def rule_commands():
    source, target, other = b"raw\x00\xff", b"rollup\xff\x00", b"raw2"
    return [
        ("TS.CREATE", source, "RETENTION", 30, "DUPLICATE_POLICY", "LAST"),
        ("TS.CREATE", target),
        ("TS.CREATE", other),
        ("TS.CREATERULE", source, source, "AGGREGATION", "SUM", 10),
        ("TS.CREATERULE", source, "missing", "AGGREGATION", "SUM", 10),
        ("TS.CREATERULE", source, target, "AGGREGATION", "SUM", 0),
        ("TS.CREATERULE", source, target, "AGGREGATION", "SUM", 10, "*"),
        ("TS.CREATERULE", source, target, "AGGREGATION", "SUM", 10, 5),
        ("TS.CREATERULE", other, target, "AGGREGATION", "SUM", 10),
        ("TS.CREATERULE", target, other, "AGGREGATION", "SUM", 10),
        ("TS.INFO", source),
        ("TS.INFO", target),
        ("TS.ADD", source, 6, 1),
        ("TS.ADD", source, 7, 2),
        ("TS.GET", target, "LATEST"),
        ("TS.ADD", source, 16, 4),
        ("TS.RANGE", target, "-", "+", "LATEST"),
        ("TS.ADD", source, 7, 8),
        ("TS.RANGE", target, "-", "+"),
        ("TS.DEL", source, 6, 7),
        ("TS.GET", target),
        ("TS.INCRBY", source, 1, "TIMESTAMP", 16),
        ("TS.MADD", source, 17, 2, source, 26, 10),
        ("TS.GET", target),
        ("TS.CREATERULE", source, target, "AGGREGATION", "AVG", 10, 5),
        ("TS.INFO", source),
        ("DEL", target),
        ("TS.CREATE", target),
        ("TS.ADD", source, 37, 10),
        ("TS.GET", target),
        ("TS.INFO", target),
        ("TS.INFO", source),
        ("TS.CREATERULE", source, target, "AGGREGATION", "MAX", 10),
        ("PEXPIRE", target, 0),
        ("TS.ADD", source, 47, 2),
        ("TS.GET", target),
        ("TS.INFO", source),
        ("COMMAND", "GETKEYS", "TS.CREATERULE", source, target, "AGGREGATION", "SUM", 10),
    ]


def transaction_cases(actual, expected, addr, ref, proto):
    key = b"watch\xff\x00"
    batch = [
        ("TS.CREATE", key), ("WATCH", key), ("MULTI",), ("TS.ADD", key, 1, 2),
        ("TS.MADD", key, 2, 4, key, 3, 6), ("TS.REVRANGE", key, "-", "+"), ("EXEC",),
        ("TS.GET", key),
    ]
    for client in actual, expected:
        client.sock.sendall(b"".join(frame(*cmd) for cmd in batch))
    for cmd in batch:
        a, b = actual.reply(), expected.reply()
        assert same(a, b), (cmd, a, b)

    source, target = b"rule-watch-raw", b"rule-watch-rollup"
    rule_batch = [
        ("TS.CREATE", source), ("TS.CREATE", target), ("WATCH", source, target), ("MULTI",),
        ("TS.CREATERULE", source, target, "AGGREGATION", "SUM", 10),
        ("TS.ADD", source, 3, 8), ("TS.ADD", source, 12, 4), ("TS.GET", target), ("EXEC",),
    ]
    for client in actual, expected:
        client.sock.sendall(b"".join(frame(*cmd) for cmd in rule_batch))
    for cmd in rule_batch:
        a, b = actual.reply(), expected.reply()
        assert same(a, b), (cmd, a, b)

    for client, address in ((actual, addr), (expected, ref)):
        with Client(address) as peer:
            assert client.command("WATCH", key) == OK
            assert peer.command("TS.ADD", key, 4, 8) == (b":", 4)
            assert client.command("MULTI") == OK
            assert client.command("TS.DEL", key, "-", "+") == QUEUED
            assert client.command("EXEC") == (b"_" if proto == 3 else b"*" if client is actual else b"$", None)
            assert client.command("TS.GET", key) == samples((4, 8.0))
            start = time.time_ns() // 1_000_000
            for name, args in (("TS.ADD", ("*", 2)), ("TS.INCRBY", (2,)), ("TS.DECRBY", (2,))):
                tag, at = peer.command(name, name, *args)
                assert tag == b":" and start - 2000 <= at <= time.time_ns() // 1_000_000 + 2000


def wrong_types(actual, expected):
    compare(actual, expected, [
        ("SET", "other-type", b"important\x00"), ("TS.INFO", "other-type"),
        ("TS.ALTER", "other-type"), ("TS.GET", "other-type"),
        ("TS.DEL", "other-type", "-", "+"), ("TS.RANGE", "other-type", "-", "+"),
        ("TS.REVRANGE", "other-type", "-", "+"), ("TS.MADD", "other-type", 1, 2),
        ("TS.CREATERULE", "other-type", KEY, "AGGREGATION", "SUM", 10),
        ("TS.CREATERULE", KEY, "other-type", "AGGREGATION", "SUM", 10),
    ])
    cases = [("TS.CREATE",), ("TS.ADD", 2, 3), ("TS.INCRBY", 1), ("TS.DECRBY", 1)]
    for command, *args in cases:
        assert actual.command(command, "other-type", *args) == WRONG
        assert actual.command("GET", "other-type") == (b"$", b"important\x00")
        assert expected.command("SET", "other-type", b"important\x00") == OK
        assert expected.command(command, "other-type", *args)[0] != b"-"
        assert expected.command("TYPE", "other-type") == (b"+", b"timeseries")
    for value in "NaN", "-inf", "+inf":
        assert actual.command("TS.ADD", KEY, 9, value) == (b"-", b"ERR invalid value")


def limits(client):
    assert client.command("TS.CREATE", "limit") == OK
    for start in range(0, 4096, 300):
        indices = list(range(start, min(start + 300, 4096)))
        inputs = [part for index in indices for part in ("limit", index, 1)]
        assert client.command("TS.MADD", *inputs) == (b"*", [(b":", index) for index in indices])
    assert client.command("TS.CREATE", "small") == OK
    assert client.command("TS.ADD", "limit", 4096, 2) == LIMIT
    assert client.command("MULTI") == OK
    assert client.command("TS.MADD", "small", 1, 2, "limit", 4096, 2) == QUEUED
    assert client.command("EXEC") == (b"*", [LIMIT])
    assert client.command("TS.GET", "small") == samples()
    assert client.command("TS.GET", "limit") == samples((4095, 1.0))

    assert client.command("TS.CREATE", "gap") == OK
    assert client.command("TS.MADD", "gap", 1, 2, "gap", 1_000_000, 3) == (b"*", [(b":", 1), (b":", 1_000_000)])
    assert client.command("TS.RANGE", "gap", "-", "+", "AGGREGATION", "SUM", 1, "EMPTY") == LIMIT
    assert client.command("TS.REVRANGE", "gap", "-", "+", "AGGREGATION", "SUM", 1, "EMPTY", "COUNT", 2) == samples((2, 0.0), (1, 2.0))
    assert client.command("TS.CREATE", "large-labels", "LABELS", "opt", b"x" * (32 * 1024 + 1)) == LIMIT
    assert client.command("EXISTS", "large-labels") == (b":", 0)
    assert client.command("TS.QUERYINDEX", "group=x") == LIMIT
    assert client.command("TS.CREATE", "rollup-limit") == OK
    assert client.command("TS.CREATERULE", "limit", "rollup-limit", "AGGREGATION", "SUM", 10) == OK
    assert client.command("TS.DEL", "limit", 0, 0) == LIMIT
    assert client.command("TS.RANGE", "limit", 0, 0) == samples((0, 1.0))
    assert client.command("TS.GET", "rollup-limit") == samples()


def migration_rejected(addr):
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, destination):
        endpoints = [f"{host}:{port}" for host, port in (addr, destination)]
        result = subprocess.run([ROOT / "target/debug/kvslate-migrate", "copy", *endpoints],
                                capture_output=True, text=True, timeout=30)
        assert result.returncode and "unsupported_types" in result.stdout and "timeseries" in result.stdout, result
        with Client(destination) as target:
            assert target.command("KEYS", "*") == (b"*", [])


def recover():
    baseline = os.environ.get("KVSLATE_TS_BASELINE")
    deadline = time.time_ns() // 1_000_000 + 120_000
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **OPERATOR) as (_, addr), Client(addr) as old:
            setup_operator(old)
            assert old.command("FLUSHDB") == OK
            assert old.command("TDIGEST.CREATE", "prior-format") == OK
        checkpoint = admin(data, {}, "checkpoint")
        with daemon(data, **OPERATOR) as (writer, addr), Client(addr) as client:
            setup_operator(client)
            assert client.command("TS.CREATE", KEY, "ENCODING", "COMPRESSED", "LABELS", b"b\xff", b"\x00") == OK
            assert client.command("TS.ADD", KEY, 0, -12.5) == (b":", 0)
            assert client.command("TS.ADD", KEY, 50, 1.25) == (b":", 50)
            assert client.command("TS.ADD", KEY, 3, 2.5) == (b":", 3)
            assert client.command("TS.CREATE", "rollup") == OK
            assert client.command("TS.CREATERULE", KEY, "rollup", "AGGREGATION", "SUM", 10) == OK
            assert client.command("TS.ADD", KEY, 55, 0.25) == (b":", 55)
            assert client.command("TS.GET", "rollup") == samples((0, -10.0))
            assert client.command("PEXPIRE", KEY, 100_000) == (b":", 1)
            assert client.command("EXPIRE", KEY, 100) == (b":", 1)
            assert client.command("EXPIREAT", KEY, deadline // 1000) == (b":", 1)
            assert client.command("PEXPIREAT", KEY, deadline) == (b":", 1)
            assert client.command("EXPIRETIME", KEY) == (b":", (deadline + 500) // 1000)
            assert client.command("PTTL", KEY)[1] > 0
            assert client.command("TTL", KEY)[1] > 0
            assert client.command("EXISTS", KEY) == (b":", 1)
            assert client.command("SCAN", 0, "TYPE", "timeseries") == (b"*", [(b"$", b"0"), (b"*", [(b"$", b"rollup"), (b"$", KEY)])])
            assert client.command("MEMORY", "USAGE", KEY)[1] > 0
            assert client.command("OBJECT", "DUMP", KEY)[0] == b"*"
            assert client.command("OBJECT", "ENCODING", KEY) == (b"$", b"inline")
            assert client.command("TS.ADD", "unlink", 1, 1) == (b":", 1)
            assert client.command("UNLINK", "unlink") == (b":", 1)
            assert client.command("TS.ADD", "delete", 1, 1) == (b":", 1)
            assert client.command("DEL", "delete") == (b":", 1)
            writer.kill()
            assert writer.wait(timeout=20) == -9
        if baseline:
            old = subprocess.run([baseline], env=fixture_env(data, {}), capture_output=True, timeout=20)
            assert old.returncode and b"READY" not in old.stdout and b"Error: Format" in old.stderr, old
        with daemon(data) as (_, addr), Client(addr) as client:
            assert client.command("TS.RANGE", KEY, "-", "+") == samples((0, -12.5), (3, 2.5), (50, 1.25), (55, 0.25))
            assert client.command("TS.GET", "rollup") == samples((0, -10.0))
            assert client.command("TS.ADD", KEY, 60, 3.0) == (b":", 60)
            assert client.command("TS.GET", "rollup") == samples((50, 1.5))
            assert client.command("PEXPIRETIME", KEY) == (b":", deadline)
            assert client.command("TS.QUERYINDEX", b"b\xff=\x00") == (b"*", [(b"$", KEY)])
            assert client.command("EXISTS", "unlink", "delete") == (b":", 0)
            assert client.command("TYPE", "prior-format") == (b"+", b"TDIS-TYPE")
            migration_rejected(addr)
        with tempfile.TemporaryDirectory() as restored:
            assert admin(data, {}, "restore", checkpoint, "kvslate", "--local-dir", restored).startswith("restored ")
            options = {"binary": baseline} if baseline else {}
            with daemon(restored, **options) as (_, addr), Client(addr) as old:
                assert old.command("TYPE", "prior-format") == (b"+", b"TDIS-TYPE")
                assert old.command("EXISTS", KEY) == (b":", 0)


def replace_module_body_version(dump):
    # Recompute the checksum so RESTORE reaches the value codec.
    changed = bytearray(dump[:-8])
    assert changed[0:2] == bytes([7, 0x81]) and changed[10] == 5
    length_first_byte = changed[11]
    body = 12 if length_first_byte < 64 else 13 if length_first_byte < 128 else 16
    changed[body] = 0xFF
    crc = 0
    for byte in changed:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x95AC9329AC4BC9B5 if crc & 1 else 0)
    return bytes(changed) + crc.to_bytes(8, "little")


def portable_values():
    from .tdigest import info as digest_info

    digest = b"copy:digest\x00\xff"
    series = b"copy:series\x00\xff"
    rollup = b"copy:rollup\xff"
    deadline = time.time_ns() // 1_000_000 + 120_000
    create = [
        ("TDIGEST.CREATE", digest, "COMPRESSION", 67),
        ("TDIGEST.ADD", digest, -11, 9, 21),
        ("TDIGEST.QUANTILE", digest, 0, 1),
        ("TDIGEST.ADD", digest, 7),
        ("TS.CREATE", series, "ENCODING", "COMPRESSED", "LABELS", b"binary\0", b"\xff"),
        ("TS.CREATE", rollup),
        ("TS.CREATERULE", series, rollup, "AGGREGATION", "SUM", 10),
        ("TS.MADD", series, 1, -4.0, series, 3, 1.25, series, 12, 2.5),
    ]
    with tempfile.TemporaryDirectory() as data, reference("kvrocks") as rocks, reference("redis") as redis:
        with daemon(data) as (writer, address), Client(address) as client, Client(rocks) as kvrocks, Client(redis) as stock:
            compare(client, kvrocks, create)
            for key in digest, series, rollup:
                compare(client, kvrocks, [
                    ("PEXPIREAT", key, deadline),
                    ("COPY", key, key + b":copy"),
                    ("PEXPIRETIME", key + b":copy"),
                    ("RENAME", key + b":copy", key + b":renamed"),
                ])
            expected_digest = digest_info(client, digest)
            assert expected_digest[b"Unmerged nodes"] == 1 and digest_info(client, digest + b":renamed") == expected_digest
            compare(client, kvrocks, [
                ("TDIGEST.INFO", digest + b":renamed"),
                ("TS.INFO", series + b":renamed"),
                ("TS.INFO", rollup + b":renamed"),
            ])
            dumps = {}
            for key in digest, series, rollup:
                tag, dump = client.command("DUMP", key)
                assert tag == b"$" and dump[-10:-8] == b"\x0b\x00"
                assert kvrocks.command("DUMP", key) == (b"-", b"ERR Invalid or Not supported object type")
                for peer in kvrocks, stock:
                    assert peer.command("RESTORE", key + b":foreign", 0, dump)[0] == b"-"
                    assert peer.command("EXISTS", key + b":foreign") == (b":", 0)
                assert client.command("RESTORE", key + b":restored", deadline, dump, "ABSTTL") == OK
                assert client.command("DUMP", key + b":restored") == (b"$", dump)
                assert client.command("PEXPIRETIME", key + b":restored") == (b":", deadline)
                assert client.command("RESTORE", key + b":restored", 1, replace_module_body_version(dump), "REPLACE") == (b"-", b"ERR Bad data format")
                assert client.command("DUMP", key + b":restored") == (b"$", dump)
                assert client.command("PEXPIRETIME", key + b":restored") == (b":", deadline)
                assert client.command("RESTORE", key + b":bad", 0, dump[:-1])[0] == b"-"
                assert client.command("EXISTS", key + b":bad") == (b":", 0)
                dumps[key] = dump
            assert client.command("COPY", digest, b"scoped:digest", "DB", 2) == (b":", 1)
            assert client.command("COPY", series, b"scoped:series", "DB", 2) == (b":", 1)
            writer.kill()
            assert writer.wait(timeout=20) == -9
        with daemon(data) as (_, address), Client(address) as client:
            for key, dump in dumps.items():
                assert client.command("DUMP", key + b":restored") == (b"$", dump)
                assert client.command("PEXPIRETIME", key + b":restored") == (b":", deadline)
            assert digest_info(client, digest + b":restored") == expected_digest
            assert client.command("TS.RANGE", series + b":restored", "-", "+") == samples((1, -4.0), (3, 1.25), (12, 2.5))
            assert client.command("TS.GET", rollup + b":restored") == samples((0, -2.75))
            assert client.command("TS.ADD", series, 25, 8) == (b":", 25)
            assert client.command("TS.GET", rollup) == samples((10, 2.5))
            assert client.command("TS.GET", rollup + b":restored") == samples((0, -2.75))
            assert client.command("SELECT", 2) == OK
            assert client.command("DUMP", "scoped:digest") == (b"$", dumps[digest])
            assert client.command("DUMP", "scoped:series") == (b"$", dumps[series])


def main():
    names = ["ADD", "ALTER", "CREATE", "CREATERULE", "DECRBY", "DEL", "GET", "INCRBY", "INFO",
             "MADD", "MGET", "MRANGE", "MREVRANGE", "QUERYINDEX", "RANGE", "REVRANGE"]
    with reference("redis") as redis, Client(redis) as client:
        assert client.command("COMMAND", "INFO", *[f"TS.{name}" for name in names]) == (b"*", [(b"$", None)] * len(names))
    for proto in 2, 3:
        with tempfile.TemporaryDirectory() as data, daemon(data) as (_, addr), reference("kvrocks") as ref, Client(addr) as actual, Client(ref) as expected:
            for client in actual, expected:
                assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
            compare(actual, expected, single_commands() + range_commands() + rule_commands())
            transaction_cases(actual, expected, addr, ref, proto)
            wrong_types(actual, expected)
            migration_rejected(ref)
            if proto == 2:
                limits(actual)
        print(f"TS RESP{proto}: pinned samples, retention, range and label aggregation, pipeline and WATCH/EXEC passed")
    recover()
    portable_values()
    print("TS: generic lifecycle, bounded mutations and queries, migration rejection, portable values, SIGKILL and rollback passed")


if __name__ == "__main__":
    main()

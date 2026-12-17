"""Pinned wire and atomicity checks for the sorted-integer commands."""

import argparse
import random
import subprocess
import tempfile
import time
from pathlib import Path

from .bloom import OK, QUEUED, WRONG, absent_from_redis, integers, pipeline
from .runner import Client, DEFAULT_BINARY, compare, daemon, fixture_env, reference

NAMES = ("SIADD", "SIREM", "SIEXISTS", "SICARD", "SIRANGE", "SIREVRANGE", "SIRANGEBYVALUE", "SIREVRANGEBYVALUE")
MAX = (1 << 64) - 1
LIMIT = (b"-", b"ERR Kvslate sorted-integer command exceeds its work limit")
SYNTAX = (b"-", b"ERR syntax error")


def members(*ids):
    return b"*", [(b"$", str(id).encode()) for id in ids]


def dump_as_set(actual, pin, redis, protocol):
    expected = set(members(0, 16, 9007199254740993, MAX)[1])
    for index, source in enumerate((pin, actual)):
        key = f"si-dump-{protocol}-{index}"
        assert source.command("SIADD", key, 0, 16, 9007199254740993, MAX) == (b":", 4)
        tag, payload = source.command("DUMP", key)
        assert tag == b"$" and payload, (tag, payload)
        for target in (actual, pin, redis):
            assert target.command("RESTORE", key + "-set", 0, payload, "REPLACE") == OK
            assert target.command("TYPE", key + "-set") == (b"+", b"set")
            tag, elements = target.command("SMEMBERS", key + "-set")
            assert tag in (b"*", b"~") and set(elements) == expected, elements


def compare_pin(actual, expected, observer, pin_observer, protocol):
    for client in (actual, expected, observer, pin_observer):
        assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
    key = b"ordered\0\xff" + bytes([protocol])
    missing = b"missing" + bytes([protocol])
    wrong = b"wrong" + bytes([protocol])
    compare(actual, expected, [
        ("SICARD", missing), ("SIREM", missing, 1, 2), ("SIEXISTS", missing, 0, MAX),
        ("SIRANGE", missing, 0, 0), ("SIREVRANGE", missing, 0, 1),
        ("SIRANGEBYVALUE", missing, 0, 10), ("SIREVRANGEBYVALUE", missing, 10, 0),
        ("SIADD", key, MAX, 0, 1, 256, "0002", 2**63, 2**63 - 1, 7, 9),
        ("SIADD", key, "02", 7, MAX),
        ("SICARD", key), ("TYPE", key), ("SIEXISTS", key, 0, MAX, 991, 0, 2**63),
        ("SIRANGE", key, 0, 0), ("SIREVRANGE", key, 0, 0),
        ("SIRANGE", key, 1, 3), ("SIREVRANGE", key, 2, 2),
        ("SIRANGE", key, 0, 4, "CURSOR", 0),
        ("SIRANGE", key, 0, 3, "cursor", 7), ("SIRANGE", key, 1, 3, "CURSOR", 5),
        ("SIRANGE", key, 1, 2, "CURSOR", MAX), ("SIRANGE", key, MAX, MAX),
        ("SIREVRANGE", key, 0, 5, "CURSOR", 7), ("SIREVRANGE", key, 1, 0, "CURSOR", 8),
        ("SIREVRANGE", key, 0, 2, "CURSOR", MAX), ("SIREVRANGE", key, 0, 2, "CURSOR", 0),
        ("SIRANGEBYVALUE", key, "-inf", "+inf"), ("SIREVRANGEBYVALUE", key, "+inf", "-inf"),
        ("SIRANGEBYVALUE", key, 0, 7), ("SIREVRANGEBYVALUE", key, 7, 0),
        ("SIRANGEBYVALUE", key, "(0", "(7"), ("SIREVRANGEBYVALUE", key, "(7", "(0"),
        ("SIRANGEBYVALUE", key, 8, 7), ("SIRANGEBYVALUE", key, f"({MAX}", "+inf"),
        ("SIREVRANGEBYVALUE", key, "(0", "-inf"), ("SIRANGEBYVALUE", key, 0, 0),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", 1, 2), ("SIREVRANGEBYVALUE", key, 7, 0, "limit", 1, 2),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", -1, 2),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", 1, -2),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", 1, 0),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", 18, 0),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", 0, 2**31),
        ("SIRANGEBYVALUE", key, "bad", 7), ("SIRANGEBYVALUE", key, 0, "bad"),
        ("SIREVRANGEBYVALUE", key, "-inf", "+inf"), ("SIRANGE", key, -1, 1),
        ("SIRANGE", key, 0, 1, "INVALID", 0), ("SIREVRANGE", key, 0, 1, "CURSOR", -1),
        ("SIADD", key, 14, MAX + 1), ("SIADD", key, "+1"), ("SIADD", key, "-0"),
        ("SIREM", key, 1, b"bad\x00\xff"), ("SIEXISTS", key, 1, MAX + 1),
        ("SIREM", key, 1, 1999), ("SIEXISTS", key, 1), ("SICARD", key),
        ("SET", wrong, b"\xff"),
    ])
    for args in (
        ("SIADD", wrong, 1), ("SIREM", wrong, 1), ("SIEXISTS", wrong, 1), ("SICARD", wrong),
        ("SIRANGE", wrong, 0, 2), ("SIREVRANGE", wrong, 0, 2),
        ("SIRANGEBYVALUE", wrong, 0, 2), ("SIREVRANGEBYVALUE", wrong, 2, 0),
    ):
        assert actual.command(*args) == (b"-", WRONG)
        assert expected.command(*args) == (b"-", b"ERR Invalid argument: " + WRONG)
    partials = [
        ("SIRANGE", key, 0, 1, "CURSOR"),
        ("SIREVRANGE", key, 0, 1, "CURSOR", 7, "extra"),
        ("SIRANGEBYVALUE", key, 0, 7, "LIMIT", 1),
        ("SIREVRANGEBYVALUE", key, 9, 0, "LIMIT", 1, 1, "extra"),
    ]
    for args in partials:
        assert actual.command(*args) == SYNTAX
        assert expected.command(*args)[0] == b"*"
    commands = [("SIADD", key, 11), ("SIEXISTS", key, 11, MAX, 1, 11), ("SICARD", key)]
    assert pipeline(actual, commands) == pipeline(expected, commands)
    for client, other in ((actual, observer), (expected, pin_observer)):
        assert pipeline(client, [
            ("WATCH", key), ("MULTI",), ("SIADD", key, 12), ("SIREM", key, 11),
            ("SIEXISTS", key, 11, 12), ("EXEC",),
        ]) == [OK, OK, QUEUED, QUEUED, QUEUED, (b"*", [(b":", 1), (b":", 1), integers(0, 1)])]
        null_tag = b"_" if protocol == 3 else (b"*" if client is actual else b"$")
        for write, result in [(("SIADD", key, 89), 1), (("SIADD", key, 89), 0), (("SIREM", key, 9199), 0)]:
            assert pipeline(client, [("WATCH", key), ("MULTI",), ("SICARD", key)]) == [OK, OK, QUEUED]
            assert other.command(*write) == (b":", result)
            assert client.command("EXEC") == (null_tag, None)
    return key


def seeded_ranges(actual, expected):
    rng = random.Random(278923)
    keys = [b"random\x00\xff", b"random\x00\xfe"]
    ids = [0, 1, 255, 256, 65535, 65536, 1 << 63, MAX] + [rng.randrange(1 << 64) for _ in range(56)]
    for key in keys:
        compare(actual, expected, [("SIADD", key, *rng.sample(ids, 32))])
    operations = []
    for _ in range(150):
        key = rng.choice(keys)
        a, b = sorted(rng.sample(ids, 2))
        reverse = rng.randrange(2)
        by_value = "SIREVRANGEBYVALUE" if reverse else "SIRANGEBYVALUE"
        by_rank = "SIREVRANGE" if reverse else "SIRANGE"
        first, second = (b, a) if reverse else (a, b)
        operations.extend([
            (rng.choice(["SIADD", "SIREM"]), key, first),
            ("SIEXISTS", key, first, second, first, 0, MAX),
            (by_value, key, first, second, "LIMIT", rng.randrange(-1, 8), rng.randrange(-2, 8)),
            (by_rank, key, rng.randrange(8), rng.randrange(8), "CURSOR", rng.choice(ids)),
            ("SICARD", key),
        ])
    compare(actual, expected, operations)
    print(f"Sorted integers fixed-seed corpus: {len(operations)} Kvrocks differential replies")


def distinct_duplicates(actual, expected):
    key = b"duplicates"
    assert actual.command("SIADD", key, 1, 1, "0001", 2) == (b":", 2)
    assert expected.command("SIADD", key, 1, 1, "0001", 2) == (b":", 4)
    assert actual.command("SICARD", key) == (b":", 2)
    assert expected.command("SICARD", key) == (b":", 4)
    assert actual.command("SIREM", key, 1, 1) == (b":", 1)
    assert expected.command("SIREM", key, 1, 1) == (b":", 2)
    assert actual.command("SICARD", key) == (b":", 1)
    assert expected.command("SICARD", key) == (b":", 2)
    assert actual.command("SIREM", key, 2, 2, 2) == (b":", 1)
    assert actual.command("TYPE", key) == (b"+", b"none")
    assert actual.command("SICARD", key) == (b":", 0)


def local_limits(client):
    big = b"bounded"
    for start in range(1, 4097, 512):
        assert client.command("SIADD", big, *range(start, start + 512)) == (b":", 512)
    assert client.command("SIREVRANGE", big, 0, 0) == members(*range(4096, 0, -1))
    assert client.command("SIADD", big, 4097) == (b":", 1)
    assert client.command("SICARD", big) == (b":", 4097)
    assert client.command("SIRANGE", big, 0, 0) == members(*range(1, 4098))
    assert client.command("SIREVRANGE", big, 4096, 1) == members(1)
    assert client.command("SIRANGEBYVALUE", big, 1, 4097) == members(*range(1, 4098))
    assert client.command("SIRANGEBYVALUE", big, 4096, 4097) == members(4096, 4097)
    assert client.command("SIREVRANGEBYVALUE", big, 4097, 4096) == members(4097, 4096)
    assert client.command("SIRANGE", big, 0, 1, "CURSOR", 4096) == members(4097)
    long_key = b"\x00" * 20000
    assert client.command("SIADD", long_key, *range(52)) == (b":", 52)
    assert client.command("PEXPIRE", long_key, 120000) == (b":", 1)
    deadline = client.command("PEXPIRETIME", long_key)
    assert client.command("SIADD", long_key, *range(1, 54)) == LIMIT
    assert client.command("SIREM", long_key, *range(53)) == LIMIT
    assert client.command("SIEXISTS", long_key, *range(53)) == LIMIT
    assert client.command("SIRANGEBYVALUE", long_key, 0, 60) == members(*range(52))
    assert client.command("PEXPIRETIME", long_key) == deadline


def generic_keys(client, key):
    assert client.command("TYPE", key) == (b"+", b"sortedint")
    assert client.command("EXISTS", key, key) == (b":", 2)
    assert (b"$", key) in client.command("SCAN", 0, "TYPE", "sortedint", "COUNT", 128)[1][1][1]
    assert client.command("OBJECT", "ENCODING", key) == (b"$", b"slatedb-generation")
    assert client.command("MEMORY", "USAGE", key)[1] > 0
    tag, fields = client.command("OBJECT", "DUMP", key)
    assert tag == b"*" and dict(zip(fields[::2], fields[1::2]))[(b"$", b"type")] == (b"$", b"sortedint")
    assert client.command("TTL", key) == client.command("PTTL", key) == (b":", -1)
    assert client.command("EXPIRE", key, 60) == (b":", 1)
    assert client.command("TTL", key)[1] in (59, 60)
    assert client.command("PERSIST", key) == (b":", 1)
    deadline = time.time_ns() // 1_000_000 + 120_000
    assert client.command("PEXPIREAT", key, deadline) == (b":", 1)
    assert client.command("PEXPIRETIME", key) == (b":", deadline)
    assert 0 < client.command("PTTL", key)[1] <= 120_000
    assert client.command("EXPIREAT", key, deadline // 1000, "NX") == (b":", 0)
    assert client.command("SIADD", key, 900) == (b":", 1)
    assert client.command("SIREM", key, 12) == (b":", 1)
    assert client.command("PEXPIRETIME", key) == (b":", deadline)
    return deadline


def check_old_marker(baseline):
    with tempfile.TemporaryDirectory() as data:
        # Sorted integers enable marker 5 before Bloom enables marker 4.
        with daemon(data, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("SET", "earlier", "string") == OK
        with daemon(data) as (process, address), Client(address) as client:
            assert client.command("SIADD", "ordered", 0, MAX) == (b":", 2)
            assert client.command("BF.ADD", "filter", "item") == (b":", 1)
            process.kill()
            assert process.wait(timeout=15) == -9
        old = subprocess.run([baseline], env=fixture_env(data, {}), capture_output=True, timeout=15)
        assert old.returncode != 0 and b"Error: Format" in old.stderr and b"READY" not in old.stdout, old
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("SIRANGEBYVALUE", "ordered", "-inf", "+inf") == members(0, MAX)
            assert client.command("BF.EXISTS", "filter", "item") == (b":", 1)


def reject_import(source, target, *, pin=False):
    endpoints = [f"{host}:{port}" for host, port in (source, target)]
    result = subprocess.run(
        [DEFAULT_BINARY.with_name("kvslate-migrate"), "copy", *endpoints],
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 1, result
    if pin:
        # The pinned server overcounts duplicates. Preflight detects the
        # disagreement between its cardinality and the rows it returns.
        assert "SIRANGEBYVALUE count differs from live SICARD" in result.stderr, result
    else:
        assert "oversize_collections: 1" in result.stdout, result
        assert "outside the migration contract" in result.stderr, result
    with Client(target) as client:
        assert client.command("KEYS", "*") == (b"*", [])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-binary", type=Path)
    args = parser.parse_args()
    absent_from_redis(NAMES)
    with tempfile.TemporaryDirectory() as data, tempfile.TemporaryDirectory() as destination:
        with reference("kvrocks") as pin, reference("redis") as stock, Client(stock) as redis, \
             daemon(data) as (process, address), daemon(destination) as (_, target):
            with Client(address) as actual, Client(pin) as expected, Client(address) as observer, Client(pin) as pin_observer:
                for protocol in (2, 3):
                    key = compare_pin(actual, expected, observer, pin_observer, protocol)
                    redis.command("HELLO", protocol)
                    dump_as_set(actual, expected, redis, protocol)
                distinct_duplicates(actual, expected)
                seeded_ranges(actual, expected)
                local_limits(actual)
                deadline = generic_keys(actual, key)
                digest = actual.command("SIRANGEBYVALUE", key, "-inf", "+inf")
                assert actual.command("SIADD", "retired", *range(20)) == (b":", 20)
                assert actual.command("UNLINK", "retired") == (b":", 1)
                assert actual.command("SIADD", "retired", 44) == (b":", 1)
                assert actual.command("SIADD", "deleted", 10) == (b":", 1)
                assert actual.command("DEL", "deleted") == (b":", 1)
                assert actual.command("SET", "copyable", "blocked-by-preflight") == OK
                assert expected.command("SET", "copyable", "blocked-by-preflight") == OK
                reject_import(pin, target, pin=True)
                reject_import(address, target)
                process.kill()
                assert process.wait(timeout=15) == -9
        with daemon(data) as (_, address), Client(address) as client, daemon(destination) as (_, target):
            assert client.command("SIRANGEBYVALUE", key, "-inf", "+inf") == digest
            assert client.command("PEXPIRETIME", key) == (b":", deadline)
            assert client.command("SIRANGEBYVALUE", "retired", "-inf", "+inf") == members(44)
            assert client.command("TYPE", "deleted") == (b"+", b"none")
            reject_import(address, target)
    if args.baseline_binary:
        check_old_marker(args.baseline_binary.resolve())
        print("Sorted integers format marker: coexists with Bloom and rejects a daemon without marker 5")
    print("Sorted integers: eight commands, both protocols, WATCH/EXEC, limits, preflight and SIGKILL passed")


if __name__ == "__main__":
    main()

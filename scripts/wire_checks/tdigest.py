"""Differential and recovery fixtures for the bounded t-digest family."""

import math
import os
import random
import subprocess
import tempfile
import time

from .runner import Client, ROOT, admin, compare, daemon, fixture_env, frame, reference


OK = b"+", b"OK"
QUEUED = b"+", b"QUEUED"
WRONG = b"-", b"ERR Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value"
MISSING = b"-", b"ERR key does not exist"
KEY = b"digest:\x00\xff"


def comparable(reply):
    tag, data = reply
    if tag == b"," and math.isnan(data):
        return tag, "nan"
    if tag == b"*" and data is not None:
        return tag, [comparable(value) for value in data]
    return reply


def finite_cases(key):
    return [
        ("TDIGEST.CREATE", key, "cOmPrEsSiOn", 25),
        ("TDIGEST.CREATE", key),
        ("TYPE", key),
        ("SCAN", 0, "TYPE", "TDIS-TYPE"),
        ("TDIGEST.INFO", key),
        ("TDIGEST.MIN", key),
        ("TDIGEST.MAX", key),
        ("TDIGEST.RANK", key, -1, -3),
        ("TDIGEST.REVRANK", key, 1, 2),
        ("TDIGEST.BYRANK", key, 0, 2),
        ("TDIGEST.BYREVRANK", key, 2, 0),
        ("TDIGEST.QUANTILE", key, -1, 0, 1),
        ("TDIGEST.CDF", key, 10, -5),
        ("TDIGEST.TRIMMED_MEAN", key, 0, 1),
        ("TDIGEST.ADD", key, 10, 20, 30, 30, 30),
        ("TDIGEST.INFO", key),
        ("TDIGEST.MIN", key),
        ("TDIGEST.MAX", key),
        ("TDIGEST.QUANTILE", key, 0, ".2", ".25", ".4", ".5", ".7", ".8", 1),
        ("TDIGEST.INFO", key),
        ("TDIGEST.RANK", key, 30, 0, 20, 10, 25, 30, 31),
        ("TDIGEST.REVRANK", key, 31, 30, 15, 0, 10, 20, 30),
        ("TDIGEST.BYRANK", key, 6, 1, 0, 1, 4),
        ("TDIGEST.BYREVRANK", key, 6, 1, 0, 1, 4),
        ("TDIGEST.CDF", key, 0, 10, 20, 21, 30, 30, 31),
        ("TDIGEST.TRIMMED_MEAN", key, ".1", ".9"),
        ("TDIGEST.TRIMMED_MEAN", key, ".22", ".53"),
        ("TDIGEST.QUANTILE", key, 1.1),
        ("TDIGEST.BYRANK", key, -1),
        ("TDIGEST.BYREVRANK", key, "bad"),
        ("TDIGEST.RANK", key, 20, "2e1"),
        ("TDIGEST.CDF", key, "nan"),
        ("TDIGEST.ADD", key, 40, b"1\x00"),
        ("TDIGEST.TRIMMED_MEAN", key, "nan", 1),
        ("TDIGEST.TRIMMED_MEAN", key, 0, "x"),
        ("TDIGEST.TRIMMED_MEAN", key, 0, 2),
        ("TDIGEST.TRIMMED_MEAN", key, ".5", ".5"),
        ("TDIGEST.INFO", key),
    ]


def numeric_spelling():
    for index, number in enumerate(("1e-7", "1e-5", "0.0001", "1e15", "1e16", "-0", "4.9406564584124654e-324")):
        key = f"decimal:{index}"
        yield ("TDIGEST.CREATE", key)
        yield ("TDIGEST.ADD", key, number)
        yield ("TDIGEST.MIN", key)
        yield ("TDIGEST.MAX", key)
        yield ("TDIGEST.BYRANK", key, "-0", "01")
        yield ("TDIGEST.QUANTILE", key, 0)
        yield ("TDIGEST.CDF", key, number, "-inf", "+inf")
        yield ("TDIGEST.RANK", key, "inf")
        yield ("TDIGEST.REVRANK", key, "-inf")


def merge_cases(key):
    dest = key + b":merge"
    other = key + b":other"
    empty = key + b":empty"
    return [
        ("TDIGEST.CREATE", empty),
        ("TDIGEST.CREATE", other, "COMPRESSION", 10),
        ("TDIGEST.ADD", other, -4, -2, 20),
        ("TDIGEST.MERGE", dest, 3, key, other, empty),
        ("TDIGEST.INFO", dest),
        ("TDIGEST.INFO", other),
        ("TDIGEST.BYRANK", dest, *range(9)),
        ("TDIGEST.MERGE", dest, 1, key),
        ("TDIGEST.INFO", dest),
        ("TDIGEST.MERGE", dest, 2, other, other, "OVERRIDE", "COMPRESSION", 500),
        ("TDIGEST.INFO", dest),
        ("TDIGEST.BYRANK", dest, *range(7)),
        ("TDIGEST.MERGE", dest, 1, dest, "COMPRESSION", 50),
        ("TDIGEST.INFO", dest),
        ("TDIGEST.MERGE", dest, 1, empty, "OVERRIDE"),
        ("TDIGEST.INFO", dest),
        ("TDIGEST.BYREVRANK", dest, 0, 2),
        ("TDIGEST.MERGE", dest, 1, "missing"),
        ("TDIGEST.MERGE", dest, 0, key),
        ("TDIGEST.MERGE", dest, 2, key),
        ("TDIGEST.MERGE", dest, 1, key, "unknown-option"),
        ("TDIGEST.MERGE", dest, 1, key, "COMPRESSION", -1),
        ("COMMAND", "GETKEYS", "TDIGEST.MERGE", dest, 2, key, dest, "OVERRIDE"),
        ("TDIGEST.RESET", key),
        ("TDIGEST.RESET", key),
        ("TDIGEST.INFO", key),
        ("DEL", key, dest, other, empty),
    ]


def transactions(actual, expected, addr, ref, proto):
    args = [
        ("TDIGEST.CREATE", KEY),
        ("WATCH", KEY),
        ("MULTI",),
        ("TDIGEST.ADD", KEY, -8, -2, 40),
        ("TDIGEST.QUANTILE", KEY, 0, 1),
        ("TDIGEST.INFO", KEY),
        ("EXEC",),
        ("TDIGEST.BYRANK", KEY, 1),
    ]
    for client in (actual, expected):
        client.sock.sendall(b"".join(frame(*request) for request in args))
    for request in args:
        a, b = actual.reply(), expected.reply()
        assert a == b, (request, a, b)

    for client, address in ((actual, addr), (expected, ref)):
        with Client(address) as peer:
            assert peer.command("TDIGEST.ADD", KEY, "1.25") == OK
            assert client.command("WATCH", KEY) == OK
            assert peer.command("TDIGEST.CDF", KEY, 5)[0] == b"*"
            assert client.command("MULTI") == OK
            assert client.command("TDIGEST.MIN", KEY) == QUEUED
            assert client.command("EXEC") == (b"*", [(b"$", b"-8")])
            assert client.command("WATCH", KEY) == OK
            assert peer.command("TDIGEST.ADD", KEY, "42") == OK
            assert client.command("MULTI") == OK
            assert client.command("TDIGEST.RESET", KEY) == QUEUED
            null_tag = b"_" if proto == 3 else (b"*" if client is actual else b"$")
            assert client.command("EXEC") == (null_tag, None)
            assert client.command("TDIGEST.MAX", KEY) == (b"$", b"42")


def info(client, key):
    tag, fields = client.command("TDIGEST.INFO", key)
    pairs = zip(fields[::2], fields[1::2]) if tag == b"*" else fields
    return {key[1]: value[1] for key, value in pairs}


def approximations(actual, expected, proto):
    rng = random.Random(6236)
    samples = [rng.uniform(-20, 40) for _ in range(2600)]
    groups = [samples[:1300], samples[1300:]]
    key = b"sample:merged"
    for client in actual, expected:
        for source, group in zip(("one", "two"), groups):
            assert client.command("TDIGEST.CREATE", source, "COMPRESSION", 150) == OK
            for start in range(0, len(group), 300):
                assert client.command("TDIGEST.ADD", source, *group[start:start + 300]) == OK
        assert client.command("TDIGEST.MERGE", key, 2, "one", "two") == OK
        assert info(client, key)[b"Observations"] == len(samples)
    for command in "MIN", "MAX":
        a = actual.command(f"TDIGEST.{command}", key)
        b = expected.command(f"TDIGEST.{command}", key)
        assert a[0] == b[0] == b"$" and float(a[1]) == float(b[1])
    quantiles = [0, .01, .1, .25, .5, .7, .9, .99, 1]
    ranks = [-21, -20, -15, -5, 0, 10, 20, 30, 39, 41]
    for command, args, tag, tolerance in (
        ("QUANTILE", quantiles, b"$", .75),
        ("CDF", ranks, b"," if proto == 3 else b"$", .012),
        ("RANK", ranks, b":", 40),
        ("REVRANK", ranks, b":", 40),
        ("BYRANK", [0, 10, 100, 1000, 1500, 2599], b"," if proto == 3 else b"$", .8),
        ("BYREVRANK", [0, 10, 100, 1000, 1500, 2599], b"," if proto == 3 else b"$", .8),
    ):
        a = actual.command(f"TDIGEST.{command}", key, *args)
        b = expected.command(f"TDIGEST.{command}", key, *args)
        assert a[0] == b[0] == b"*"
        assert len(a[1]) == len(b[1]) == len(args)
        for left, right, arg in zip(a[1], b[1], args):
            assert left[0] == right[0] == tag
            assert abs(float(left[1]) - float(right[1])) <= tolerance, (command, arg, left, right)
    a = actual.command("TDIGEST.TRIMMED_MEAN", key, ".03", ".95")
    b = expected.command("TDIGEST.TRIMMED_MEAN", key, ".03", ".95")
    assert a[0] == b[0] == b"$" and abs(float(a[1]) - float(b[1])) <= .25


def misc_errors(actual, expected):
    compare(actual, expected, [
        ("TDIGEST.CREATE", "zero", "COMPRESSION", 0),
        ("TDIGEST.CREATE", "zero", "COMPRESSION", 1001),
        ("TDIGEST.CREATE", "zero", "COMPRESSION", "invalid"),
        ("TDIGEST.CREATE", "zero", "extra"),
        ("SET", "wrong", "x"),
    ])
    for client in actual, expected:
        for name, args in (
            ("ADD", (1,)), ("BYRANK", (0,)), ("BYREVRANK", (0,)), ("CDF", (1,)),
            ("INFO", ()), ("MAX", ()), ("MIN", ()), ("QUANTILE", (0,)), ("RANK", (1,)),
            ("RESET", ()), ("REVRANK", (1,)), ("TRIMMED_MEAN", (0, 1)),
        ):
            assert client.command(f"TDIGEST.{name}", "missing", *args) == MISSING
            assert client.command(f"TDIGEST.{name}", "wrong", *args) == WRONG
        assert client.command("TDIGEST.CREATE", "wrong") == WRONG
        assert client.command("TDIGEST.MERGE", "wrong", 1, KEY) == WRONG
        assert client.command("TDIGEST.MERGE", KEY, 1, "wrong") == WRONG
    for value in "nan", "inf", "-inf":
        before = info(actual, KEY)
        assert actual.command("TDIGEST.ADD", KEY, 1, value) == (b"-", b"ERR value is not a valid float")
        assert info(actual, KEY) == before


def copy_rejected(source, target):
    importer = ROOT / "target/debug/kvslate-migrate"
    endpoint = lambda addr: f"{addr[0]}:{addr[1]}"
    result = subprocess.run([importer, "copy", endpoint(source), endpoint(target)],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode != 0 and "unsupported_types" in result.stdout and "TDIS-TYPE" in result.stdout, result
    with Client(target) as client:
        assert client.command("KEYS", "*") == (b"*", [])


def atomic_limits(actual):
    sources = [f"source:{i}" for i in range(5)]
    for name in sources:
        assert actual.command("TDIGEST.CREATE", name, "COMPRESSION", 1000) == OK
        assert actual.command("TDIGEST.ADD", name, *range(1022)) == OK
        assert actual.command("TDIGEST.ADD", name, 1022) == OK
    assert actual.command("TDIGEST.CREATE", "accepted") == OK
    assert actual.command("TDIGEST.ADD", "accepted", 99) == OK
    before = [(name, info(actual, name)) for name in sources + ["accepted"]]
    assert actual.command("MULTI") == OK
    assert actual.command("TDIGEST.MERGE", "accepted", 5, *sources) == QUEUED
    assert actual.command("TDIGEST.MERGE", "new", 5, *sources) == QUEUED
    assert actual.command("EXEC") == (b"*", [(b"-", b"ERR Kvslate TDIGEST work limit exceeded")] * 2)
    assert [(name, info(actual, name)) for name, _ in before] == before
    assert actual.command("TYPE", "new") == (b"+", b"none")
    assert actual.command("TDIGEST.MERGE", "accepted", 4, *sources[:4], "OVERRIDE") == OK
    assert info(actual, "accepted")[b"Observations"] == 4092


def recovery():
    baseline = os.environ.get("KVSLATE_EXTRA_BASELINE")
    deadline = time.time_ns() // 1_000_000 + 60_000
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (_, addr), Client(addr) as client:
            assert client.command("SET", "before-upgrade", b"old\x00\xff") == OK
        checkpoint = admin(data, {}, "checkpoint")
        recover_digest(data, deadline, baseline)
        with tempfile.TemporaryDirectory() as restored:
            assert admin(data, {}, "restore", checkpoint, "kvslate", "--local-dir", restored).startswith("restored ")
            options = {"binary": baseline} if baseline else {}
            with daemon(restored, **options) as (_, addr), Client(addr) as reader:
                assert reader.command("GET", "before-upgrade") == (b"$", b"old\x00\xff")
                assert reader.command("EXISTS", KEY) == (b":", 0)


def recover_digest(data, deadline, baseline):
    with daemon(data) as (writer, addr), Client(addr) as client:
        # The inner daemon is killed before testing rollback or reopening.
        assert client.command("TDIGEST.CREATE", KEY) == OK
        assert client.command("TDIGEST.ADD", KEY, -8, 2, 10) == OK
        assert client.command("PEXPIREAT", KEY, deadline) == (b":", 1)
        assert client.command("EXPIRE", KEY, 200) == (b":", 1)
        assert client.command("PEXPIRE", KEY, 100_000) == (b":", 1)
        assert client.command("EXPIREAT", KEY, deadline // 1000) == (b":", 1)
        assert client.command("PEXPIREAT", KEY, deadline) == (b":", 1)
        assert client.command("PTTL", KEY)[1] > 0
        assert client.command("TTL", KEY)[1] > 0
        assert client.command("EXISTS", KEY) == (b":", 1)
        assert client.command("UNLINK", KEY) == (b":", 1)
        assert client.command("TDIGEST.CREATE", KEY, "COMPRESSION", 55) == OK
        assert client.command("TDIGEST.ADD", KEY, -8, 2, 10, 23, 41) == OK
        assert client.command("PEXPIREAT", KEY, deadline) == (b":", 1)
        assert client.command("SADD", "old-layout", "item") == (b":", 1)
        assert client.command("OBJECT", "ENCODING", KEY) == (b"$", b"inline")
        assert client.command("OBJECT", "DUMP", KEY)[0] == b"*"
        assert client.command("MEMORY", "USAGE", KEY)[1] > 0
        assert client.command("TDIGEST.QUANTILE", KEY, 0, 1) == (b"*", [(b"$", b"-8"), (b"$", b"41")])
        assert client.command("TDIGEST.ADD", KEY, 5) == OK
        expected = info(client, KEY)
        assert expected[b"Unmerged nodes"] == 1
        writer.kill()
        assert writer.wait(timeout=20) == -9
        if baseline:
            rejected = subprocess.run([baseline], env=fixture_env(data, {}),
                                      capture_output=True, timeout=20)
            assert rejected.returncode != 0 and b"READY" not in rejected.stdout and b"Error: Format" in rejected.stderr, rejected
        with daemon(data) as (_, reopened), Client(reopened) as current:
            assert info(current, KEY) == expected
            assert current.command("PEXPIRETIME", KEY) == (b":", deadline)
            assert current.command("TDIGEST.BYRANK", KEY, *range(6)) == (b"*", [(b"$", v) for v in (b"-8", b"2", b"5", b"10", b"23", b"41")])
            assert current.command("SISMEMBER", "old-layout", "item") == (b":", 1)
            assert current.command("GET", "before-upgrade") == (b"$", b"old\x00\xff")
            with tempfile.TemporaryDirectory() as target_data, daemon(target_data) as (_, target):
                copy_rejected(reopened, target)


def scoped_recovery():
    from .keys import OPERATOR, setup_operator

    for digest_first in True, False:
        with tempfile.TemporaryDirectory() as data:
            with daemon(data, **OPERATOR) as (writer, addr), Client(addr) as client:
                setup_operator(client)
                assert client.command("SET", "old", "value") == OK
                if digest_first:
                    assert client.command("TDIGEST.CREATE", "retired") == OK
                assert client.command("FLUSHDB") == OK
                assert client.command("TDIGEST.CREATE", KEY) == OK
                assert client.command("TDIGEST.ADD", KEY, 1, 2, 3) == OK
                assert client.command("TDIGEST.QUANTILE", KEY, 0, 1) == (b"*", [(b"$", b"1"), (b"$", b"3")])
                writer.kill()
                assert writer.wait(timeout=20) == -9
            with daemon(data, **OPERATOR) as (_, addr), Client(addr) as client:
                setup_operator(client)
                assert client.command("EXISTS", "old", "retired", KEY) == (b":", 1)
                assert client.command("TYPE", KEY) == (b"+", b"TDIS-TYPE")
                assert client.command("TDIGEST.BYRANK", KEY, 1) == (b"*", [(b"$", b"2")])
                assert client.command("FLUSHDB") == OK
                assert client.command("EXISTS", KEY) == (b":", 0)


def main():
    with reference("redis") as redis, Client(redis) as client:
        names = [f"TDIGEST.{command}" for command in
                 ("ADD", "BYRANK", "BYREVRANK", "CDF", "CREATE", "INFO", "MAX", "MERGE",
                  "MIN", "QUANTILE", "RANK", "RESET", "REVRANK", "TRIMMED_MEAN")]
        tag, entries = client.command("COMMAND", "INFO", *names)
        assert tag == b"*" and entries == [(b"$", None)] * len(names)
    for proto in 2, 3:
        with tempfile.TemporaryDirectory() as data, daemon(data) as (_, addr), reference("kvrocks") as ref, Client(addr) as actual, Client(ref) as expected:
            for client in actual, expected:
                assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
            for args in finite_cases(KEY) + merge_cases(KEY) + list(numeric_spelling()):
                a, b = actual.command(*args), expected.command(*args)
                assert comparable(a) == comparable(b), (args, a, b)
            transactions(actual, expected, addr, ref, proto)
            misc_errors(actual, expected)
            approximations(actual, expected, proto)
            with tempfile.TemporaryDirectory() as target_data, daemon(target_data) as (_, target):
                copy_rejected(ref, target)
            if proto == 2:
                atomic_limits(actual)
        print(f"TDIGEST RESP{proto}: pinned Kvrocks, pipelines, WATCH/EXEC, and bounded approximation passed")
    recovery()
    scoped_recovery()
    print("TDIGEST: generic commands, preflight rejection, limits, SIGKILL, reopen and checkpoint rollback passed")


if __name__ == "__main__":
    main()

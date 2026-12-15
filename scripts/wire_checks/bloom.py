"""Pinned Bloom wire contracts and local atomicity, migration and recovery checks."""

import argparse
import subprocess
import tempfile
import time
from pathlib import Path

from .runner import Client, DEFAULT_BINARY, compare, daemon, fixture_env, frame, reference

OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
LIMIT = (b"-", b"ERR Kvslate Bloom filter exceeds its memory or work limit")
FULL = (b"-", b"ERR nonscaling filter is full")
WRONG = b"WRONGTYPE Operation against a key holding the wrong kind of value"
NAMES = ("BF.RESERVE", "BF.ADD", "BF.MADD", "BF.INSERT", "BF.EXISTS", "BF.MEXISTS", "BF.CARD", "BF.INFO")


def integers(*values):
    return b"*", [(b":", value) for value in values]


def pipeline(client, commands):
    client.sock.sendall(b"".join(frame(*command) for command in commands))
    return [client.reply() for _ in commands]


def absent_from_redis(names):
    with reference("redis") as address, Client(address) as client:
        for protocol in (2, 3):
            client.command("HELLO", protocol)
            null = (b"$" if protocol == 2 else b"_", None)
            assert client.command("COMMAND", "INFO", *names) == (b"*", [null] * len(names))


def reject_import(source, target, kind):
    def endpoint(address):
        return f"{address[0]}:{address[1]}"

    result = subprocess.run(
        [DEFAULT_BINARY.with_name("kvslate-migrate"), "copy", endpoint(source), endpoint(target)],
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 1 and f'"{kind}":' in result.stdout, result
    with Client(target) as client:
        assert client.command("KEYS", "*") == (b"*", [])


def compare_pin(actual, expected, observer, pin_observer, protocol):
    for client in (actual, expected, observer, pin_observer):
        assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
    key = b"chain\x00\xff" + bytes([protocol])
    fixed = b"fixed" + bytes([protocol])
    absent = b"absent" + bytes([protocol])
    wrong = b"wrong" + bytes([protocol])
    auto = b"automatic" + bytes([protocol])
    item = b"\xff\x00\r\n"
    compare(actual, expected, [
        ("BF.CARD", absent), ("BF.INFO", absent), ("BF.EXISTS", absent, item),
        ("BF.MEXISTS", absent, item, b""), ("BF.INSERT", absent, "NOCREATE", "ITEMS", item),
        ("BF.ADD", auto, item), ("BF.ADD", auto, item), ("BF.INFO", auto),
        ("BF.MADD", auto, b"", b"", item), ("BF.EXISTS", auto, b""),
        ("BF.MADD", auto + b":multi", item, item), ("BF.INFO", auto + b":multi"),
        ("BF.INSERT", auto + b":fixed", "CAPACITY", 1, "NONSCALING", "ITEMS", b"c", b"d"),
        ("BF.INFO", auto + b":fixed", "EXPANSION"),
        ("BF.INSERT", key, "CAPACITY", 2, "ERROR", 0.01, "EXPANSION", 3, "ITEMS", item, b"", "items"),
        ("BF.INSERT", key, "NOCREATE", "ITEMS", item, "four", "five", "six", "seven", "eight", "nine"),
        ("BF.INFO", key), *[("BF.INFO", key, field) for field in ("capacity", "size", "filters", "items", "expansion")],
        ("TYPE", key), ("BF.CARD", key),
        ("BF.RESERVE", fixed, 0.01, 2, "NONSCALING"), ("BF.INFO", fixed),
        ("BF.INFO", fixed, "EXPANSION"), ("BF.RESERVE", fixed, 0.1, 3),
        ("BF.MADD", fixed, "a", "b", "c", "a"), ("BF.ADD", fixed, "c"),
        ("BF.INSERT", fixed, "ITEMS", "b", "c"), ("BF.CARD", fixed),
        ("BF.INFO", fixed, "nope"), ("BF.RESERVE", absent, -1, 2), ("BF.RESERVE", absent, 1, 2),
        ("BF.RESERVE", absent, "broken", 2), ("BF.RESERVE", absent, 0.01, 0),
        ("BF.RESERVE", absent, 0.01, -1), ("BF.RESERVE", absent, 0.01, 4294967296),
        ("BF.RESERVE", absent, 0.01, 2, "EXPANSION", 0),
        ("BF.RESERVE", absent, 0.01, 2, "EXPANSION", 65536),
        ("BF.RESERVE", absent, 0.01, 2, "EXPANSION"),
        ("BF.RESERVE", absent, 0.01, 2, "NONSCALING", "EXPANSION", 1),
        ("BF.INSERT", absent, "NOCREATE", "ITEMS"), ("BF.INSERT", absent, "CAPACITY", 2),
        ("BF.INSERT", absent, "ERROR", "inf", "ITEMS", "x"),
        ("SET", wrong, item),
    ])
    for args in (
        ("BF.RESERVE", wrong, 0.01, 4), ("BF.ADD", wrong, item), ("BF.MADD", wrong, item),
        ("BF.INSERT", wrong, "ITEMS", item), ("BF.EXISTS", wrong, item),
        ("BF.MEXISTS", wrong, item), ("BF.CARD", wrong), ("BF.INFO", wrong),
    ):
        assert actual.command(*args) == (b"-", WRONG)
        assert expected.command(*args) == (b"-", b"ERR Invalid argument: " + WRONG)
    assert actual.command("BF.RESERVE", absent, "nan", 1)[0] == b"-"
    assert expected.command("BF.RESERVE", absent, "nan", 1) == OK
    assert expected.command("DEL", absent) == (b":", 1)

    commands = [("BF.MEXISTS", key, item, b"", "absent"), ("BF.ADD", key, "piped"), ("BF.CARD", key)]
    assert pipeline(actual, commands) == pipeline(expected, commands)
    for client, other in ((actual, observer), (expected, pin_observer)):
        assert pipeline(client, [("WATCH", key), ("MULTI",), ("BF.MADD", key, "exec", item),
                                 ("BF.MEXISTS", key, "exec", item), ("EXEC",)]) == [
            OK, OK, QUEUED, QUEUED, (b"*", [integers(1, 0), integers(1, 1)]),
        ]
        null_tag = b"_" if protocol == 3 else (b"*" if client is actual else b"$")
        for token, reply in [("other", 1), ("other", 0)]:
            assert pipeline(client, [("WATCH", key), ("MULTI",), ("BF.CARD", key)]) == [OK, OK, QUEUED]
            assert other.command("BF.ADD", key, token) == (b":", reply)
            assert client.command("EXEC") == (null_tag, None)
    return key


def corpus(actual, expected):
    members = [b"seen\xff\x00" + n.to_bytes(4, "big") for n in range(2000)]
    absent = [b"unseen\x00\xff" + n.to_bytes(4, "big") for n in range(8000)]
    key = b"corpus\x00\xff"
    vectors = [("BF.RESERVE", key, 0.01, 2000)]
    vectors.extend(("BF.MADD", key, *members[i:i + 500]) for i in range(0, len(members), 500))
    vectors.append(("BF.INFO", key))
    compare(actual, expected, vectors)
    count = 0
    for start in range(0, len(absent), 500):
        args = "BF.MEXISTS", key, *absent[start:start + 500]
        reply = actual.command(*args)
        assert reply == expected.command(*args)
        count += sum(value for _, value in reply[1])
    assert 0 < count <= len(absent) * 0.015, count
    print(f"Bloom fixed corpus: {count}/{len(absent)} false positives, all replies match Kvrocks")
    return key, members


def local_limits(client):
    assert client.command("BF.RESERVE", "over", 0.01, 4294967295) == LIMIT
    assert client.command("BF.INSERT", "over", "CAPACITY", 4, "EXPANSION", 65535,
                          "ITEMS", "a", "b", "c", "d", "e") == LIMIT
    assert client.command("EXISTS", "over") == (b":", 0)
    assert client.command("BF.RESERVE", "capped", 0.01, 4, "EXPANSION", 65535) == OK
    assert client.command("PEXPIRE", "capped", 60000) == (b":", 1)
    deadline = client.command("PEXPIRETIME", "capped")
    before = client.command("BF.INFO", "capped")
    assert client.command("BF.MADD", "capped", "a", "b", "c", "d", "e") == LIMIT
    assert client.command("BF.INFO", "capped") == before
    assert client.command("BF.MEXISTS", "capped", "a", "b", "c", "d", "e") == integers(0, 0, 0, 0, 0)
    assert client.command("PEXPIRETIME", "capped") == deadline
    assert client.command("BF.RESERVE", "layers", 0.01, 1, "EXPANSION", 1) == OK
    assert client.command("BF.MADD", "layers", *range(16)) == integers(*([1] * 16))
    assert client.command("BF.INFO", "layers", "filters") == (b":", 16)
    assert client.command("BF.ADD", "layers", "seventeenth") == LIMIT
    assert client.command("BF.CARD", "layers") == (b":", 16)
    assert client.command("BF.RESERVE", "max-physical", 0.01, 300000, "NONSCALING") == OK
    assert client.command("BF.INFO", "max-physical", "size") == (b":", 512 * 1024)
    assert client.command("BF.RESERVE", "over-physical", 0.01, 500000) == LIMIT


def generic_keys(client, key):
    assert client.command("TYPE", key) == (b"+", b"MBbloom--")
    assert client.command("EXISTS", key, key) == (b":", 2)
    assert client.command("OBJECT", "ENCODING", key) == (b"$", b"slatedb-generation")
    assert client.command("MEMORY", "USAGE", key)[1] > 0
    assert (b"$", key) in client.command("SCAN", 0, "TYPE", "MBbloom--", "COUNT", 128)[1][1][1]
    assert client.command("TTL", key) == (b":", -1)
    assert client.command("EXPIRE", key, 60) == (b":", 1)
    assert client.command("TTL", key)[1] in (59, 60)
    assert client.command("PERSIST", key) == (b":", 1)
    deadline = time.time_ns() // 1_000_000 + 120_000
    assert client.command("PEXPIREAT", key, deadline) == (b":", 1)
    assert client.command("PEXPIRETIME", key) == (b":", deadline)
    assert client.command("EXPIREAT", key, deadline // 1000, "NX") == (b":", 0)
    assert client.command("BF.ADD", key, "deadline-item") == (b":", 1)
    assert client.command("PEXPIRETIME", key) == (b":", deadline)
    return deadline


def check_old_marker(baseline):
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("BF.RESERVE", "large", 0.01, 4294967295) == LIMIT
        with daemon(data, binary=baseline) as (_, address), Client(address) as client:
            assert client.command("EXISTS", "large") == (b":", 0)
        with daemon(data) as (process, address), Client(address) as client:
            assert pipeline(client, [
                ("MULTI",), ("BF.ADD", "activated", "item"), ("SADD", "same-commit", "item"), ("EXEC",),
            ]) == [OK, QUEUED, QUEUED, integers(1, 1)]
            assert client.command("SADD", "later", "item") == (b":", 1)
            process.kill()
            assert process.wait(timeout=15) == -9
        old = subprocess.run([baseline], env=fixture_env(data, {}), capture_output=True, timeout=15)
        assert old.returncode != 0 and b"Error: Format" in old.stderr and b"READY" not in old.stdout, old
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("BF.EXISTS", "activated", "item") == (b":", 1)
            assert client.command("SCARD", "same-commit") == client.command("SCARD", "later") == (b":", 1)


def check_epoch(baseline=None):
    settings = {"KVSLATE_OPERATOR_PASSWORD": "bloom-test-secret"}
    key = b"epoch\x00\xff"
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **settings) as (process, address), Client(address) as client:
            assert client.command("AUTH", "operator", "bloom-test-secret") == OK
            assert pipeline(client, [
                ("MULTI",), ("BF.ADD", key, "old"), ("FLUSHDB",), ("BF.ADD", key, "new"), ("EXEC",),
            ]) == [OK, QUEUED, QUEUED, QUEUED, (b"*", [(b":", 1), OK, (b":", 1)])]
            assert client.command("BF.MEXISTS", key, "old", "new") == integers(0, 1)
            process.kill()
            assert process.wait(timeout=15) == -9
        if baseline:
            old = subprocess.run([baseline], env=fixture_env(data, settings), capture_output=True, timeout=15)
            assert old.returncode != 0 and b"Error: Format" in old.stderr and b"READY" not in old.stdout, old
        with daemon(data, **settings) as (_, address), Client(address) as client:
            assert client.command("BF.MEXISTS", key, "old", "new") == integers(0, 1)


def check_prior_json(baseline):
    settings = {"KVSLATE_OPERATOR_PASSWORD": "bloom-test-secret"}
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, binary=baseline, **settings) as (_, address), Client(address) as client:
            if client.command("COMMAND", "INFO", "JSON.SET")[1][0][0] != b"*":
                return
            assert client.command("AUTH", "operator", "bloom-test-secret") == OK
            assert client.command("FLUSHDB") == OK
            assert client.command("JSON.SET", "document", "$", "[1,2,3]") == OK
        with daemon(data, **settings) as (process, address), Client(address) as client:
            assert client.command("JSON.GET", "document") == (b"$", b"[1,2,3]")
            assert client.command("BF.ADD", "filter", "item") == (b":", 1)
            process.kill()
            assert process.wait(timeout=15) == -9
        old = subprocess.run([baseline], env=fixture_env(data, settings), capture_output=True, timeout=15)
        assert old.returncode != 0 and b"Error: Format" in old.stderr and b"READY" not in old.stdout, old
        with daemon(data, **settings) as (_, address), Client(address) as client:
            assert client.command("JSON.GET", "document") == (b"$", b"[1,2,3]")
            assert client.command("BF.EXISTS", "filter", "item") == (b":", 1)
    print("Bloom format marker: older JSON and epoch markers opened and both value layouts survived SIGKILL")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-binary", type=Path)
    args = parser.parse_args()
    absent_from_redis(NAMES)
    with tempfile.TemporaryDirectory() as data, tempfile.TemporaryDirectory() as destination:
        with reference("kvrocks") as pin, daemon(data) as (process, address), daemon(destination) as (_, target):
            with Client(address) as actual, Client(pin) as expected, Client(address) as peer, Client(pin) as pin_peer:
                for protocol in (2, 3):
                    key = compare_pin(actual, expected, peer, pin_peer, protocol)
                corpus_key, members = corpus(actual, expected)
                local_limits(actual)
                deadline = generic_keys(actual, key)
                assert actual.command("UNLINK", "layers") == (b":", 1)
                assert actual.command("BF.ADD", "layers", "fresh") == (b":", 1)
                assert actual.command("BF.EXISTS", "layers", "0") == (b":", 0)
                assert actual.command("DEL", "capped") == (b":", 1)
                assert actual.command("SET", "copyable", "blocked-by-preflight") == OK
                assert expected.command("SET", "copyable", "blocked-by-preflight") == OK
                reject_import(pin, target, "MBbloom--")
                reject_import(address, target, "MBbloom--")
                process.kill()
                assert process.wait(timeout=15) == -9
        with daemon(data) as (_, address), Client(address) as actual:
            assert actual.command("PEXPIRETIME", key) == (b":", deadline)
            assert actual.command("BF.MEXISTS", key, b"\xff\x00\r\n", b"", "exec", "deadline-item") == integers(1, 1, 1, 1)
            assert actual.command("BF.EXISTS", "layers", "fresh") == (b":", 1)
            assert actual.command("EXISTS", "capped") == (b":", 0)
            for start in range(0, len(members), 500):
                assert actual.command("BF.MEXISTS", corpus_key, *members[start:start + 500]) == integers(*([1] * 500))
    check_epoch(args.baseline_binary)
    if args.baseline_binary:
        check_old_marker(args.baseline_binary.resolve())
        check_prior_json(args.baseline_binary.resolve())
        print("Bloom format marker: failed first write remains readable, activated format survives later lower-format writes")
    print("Bloom: eight commands, both protocols, WATCH/EXEC, limits, preflight and SIGKILL passed")


if __name__ == "__main__":
    main()

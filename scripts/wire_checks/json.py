"""Typed JSON comparisons with the pinned Kvrocks image and local recovery checks."""

import argparse
import tempfile

from .runner import Client, compare, daemon, frame, reference

OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
WRONG = (b"-", b"ERR Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value")
LIMIT = (b"-", b"ERR Kvslate JSON exceeds its work limit")
KEY = b"json:\x00\xff"
DOCUMENT = '{"z":true,"a":[{"v":2},{"v":null}],"s":"é\\u0000雪","d":1.0,"z":false}'
CANONICAL = b'{"a":[{"v":2},{"v":null}],"d":1.0,"s":"\xc3\xa9\\u0000\xe9\x9b\xaa","z":true}'
NAMES = """
ARRAPPEND ARRINDEX ARRINSERT ARRLEN ARRPOP ARRTRIM CLEAR DEBUG DEL FORGET GET INFO MERGE
MGET MSET NUMINCRBY NUMMULTBY OBJKEYS OBJLEN RESP SET STRAPPEND STRLEN TOGGLE TYPE
""".split()


def transaction_pair(actual, expected, setup, commands):
    compare(actual, expected, setup)
    read = []
    for client in (actual, expected):
        client.sock.sendall(b"".join(frame(*args) for args in commands))
        read.append([client.reply() for _ in commands])
    assert read[0] == read[1], (commands, read)
    return read[0]


def exercise_core(actual, expected):
    vectors = [
        ("DEL", KEY, "missing"),
        ("JSON.SET", KEY, "$", DOCUMENT),
        ("JSON.GET", KEY),
        ("JSON.GET", KEY, "$"),
        ("JSON.GET", KEY, "$.a[*].v"),
        ("JSON.GET", KEY, "$..v"),
        ("JSON.GET", KEY, '$["a"][1,0,1]["v"]'),
        ("JSON.GET", KEY, "$.a[::-1].v"),
        ("JSON.GET", KEY, "$.a[?(@.v == 2)].v"),
        ("JSON.GET", KEY, "$.s", "$.a[7]", "$.a[0].v", "$.s"),
        ("JSON.GET", KEY, "INDENT", "  ", "NEWLINE", "\n", "SPACE", " ", "$.a[0]"),
        ("JSON.TYPE", KEY),
        ("JSON.TYPE", KEY, "$.*"),
        ("JSON.TYPE", KEY, "$.a[-1].v"),
        ("JSON.TYPE", KEY, "$.a[9].v"),
        ("JSON.TYPE", "missing"),
        ("JSON.GET", "missing", "malformed path"),
        ("JSON.SET", "missing", "$.field", "null"),
        ("JSON.DEL", "missing", "malformed path"),
        ("JSON.GET", KEY, ".a"),
        ("JSON.GET", KEY, "$["),
        ("JSON.DEL", KEY, "$.absent"),
        ("JSON.SET", KEY, "$.new.nested", "null"),
        ("JSON.SET", KEY, "$.a[*].v", "23"),
        ("JSON.GET", KEY, "$.a"),
        ("JSON.DEL", KEY, "$.a[1,0,0].v"),
        ("JSON.GET", KEY, "$.a"),
        ("JSON.DEL", KEY),
        ("JSON.GET", KEY),
        ("SET", "wrong", "text"),
        ("JSON.SET", "wrong", "$", "null"),
        ("JSON.TYPE", "wrong"),
        ("JSON.GET", "wrong"),
        ("JSON.DEL", "wrong"),
    ]
    compare(actual, expected, vectors)
    replies = transaction_pair(actual, expected, [("JSON.SET", KEY, "$", DOCUMENT)], [
        ("WATCH", KEY), ("MULTI",), ("JSON.SET", KEY, "$.n", "1"),
        ("JSON.GET", KEY, "$.n"), ("JSON.DEL", KEY, "$.a[0]"), ("EXEC",),
        ("JSON.TYPE", KEY, "$.n"),
    ])
    assert replies[2:5] == [QUEUED] * 3
    assert replies[-2] == (b"*", [OK, (b"$", b"[1]"), (b":", 1)])


def check_core():
    with reference("redis") as address, Client(address) as redis:
        for proto in (2, 3):
            redis.command("HELLO", proto)
            tag, entries = redis.command("COMMAND", "INFO", *(f"JSON.{n}" for n in NAMES))
            assert tag == b"*" and entries == [(b"_" if proto == 3 else b"$", None)] * len(NAMES)
    with reference("kvrocks") as ref, tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
            for proto in (2, 3):
                actual.command("HELLO", proto)
                expected.command("HELLO", proto)
                exercise_core(actual, expected)
                null = (b"_" if proto == 3 else b"*", None)
                with Client(addr) as peer:
                    assert actual.command("WATCH", KEY) == OK
                    assert actual.command("MULTI") == OK
                    assert actual.command("JSON.SET", KEY, "$", "99") == QUEUED
                    assert peer.command("JSON.SET", KEY, "$.watched", "null") == OK
                    assert actual.command("EXEC") == null
                    assert peer.command("JSON.GET", KEY, "$.watched") == (b"$", b"[null]")

            assert actual.command("JSON.SET", KEY, "$", DOCUMENT) == OK
            assert actual.command("JSON.GET", KEY) == (b"$", CANONICAL)
            assert actual.command("TYPE", KEY) == (b"+", b"json")
            assert actual.command("EXISTS", KEY) == (b":", 1)
            assert actual.command("TTL", KEY) == (b":", -1)
            assert actual.command("EXPIRE", KEY, 120, "NX") == (b":", 1)
            deadline = actual.command("PEXPIRETIME", KEY)
            assert deadline[0] == b":" and deadline[1] > 0
            assert actual.command("OBJECT", "ENCODING", KEY) == (b"$", b"inline")
            assert actual.command("MEMORY", "USAGE", KEY)[1] > len(CANONICAL)
            scan = actual.command("SCAN", 0, "TYPE", "json")
            assert scan == (b"*", [(b"$", b"0"), (b"*", [(b"$", KEY)])]), scan
            assert actual.command("JSON.SET", KEY, "$", b"[" * 65 + b"0" + b"]" * 65) == LIMIT
            assert actual.command("JSON.SET", "depth", "$", b"[" * 64 + b"0" + b"]" * 64) == OK
            assert actual.command("JSON.SET", KEY, "$", b"[" + b"0," * 4095 + b"0]") == LIMIT
            assert actual.command("JSON.SET", "wide", "$", b"[" + b"0," * 4094 + b"0]") == OK
            assert actual.command("JSON.SET", KEY, "$.a[0].v", b'["\xff"]')[0] == b"-"
            assert actual.command("JSON.GET", KEY) == (b"$", CANONICAL)
            assert actual.command("PEXPIRETIME", KEY) == deadline
            assert actual.command("JSON.SET", "large", "$", b'["' + b"x" * 550_000 + b'",""]') == OK
            assert actual.command("JSON.SET", "large", "$[1]", b'"' + b"y" * 550_000 + b'"') == LIMIT
            assert actual.command("JSON.GET", "large", "$[1]") == (b"$", b'[""]')
            oversized = actual.command("JSON.GET", "large", "$[0,0,0,0]")
            assert oversized == (b"-", b"ERR Kvslate response exceeds its size limit")
            assert actual.command("UNLINK", "large", "depth", "wide") == (b":", 3)
            assert actual.command("SADD", "format-must-not-downgrade", "v") == (b":", 1)
            proc.kill()
            proc.wait()

        with daemon(data) as (_, addr), Client(addr) as actual:
            assert actual.command("JSON.GET", KEY) == (b"$", CANONICAL)
            assert actual.command("PEXPIRETIME", KEY) == deadline
            assert actual.command("DEL", KEY) == (b":", 1)
            assert actual.command("JSON.TYPE", KEY) == (b"$", None)
            assert actual.command("JSON.SET", KEY, "$", "null") == OK
            assert actual.command("JSON.GET", KEY) == (b"$", b"null")
    print("json core: pinned typed RESP2/3, pipelines, WATCH/EXEC, limits, generic keys and SIGKILL passed")


def check_scalar():
    from time import time_ns

    moved = b"json-copy:\x00\xff"
    copied = moved + b":old"
    deadline = time_ns() // 1_000_000 + 120_000
    with reference("kvrocks") as ref, tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
            for proto in (2, 3):
                actual.command("HELLO", proto)
                expected.command("HELLO", proto)
                compare(actual, expected, [
                    ("JSON.SET", KEY, "$", '{"n":[1,0.25,null,9.0],"s":["é","雪",4],"b":[true,false,1]}'),
                    ("JSON.NUMINCRBY", KEY, "$.n[*]", "0.5"),
                    ("JSON.NUMMULTBY", KEY, "$.n[2,0,0,1]", "2"),
                    ("JSON.NUMINCRBY", KEY, "$.n[12]", "1"),
                    ("JSON.NUMINCRBY", KEY, "$.n[12]", "false"),
                    ("JSON.NUMMULTBY", "missing", "$", "1"),
                    ("JSON.STRAPPEND", KEY, "$.s[*]", '"!\\u0000"'),
                    ("JSON.STRLEN", KEY, "$.s[*]"),
                    ("JSON.STRAPPEND", KEY, "$.s[1]", "42"),
                    ("JSON.STRLEN", "missing"),
                    ("JSON.STRLEN", "missing", "$"),
                    ("JSON.STRAPPEND", "missing", "$", '"x"'),
                    ("JSON.TOGGLE", KEY, "$.b[2,1,0,1]"),
                    ("JSON.TOGGLE", "missing"),
                    ("JSON.GET", KEY),
                    ("SET", "wrong", 3),
                    ("JSON.TOGGLE", "wrong"),
                    ("JSON.NUMINCRBY", "wrong", "$", "1"),
                    ("JSON.STRAPPEND", "wrong", "$", '"x"'),
                    ("JSON.STRLEN", "wrong"),
                    ("JSON.SET", "overflow", "$", "[1e308,2]"),
                    ("JSON.NUMMULTBY", "overflow", "$[*]", 10),
                    ("JSON.GET", "overflow"),
                    ("JSON.SET", "numbers", "$", "[-0,-0.0,1e-6,1e-4,1e16,1e20,18446744073709551615]"),
                    ("JSON.GET", "numbers"),
                    ("JSON.TYPE", "numbers", "$[*]"),
                    ("JSON.DEL", moved),
                    ("JSON.SET", copied, "$", '"\\u000B雪"'),
                    ("PEXPIREAT", copied, deadline),
                    ("COPY", copied, moved),
                    ("JSON.GET", moved),
                    ("PEXPIRETIME", moved),
                    ("DEL", copied),
                    ("RENAME", moved, copied),
                    ("PEXPIRETIME", copied),
                    ("JSON.GET", copied),
                    ("JSON.GET", moved),
                ])
                replies = transaction_pair(actual, expected, [], [
                    ("WATCH", KEY), ("MULTI",), ("JSON.TOGGLE", KEY, "$.b[0]"),
                    ("JSON.STRAPPEND", KEY, "$.s[0]", '"end"'),
                    ("JSON.NUMMULTBY", KEY, "$.n[1]", "2"), ("EXEC",),
                ])
                assert replies[-1] == (b"*", [(b"*", [(b":", 1)]), (b"*", [(b":", 7)]), (b"$", b"[3]")]), replies
            assert actual.command("JSON.SET", "root-string", "$", '"a"') == OK
            assert actual.command("JSON.STRAPPEND", "root-string", '"b"') == (b"*", [(b":", 2)])
            assert actual.command("JSON.GET", "root-string") == (b"$", b'"ab"')
            assert actual.command("JSON.SET", "root-string", "$", "18446744073709551616")[0] == b"-"
            assert actual.command("JSON.GET", "root-string") == (b"$", b'"ab"')
            assert actual.command("JSON.SET", "grow", "$", b'["' + b"x" * 750_000 + b'",""]') == OK
            assert actual.command("JSON.STRAPPEND", "grow", "$[*]", b'"' + b"y" * 200_000 + b'"') == LIMIT
            assert actual.command("JSON.STRLEN", "grow", "$[*]") == (b"*", [(b":", 750_000), (b":", 0)])
            durable = actual.command("JSON.GET", KEY)
            proc.kill()
            proc.wait()
        with daemon(data) as (_, addr), Client(addr) as client:
            assert client.command("JSON.GET", KEY) == durable
            assert client.command("JSON.GET", "overflow") == (b"$", b"[1e+308,2]")
            assert client.command("JSON.GET", copied) == (b"$", '"\\u000B雪"'.encode())
            assert client.command("PEXPIRETIME", copied) == (b":", deadline)
            scan = client.command("SCAN", 0, "TYPE", "ReJSON-RL")
            assert (b"$", copied) in scan[1][1][1], scan
    print("json scalars: pinned typed replies, numeric failure atomicity, UTF-8 bytes and SIGKILL passed")


def check_containers():
    initial = '{"a":[0,1,2,1,null,{},[1],1.0],"o":{"z":null,"a":true},"s":"x","e":[]}'
    with reference("kvrocks") as ref, tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
            for proto in (2, 3):
                actual.command("HELLO", proto)
                expected.command("HELLO", proto)
                compare(actual, expected, [
                    ("JSON.SET", KEY, "$", initial),
                    ("JSON.ARRLEN", KEY, "$.*"),
                    ("JSON.ARRLEN", "missing"),
                    ("JSON.ARRINDEX", KEY, "$['a','s','o']", 1, 0, 0),
                    ("JSON.ARRINDEX", KEY, "$.a", 1, -2, 0),
                    ("JSON.ARRINDEX", KEY, "$.a", 1, 1, 1),
                    ("JSON.ARRINDEX", KEY, "$.a", "{}", 0, 0),
                    ("JSON.ARRINDEX", KEY, "$.a", "[1]", 0, 0),
                    ("JSON.ARRINDEX", "missing", "$", 1, 0, 0),
                    ("JSON.ARRAPPEND", KEY, "$.*", '"é\\u0000"', "true"),
                    ("JSON.ARRAPPEND", "missing", "$", 1),
                    ("JSON.ARRINSERT", KEY, "$.*", -1, "null"),
                    ("JSON.ARRINSERT", KEY, "$.*", 100, 99),
                    ("JSON.ARRINSERT", "missing", "$", 0, 3),
                    ("JSON.ARRPOP", KEY, "$.*", 100),
                    ("JSON.ARRPOP", KEY, "$.a", -100),
                    ("JSON.ARRPOP", KEY, "$.missing"),
                    ("JSON.ARRPOP", "missing"),
                    ("JSON.ARRTRIM", KEY, "$.*", -5, -2),
                    ("JSON.ARRTRIM", "missing", "$", 1, 2),
                    ("JSON.OBJLEN", KEY, "$.*"),
                    ("JSON.OBJKEYS", KEY, "$.o"),
                    ("JSON.OBJKEYS", "missing"),
                    ("JSON.OBJLEN", "missing", "$"),
                    ("JSON.CLEAR", KEY, "$.*"),
                    ("JSON.CLEAR", KEY, "$.*"),
                    ("JSON.CLEAR", "missing"),
                    ("JSON.GET", KEY),
                    ("SET", "wrong", 3),
                    ("JSON.ARRAPPEND", "wrong", "$", 1),
                    ("JSON.ARRINDEX", "wrong", "$", "null", 0, 0),
                    ("JSON.ARRINSERT", "wrong", "$", 0, 3),
                    ("JSON.ARRLEN", "wrong"),
                    ("JSON.ARRPOP", "wrong"),
                    ("JSON.ARRTRIM", "wrong", "$", 0, 1),
                    ("JSON.OBJLEN", "wrong"),
                    ("JSON.OBJKEYS", "wrong"),
                    ("JSON.CLEAR", "wrong"),
                ])
                replies = transaction_pair(actual, expected, [], [
                    ("WATCH", KEY), ("MULTI",), ("JSON.ARRAPPEND", KEY, "$.a", 5, 8),
                    ("JSON.ARRPOP", KEY, "$.a"), ("JSON.OBJKEYS", KEY, "$.o"), ("EXEC",),
                ])
                assert replies[-1] == (b"*", [(b"*", [(b":", 2)]), (b"*", [(b"$", b"8")]), (b"*", [(b"*", [])])])
            assert actual.command("JSON.SET", "width", "$", b"[" + b"0," * 4094 + b"0]") == OK
            assert actual.command("JSON.ARRAPPEND", "width", "$", "1") == LIMIT
            assert actual.command("JSON.ARRLEN", "width") == (b"*", [(b":", 4095)])
            assert actual.command("JSON.ARRINDEX", "width", "$", "0") == (b"*", [(b":", 0)])
            assert actual.command("JSON.SET", "bytes", "$", b'["' + b"x" * 524_288 + b'"]') == OK
            assert actual.command("JSON.ARRAPPEND", "bytes", "$", b'"' + b"y" * 524_281 + b'"') == (b"*", [(b":", 2)])
            at_limit = actual.command("JSON.GET", "bytes")
            assert at_limit[0] == b"$" and len(at_limit[1]) == 1_048_576
            assert actual.command("JSON.ARRAPPEND", "bytes", "$", "1") == LIMIT
            assert actual.command("JSON.GET", "bytes") == at_limit
            assert actual.command("JSON.SET", "empty", "$", "[]") == OK
            assert actual.command("JSON.ARRINDEX", "empty", "$", "0", 0, 0) == (b"*", [(b":", -1)])
            durable = actual.command("JSON.GET", KEY)
            proc.kill()
            proc.wait()
        with daemon(data) as (_, addr), Client(addr) as client:
            assert client.command("JSON.GET", KEY) == durable
            assert client.command("JSON.ARRLEN", "width") == (b"*", [(b":", 4095)])
            assert client.command("JSON.GET", "bytes") == at_limit
    print("json containers: pinned typed replies, bounds and SIGKILL passed")


def check_multi():
    key2 = b"other:\x00\xff"
    with reference("kvrocks") as ref, tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
            for proto in (2, 3):
                actual.command("HELLO", proto)
                expected.command("HELLO", proto)
                compare(actual, expected, [
                    ("DEL", KEY, key2, "missing", "wrong"),
                    ("JSON.MSET", KEY, "$", '{"a":1}', key2, "$", '{"n":null}', KEY, "$.b", 2),
                    ("JSON.MGET", key2, KEY, key2, "missing", "$"),
                    ("JSON.MGET", KEY, key2, "$.n"),
                    ("JSON.MGET", KEY, key2, ".n"),
                    ("SET", "wrong", "text"),
                    ("JSON.MGET", "wrong", KEY, "$"),
                    ("JSON.MSET", KEY, "$.a", 5, "missing", "$.a", 6),
                    ("JSON.MSET", KEY, "$.b", 5, "wrong", "$", "null"),
                    ("JSON.GET", KEY),
                    ("JSON.MERGE", KEY, "$", '{"a":null,"o":{"x":1}}'),
                    ("JSON.MERGE", KEY, "$.o", '{"y":2}'),
                    ("JSON.MERGE", KEY, "$.new", '{"n":null}'),
                    ("JSON.MERGE", KEY, "$", "bad"),
                    ("JSON.MERGE", KEY, ".", "1"),
                    ("JSON.MERGE", "wrong", "$", "1"),
                    ("JSON.MERGE", "missing", "$.x", "1"),
                    ("JSON.GET", KEY),
                ])
                replies = transaction_pair(actual, expected, [], [
                    ("WATCH", KEY, key2), ("MULTI",), ("JSON.MSET", KEY, "$.p", 7, key2, "$.p", 5),
                    ("JSON.MGET", KEY, key2, "$.p"), ("EXEC",),
                ])
                assert replies[-1] == (b"*", [OK, (b"*", [(b"$", b"[7]"), (b"$", b"[5]")])])
            assert actual.command("EXPIRE", KEY, 120) == (b":", 1)
            deadline = actual.command("PEXPIRETIME", KEY)
            assert actual.command("JSON.SET", "wide", "$", b"[" + b"0," * 4093 + b"0,{}]") == OK
            assert actual.command("JSON.MSET", KEY, "$.p", 99, "wide", "$[-1].x", 0) == LIMIT
            assert actual.command("JSON.GET", KEY, "$.p") == (b"$", b"[7]")
            assert actual.command("PEXPIRETIME", KEY) == deadline
            assert actual.command("JSON.GET", "wide", "$[-1]") == (b"$", b"[{}]")
            assert actual.command("JSON.SET", "large", "$", b'"' + b"x" * 700_000 + b'"') == OK
            assert actual.command("JSON.MGET", "large", "large", "large", "$") == LIMIT
            assert actual.command("WATCH", KEY) == OK
            assert actual.command("MULTI") == OK
            assert actual.command("JSON.SET", KEY, "$.p", 99) == QUEUED
            for _ in range(3):
                assert actual.command("JSON.GET", "large") == QUEUED
            assert actual.command("EXEC") == (
                b"-", b"EXECABORT Kvslate transaction response exceeds its size limit",
            )
            assert actual.command("JSON.GET", KEY, "$.p") == (b"$", b"[7]")
            durable = actual.command("JSON.MGET", KEY, key2, "$")
            proc.kill()
            proc.wait()
        with daemon(data) as (_, addr), Client(addr) as client:
            assert client.command("JSON.MGET", KEY, key2, "$") == durable
            assert client.command("PEXPIRETIME", KEY) == deadline
    print("json multi-key: pinned typed replies, merge, atomic batch limits and SIGKILL passed")


def check_diagnostics():
    from .runner import DEFAULT_BINARY

    def migrate(mode, source, target):
        from os import environ
        from subprocess import run

        env = {k: v for k, v in environ.items() if not k.startswith("KVSLATE_MIGRATE_")}
        return run([
            DEFAULT_BINARY.with_name("kvslate-migrate"), mode,
            f"{source[0]}:{source[1]}", f"{target[0]}:{target[1]}",
        ], check=False, capture_output=True, text=True, timeout=30, env=env)

    def metadata(client):
        tag, entries = client.command("COMMAND", "INFO", *(f"JSON.{name}" for name in NAMES))
        assert tag == b"*" and len(entries) == 25
        rows = []
        for tag, entry in entries:
            assert tag == b"*"
            name, arity, flags, first, last, step = entry[:6]
            flags = [flag for _, flag in flags[1] if flag in (b"write", b"readonly")]
            rows.append((name, arity, flags, first, last, step))
        return rows

    with reference("kvrocks") as ref, tempfile.TemporaryDirectory() as data, tempfile.TemporaryDirectory() as dest:
        with daemon(data) as (proc, addr), daemon(dest) as (_, target),                 Client(addr) as actual, Client(ref) as expected, Client(target) as migrated:
            for proto in (2, 3):
                actual.command("HELLO", proto)
                expected.command("HELLO", proto)
                assert metadata(actual) == metadata(expected)
                compare(actual, expected, [
                    ("COMMAND", "GETKEYS", "JSON.MSET", "a", "$", 1, "b", "$", 2),
                    ("COMMAND", "GETKEYS", "JSON.MGET", "a", "b", "$"),
                    ("COMMAND", "GETKEYS", "JSON.DEBUG", "MEMORY", KEY, "$"),
                    ("JSON.SET", KEY, "$", '{"a":[false,null,"hi\\u0000雪",1.5,42],"b":{},"z":"ok"}'),
                    ("JSON.RESP", KEY),
                    ("JSON.RESP", KEY, "$"),
                    ("JSON.RESP", KEY, "$.a[*]"),
                    ("JSON.RESP", KEY, "$.missing"),
                    ("JSON.RESP", "missing"),
                    ("JSON.INFO", KEY),
                    ("JSON.INFO", "missing"),
                    ("JSON.DEBUG", "MEMORY", KEY),
                    ("JSON.DEBUG", "MEMORY", KEY, "$.a[*]"),
                    ("JSON.DEBUG", "MEMORY", "missing"),
                    ("JSON.DEBUG", "MEMORY", "missing", "$"),
                    ("JSON.DEBUG", "NO", KEY),
                    ("JSON.FORGET", KEY, "$.b"),
                    ("JSON.FORGET", "missing"),
                    ("SET", "wrong", "text"),
                    ("JSON.FORGET", "wrong"),
                    ("JSON.DEBUG", "MEMORY", "wrong"),
                    ("JSON.INFO", "wrong"),
                    ("JSON.RESP", "wrong"),
                ])
                replies = transaction_pair(actual, expected, [], [
                    ("WATCH", KEY), ("MULTI",), ("JSON.FORGET", KEY, "$.z"),
                    ("JSON.INFO", KEY), ("JSON.RESP", KEY, "$.a[3]"), ("EXEC",),
                ])
                assert replies[-1] == (b"*", [(b":", 1), (b"*", [(b"$", b"storage_format"), (b"$", b"json")]), (b"*", [(b"$", b"1.5")])])
                compare(actual, expected, [("JSON.SET", KEY, "$.large_int", "18446744073709551615")])
                assert expected.command("JSON.RESP", KEY, "$.large_int") == (b"*", [(b":", -1)])
                assert actual.command("JSON.RESP", KEY, "$.large_int") == (b"*", [(b"$", b"18446744073709551615")])
                assert expected.command("DUMP", KEY) == (b"-", b"ERR Invalid or Not supported object type")
            assert actual.command("JSON.SET", "large", "$", b'"' + b"x" * 750_000 + b'"') == OK
            assert actual.command("JSON.DEL", "large") == (b":", 1)
            assert expected.command("JSON.SET", "oversize-integer", "$", "18446744073709551616") == OK
            rejected = migrate("copy", ref, target)
            assert rejected.returncode != 0 and "oversize-integer" in rejected.stderr, rejected
            assert "64-bit range" in rejected.stderr, rejected
            assert migrated.command("SCAN", 0) == (b"*", [(b"$", b"0"), (b"*", [])])
            assert expected.command("JSON.DEL", "oversize-integer") == (b":", 1)
            copied = migrate("copy", ref, target)
            assert copied.returncode == 0, copied
            verified = migrate("verify", ref, target)
            assert verified.returncode == 0, verified
            durable = actual.command("JSON.GET", KEY)
            proc.kill()
            proc.wait()
        with daemon(data) as (_, addr), Client(addr) as client:
            assert client.command("JSON.GET", KEY) == durable
            assert client.command("JSON.RESP", KEY, "$.large_int") == (b"*", [(b"$", b"18446744073709551615")])
    _epoch_reopen()
    print("json diagnostics: pinned typed replies and key metadata, migration preflight and namespace SIGKILL passed")


def _epoch_reopen():
    from time import time_ns

    settings = {"KVSLATE_OPERATOR_PASSWORD": "json-epoch-test-secret"}
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **settings) as (proc, address), Client(address) as client:
            assert client.command("AUTH", "operator", "json-epoch-test-secret") == OK
            assert client.command("JSON.SET", KEY, "$", '"old-epoch"') == OK
            assert client.command("PEXPIRE", KEY, 120_000, "NX") == (b":", 1)
            assert client.command("PEXPIRE", KEY, 120_000, "NX") == (b":", 0)
            assert client.command("PTTL", KEY)[1] > 0
            future = time_ns() // 1_000_000 + 160_000
            assert client.command("EXPIREAT", KEY, future // 1000, "GT") == (b":", 1)
            assert client.command("EXPIRETIME", KEY) == (b":", future // 1000)
            assert client.command("PEXPIREAT", KEY, future + 20_000, "XX") == (b":", 1)
            assert client.command("PEXPIRETIME", KEY) == (b":", future + 20_000)
            assert client.command("PERSIST", KEY) == (b":", 1)
            assert client.command("PTTL", KEY) == (b":", -1)
            assert client.command("PEXPIRE", KEY, 120_000) == (b":", 1)
            dump = client.command("OBJECT", "DUMP", KEY)
            assert dump[0] == b"*" and (b"$", b"json") in dump[1], dump
            assert client.command("FLUSHDB", "ASYNC") == OK
            assert client.command("JSON.GET", KEY) == (b"$", None)
            assert client.command("JSON.SET", KEY, "$", '"new-epoch"') == OK
            assert client.command("SADD", "after-flush", "v") == (b":", 1)
            proc.kill()
            proc.wait()
        with daemon(data, **settings) as (_, address), Client(address) as client:
            assert client.command("JSON.GET", KEY) == (b"$", b'"new-epoch"')
            assert client.command("PEXPIRETIME", KEY) == (b":", -1)


def check_portable():
    from time import time_ns

    def checksum(payload):
        value = 0
        for byte in payload:
            value ^= byte
            for _ in range(8):
                value = (value >> 1) ^ (0x95AC9329AC4BC9B5 if value & 1 else 0)
        return payload + value.to_bytes(8, "little")

    def with_document(dump, raw):
        length = bytes([len(raw)]) if len(raw) < 64 else (0x4000 | len(raw)).to_bytes(2, "big")
        return checksum(dump[:11] + length + raw + b"\x00" + dump[-10:-8])

    target = KEY + b":restored"
    copy = KEY + b":copied"
    deadline = time_ns() // 1_000_000 + 120_000
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, addr), Client(addr) as actual:
            assert actual.command("JSON.SET", KEY, "$", DOCUMENT) == OK
            assert actual.command("PEXPIREAT", KEY, deadline) == (b":", 1)
            for proto in (2, 3):
                actual.command("HELLO", proto)
                assert actual.command("DUMP", "missing") == (b"_" if proto == 3 else b"$", None)
                tag, dump = actual.command("DUMP", KEY)
                assert tag == b"$" and dump[:2] == b"\x07\x81" and dump[-10:-8] == b"\x0b\x00"
                assert checksum(dump[:-8]) == dump
                assert actual.command("RESTORE", target, deadline, dump, "ABSTTL", "REPLACE") == OK
                assert actual.command("JSON.GET", target) == (b"$", CANONICAL)
                assert actual.command("PEXPIRETIME", target) == (b":", deadline)
                assert actual.command("DUMP", target) == (b"$", dump)
                assert actual.command("RESTORE", target, 0, dump) == (b"-", b"BUSYKEY Target key name already exists.")
                bad_payloads = [
                    (dump[:-1] + bytes([dump[-1] ^ 1]), b"ERR DUMP payload version or checksum are wrong"),
                    (checksum(dump[:9] + b"\x02" + dump[10:-8]), b"ERR unsupported Kvslate DUMP payload type"),
                    (checksum(dump[:-11] + b"\x00" + dump[-11:-8]), b"ERR Bad data format"),
                    (with_document(dump, b"[" * 65 + b"0" + b"]" * 65), LIMIT[1]),
                    (with_document(dump, b"[" + b"0," * 4095 + b"0]"), LIMIT[1]),
                ]
                for damaged, error in bad_payloads:
                    assert actual.command("RESTORE", target, 0, damaged, "REPLACE") == (b"-", error)
                    assert actual.command("DUMP", target) == (b"$", dump)
                    assert actual.command("PEXPIRETIME", target) == (b":", deadline)
                assert actual.command("RESTORE", target, 1, dump, "ABSTTL", "REPLACE") == OK
                assert actual.command("JSON.TYPE", target) == (b"_" if proto == 3 else b"$", None)
            assert actual.command("RESTORE", target, deadline, dump, "ABSTTL") == OK
            assert actual.command("COPY", target, copy, "DB", 3) == (b":", 1)
            assert actual.command("EXISTS", copy) == (b":", 0)
            assert actual.command("SELECT", 3) == OK
            assert actual.command("DUMP", copy) == (b"$", dump)
            assert actual.command("PEXPIRETIME", copy) == (b":", deadline)
            assert actual.command("COPY", copy, copy + b":busy") == (b":", 1)
            assert actual.command("SELECT", 0) == OK
            assert actual.command("MULTI") == OK
            assert actual.command("RESTORE", "inline", 0, dump) == QUEUED
            assert actual.command("JSON.GET", "inline") == QUEUED
            assert actual.command("EXEC") == (b"*", [OK, (b"$", CANONICAL)])
            proc.kill()
            proc.wait()
        with daemon(data) as (_, addr), Client(addr) as actual:
            assert actual.command("DUMP", target) == (b"$", dump)
            assert actual.command("PEXPIRETIME", target) == (b":", deadline)
            assert actual.command("JSON.GET", "inline") == (b"$", CANONICAL)
            assert actual.command("SELECT", 3) == OK
            assert actual.command("JSON.GET", copy) == (b"$", CANONICAL)
            assert actual.command("PEXPIRETIME", copy) == (b":", deadline)

    for server in ("redis", "kvrocks"):
        with reference(server) as addr, Client(addr) as client:
            for proto in (2, 3):
                client.command("HELLO", proto)
                if server == "kvrocks":
                    assert client.command("JSON.SET", KEY, "$", DOCUMENT) == OK
                    assert client.command("DUMP", KEY) == (b"-", b"ERR Invalid or Not supported object type")
                expected = (b"ERR invalid or unsupported object type: 7" if server == "kvrocks"
                            else b"ERR Bad data format")
                assert client.command("RESTORE", "foreign", 0, dump) == (b"-", expected)
                assert client.command("EXISTS", "foreign") == (b":", 0)
    _watch_noop()
    print("json portable values: exact COPY and RESTORE, both pin rejections, atomic errors and SIGKILL passed")


def _watch_noop():
    document = b'{"a":[],"n":null}'
    vectors = [
        ("JSON.DEL", "q", "$.absent"),
        ("JSON.ARRPOP", "q", "$.a"),
        ("JSON.TOGGLE", "q", "$.n"),
        ("JSON.CLEAR", "q", "$.a"),
        ("JSON.NUMINCRBY", "q", "$.n", 1),
        ("JSON.SET", "q", "$.a", "[]"),
    ]
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, addr), reference("kvrocks") as ref:
        for proto in (2, 3):
            for command in vectors:
                outcomes = []
                for endpoint in (addr, ref):
                    with Client(endpoint) as reader, Client(endpoint) as writer:
                        reader.command("HELLO", proto)
                        writer.command("HELLO", proto)
                        assert reader.command("JSON.SET", "q", "$", document) == OK
                        assert reader.command("WATCH", "q") == OK
                        assert reader.command("MULTI") == OK
                        assert reader.command("JSON.GET", "q") == QUEUED
                        outcomes.append((writer.command(*command), reader.command("EXEC")))
                assert outcomes[0][0] == outcomes[1][0], (command, outcomes)
                assert outcomes[1][1] == (b"$" if proto == 2 else b"_", None), (command, outcomes)
                local = ((b"*" if proto == 2 else b"_", None) if command[0] == "JSON.SET"
                         else (b"*", [(b"$", document)]))
                assert outcomes[0][1] == local, (command, outcomes)


if __name__ == "__main__":
    groups = {"core": check_core, "scalar": check_scalar, "containers": check_containers, "multi": check_multi, "diagnostics": check_diagnostics,
              "portable": check_portable}
    parser = argparse.ArgumentParser()
    parser.add_argument("group", nargs="?", choices=groups)
    group = parser.parse_args().group
    for check in [groups[group]] if group else groups.values():
        check()

"""Pinned typed search contract, transactional visibility, and rebuild verification."""

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import random
import struct
import subprocess
import tempfile
import time

from .runner import Client, admin, daemon, fixture_env, frame, reference

OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
BUILDING = (b"-", b"TRYAGAIN Kvslate search index is building")
LIMIT = (b"-", b"ERR Kvslate search exceeds its work limit")
MISSING = (b"-", b"ERR index not found")
EMPTY = (b"*", [(b":", 0)])
NAMES = ("CREATE", "_LIST", "INFO", "DROPINDEX", "TAGVALS", "SEARCH", "EXPLAIN", "SEARCHSQL", "EXPLAINSQL")
ARITIES = (-2, 1, 2, 2, 3, -3, -3, -2, -2)
SETTINGS = {"KVSLATE_OPERATOR_PASSWORD": "search-fixture-admin", "KVSLATE_PASSWORD": "search-fixture-default"}


def bulk(value):
    return (b"$", value.encode() if isinstance(value, str) else value)


def ok(client, *args):
    result = client.command(*args)
    assert result == OK, (args, result)


def pipeline(client, commands):
    client.sock.sendall(b"".join(frame(*args) for args in commands))
    return [client.reply() for _ in commands]


def search_reply(result):
    # The reference iterates an unordered field map. Key order and all RESP
    # types are contractual. Normalize the order of field/value pairs only.
    if result[0] != b"*":
        return result
    rows = result[1]
    count = rows[0]
    assert count == (b":", (len(rows) - 1) // 2), result
    docs = []
    for key, body in zip(rows[1::2], rows[2::2]):
        assert key[0] == b"$" and body[0] == b"*", (key, body)
        fields = body[1]
        assert len(fields) % 2 == 0 and all(item[0] == b"$" for item in fields), body
        docs.append((key, sorted(zip(fields[::2], fields[1::2]))))
    return (count, docs)


def keys(result):
    return [key[1] for key, _ in search_reply(result)[1]]


def check(result, want, args, normalize=None):
    if normalize:
        result, want = normalize(result), normalize(want)
    assert result == want, (args, result, want)


def ready(client, name, *, timeout=8):
    end = time.monotonic() + timeout
    while True:
        info = client.command("FT.INFO", name)
        assert info[0] == b"*", info
        props = dict(zip(info[1][::2], info[1][1::2]))
        if (b"+", b"indexing") not in props:
            return info
        assert props[(b"+", b"indexing")] in ((b":", 1), (b"#", True)), info
        assert props[(b"+", b"snapshot_sequence")][1] >= 0, info
        assert props[(b"+", b"documents_examined")][1] >= 0, info
        assert time.monotonic() < end, info
        time.sleep(0.02)


def create(name, prefix, kind="HASH"):
    return ("FT.CREATE", name, "ON", kind, "PREFIX", 1, prefix, "SCHEMA", "tag", "TAG", "n", "NUMERIC")


def registry(client, proto, *, stock=False):
    tag, rows = client.command("COMMAND", "INFO", *(f"FT.{name}" for name in NAMES))
    assert tag == b"*" and len(rows) == len(NAMES), (tag, rows)
    if stock:
        assert rows == [(b"_" if proto == 3 else b"$", None)] * len(NAMES), rows
        return
    for name, arity, (tag, row) in zip(NAMES, ARITIES, rows):
        assert tag == b"*" and row[0:2] == [bulk(f"ft.{name.lower()}"), (b":", arity)], row
        flags = {flag for _, flag in row[2][1]}
        wanted = {b"write", b"exclusive", b"no-multi", b"no-script"} if name in ("CREATE", "DROPINDEX") else {b"readonly"}
        if name in ("CREATE", "TAGVALS"):
            wanted.add(b"slow")
        assert flags == wanted and row[3:6] == [(b":", 0)] * 3, row


def differential():
    with reference("redis") as addr, Client(addr) as redis:
        for proto in (2, 3):
            redis.command("HELLO", proto)
            registry(redis, proto, stock=True)

    with reference("kvrocks") as ref, tempfile.TemporaryDirectory() as data, daemon(data) as (_, addr):
        with Client(ref) as pin:
            pin_vector_contract(pin)
        with Client(addr) as local, Client(ref) as pin:
            for proto in (2, 3):
                for c in (local, pin):
                    c.command("HELLO", proto)
                    registry(c, proto)
                run_reference_contract(local, pin, proto)
                tag_literals(local, pin, proto)
    print("search: pinned TAG/NUMERIC contract and all nine names passed in RESP2 and RESP3")



def tag_literals(local, pin, proto):
    index = f"tag-literals-{proto}"
    prefix = index + ":"
    terms = ["3.1415926", "-03.10e+02", "a.b", "a-b", "a:b", "a+b", "a/b", "a@b", "a*b", "a_b", "12a"]
    for client in (pin, local):
        ok(client, *create(index, prefix))
        for n, term in enumerate(terms):
            assert client.command("HSET", prefix + str(n), "tag", term) == (b":", 1)
    ready(local, index)
    for n, term in enumerate(terms):
        expected = [(prefix + str(n)).encode()]
        for suffix in (json.dumps(term), term):
            args = ("FT.SEARCH", index, "@tag:{" + suffix + "}")
            valid = suffix != term or n in (0, 1, 9)
            pinned = pin.command(*args)
            actual = local.command(*args)
            assert (keys(pinned) == expected if valid else pinned[0] == b"-"), (args, pinned)
            if valid or n == 10:
                assert actual[0] == b"*" and keys(actual) == expected, (args, actual)
            else:
                assert actual[0] == b"-", (args, actual)
        escaped = "".join(c if c.isalnum() else "\\" + c for c in term)
        args = ("FT.SEARCH", index, "@tag:{" + escaped + "}")
        result = local.command(*args)
        assert keys(result) == expected, (args, result)
    assert pin.command("FT.SEARCH", index, r"@tag:{3\.1415926}")[0] == b"-"


def pin_vector_contract(pin):
    def create_vector(index, algorithm, storage):
        return pin.command("FT.CREATE", index, "ON", "JSON", "PREFIX", 1, "vector:",
                           "SCHEMA", "v", "VECTOR", algorithm, 6, "TYPE", storage,
                           "DIM", 2, "DISTANCE_METRIC", "L2")

    assert create_vector("vec", "FLAT", "FLOAT32") == (b"-", b"ERR only support HNSW algorithm for vector field")
    assert create_vector("vec", "HNSW", "FLOAT32") == (b"-", b"ERR unsupported vector type")
    assert create_vector("vec", "HNSW", "FLOAT64") == OK
    for n, value in enumerate(("[1,1]", "[2,0]", "[4,4]")):
        ok(pin, "JSON.SET", f"vector:{n}", "$", '{"v":' + value + '}')
    options = ("PARAMS", 2, "target", struct.pack("<dd", 1, 1))
    assert pin.command("FT.EXPLAIN", "vec", "*=>[KNN 2 @v $target]", *options) == bulk(
        "project *: hnsw-vector-knn-scan v, [1.000000, 1.000000], 2"
    )
    assert keys(pin.command("FT.SEARCH", "vec", "*=>[KNN 2 @v $target]", *options)) == [b"vector:0", b"vector:1"]
    assert keys(pin.command("FT.SEARCH", "vec", "@v:[VECTOR_RANGE 3 $target]", *options)) == [b"vector:0", b"vector:1"]
    ok(pin, "FT.DROPINDEX", "vec")

def run_reference_contract(local, pin, proto):
    suffix = str(proto)
    name, jname = "h" + suffix, "j" + suffix
    prefix, jprefix = name + ":", jname + ":"
    a, b, z = (prefix + key for key in ("a", "b", "z"))
    ja, jb, jz = (jprefix + key for key in ("a", "b", "z"))

    def pair(args, normal=None):
        check(local.command(*args), pin.command(*args), args, normal)

    for args in [
        ("FT.INFO", name), ("FT.TAGVALS", name, "tag"), ("FT.DROPINDEX", name),
        ("FT.CREATE", name),
        ("FT.CREATE", name, "ON", "other", "SCHEMA", "t", "TAG"),
        ("FT.CREATE", name, "SCHEMA", "t", "TEXT"),
        ("FT.CREATE", name, "SCHEMA", "t", "TAG", "SEPARATOR", "too long"),
        ("FT.CREATE", name, "SCHEMA", "t", "NUMERIC", "SORTABLE"),
        ("FT.CREATE", name, "ON", "JSON", "SCHEMA", "$.t", "AS", "t", "TAG"),
        ("HSET", z, "tag", " Blue , red, RED , , Blue ", "n", "8.15", "other", "outside"),
        ("HSET", a, "tag", "Blue", "n", 4),
        ("HSET", b, "tag", "GREEN", "n", 1),
        ("HSET", prefix + "d", "other", 1),
        ("JSON.SET", ja, "$", '{"tag":"Blue, Red","n":1,"obj":{"t":"nested"}}'),
        ("JSON.SET", jb, "$", '{"tag":["green"," Blue "],"n":2}'),
        ("JSON.SET", jz, "$", '{"tag":["BLUE","yellow"],"n":4.5}'),
        ("JSON.SET", jprefix + "missing", "$", '{"x":6}'),
        create(name, prefix),
        ("FT.CREATE", jname, "ON", "JSON", "PREFIX", 1, jprefix, "SCHEMA",
         "tag", "TAG", "n", "NUMERIC", "$.obj.t", "TAG"),
    ]:
        pair(args)
    for idx in (name, jname):
        ready(local, idx)
        pair(("FT.INFO", idx))
    pair(("FT._LIST",))
    pair(create(name, prefix))

    def unordered_set(reply):
        return reply[0], sorted(reply[1])

    for idx, fields in [(name, ("tag", "n", "missing")), (jname, ("tag", "$.obj.t"))]:
        for field in fields:
            args = ("FT.TAGVALS", idx, field)
            pair(args, unordered_set)
            assert local.command(*args)[0] == (b"*" if proto == 2 else b"~")

    for command, idx, cases in [
        ("FT.SEARCH", name, [
            ("*",), ("@tag:{BLUE}",), ("@tag:{green|blue}",),
            ("@tag:{blue}|@tag:{green}",), ("-(@tag:{blue}|@tag:{red})",),
            ("@n:[0 9]",), ("@n:[(4 (8.15]",), ("@n:[-inf +inf]",), ("@n:[9 0]",),
            ("@tag:{blue} @n:[2 9]",), ("@tag:{$x}", "PARAMS", 2, "x", "BLUE", "DIALECT", 2),
            ("@n:[$lo $hi]", "PARAMS", 4, "lo", "1", "hi", "4"),
            ("*", "SORTBY", "n", "DESC", "LIMIT", 0, 2, "RETURN", 1, "n"),
            ("*", "LIMIT", 1, 2, "RETURN", 0), ("*", "LIMIT", 0, 0),
            ("@tag:{bl*}",), ("@tag:{a-b}",), ('@tag:{"blue,red"}',),
            ("@tag:{\"\"}",), ("@n:[1, 4]",), ("@tag:[1 6]",), ("@missing:{blue}",),
            ("*", "SORTBY", "tag"), ("*", "RETURN", 1, "other"), ("*", "NOCONTENT"),
            ("*", "LIMIT", -1, 1), ("*", "DIALECT", 3), ("@tag:{$unknown}",),
        ]),
        ("FT.SEARCH", jname, [
            ("*",), ("@tag:{blue}",), ('@tag:{" Blue "}',), ("@n:[1 3]",),
            ("@n:[0 9]", "SORTBY", "n", "DESC", "LIMIT", 1, 2),
            ("*", "RETURN", 1, "$.obj.t"), ("@$.obj.t:{nested}",),
        ]),
    ]:
        for case in cases:
            pair((command, idx, *case), search_reply)
            pair(("FT.EXPLAIN", idx, *case))

    for query in [
        f"select * from {name}", f"select n,tag from {name} where n >= 1 order by n desc limit 2",
        f'select * from {name} where tag hastag "BLUE" and n > 2',
        f"select * from {name} where n > 1 and n < 9",
        f"select * from {name} where n < 2 or n >= 8",
        f"select * from {name} where not n = 4",
        f"select * from {jname} limit 1,2", f"select * from {jname} where false",
        f"select tag as t from {name}", f"select * from {name} where n between 1 and 2",
        f"select * from {name} where tag hastag 'blue'", f"select * from {name};",
    ]:
        pair(("FT.SEARCHSQL", query), search_reply)
        pair(("FT.EXPLAINSQL", query))

    pair(("SET", prefix + "string", "wrong"))
    pair(("FT.SEARCH", name, "*"), search_reply)
    pair(("FT.SEARCH", name, "@tag:{blue}"), search_reply)
    pair(("HSET", a, "n", "not-a-number"))
    pair(("FT.SEARCH", name, "*"), search_reply)
    pair(("JSON.SET", ja, "$.n", '"not-a-number"'))
    pair(("FT.SEARCH", jname, "*"), search_reply)
    # The pin retains the old posting after a valid field becomes invalid.
    # The durable read contract requires current data and excludes that match.
    for idx, stale in [(name, a), (jname, ja)]:
        args = ("FT.SEARCH", idx, "@n:[0 9]")
        pinned = keys(pin.command(*args))
        assert stale.encode() in pinned, pinned
        assert keys(local.command(*args)) == [key for key in pinned if key != stale.encode()]

    commands = [
        ("FT.EXPLAIN", name, "@tag:{blue}"), ("FT.INFO", name),
        ("FT.SEARCH", name, "@n:[0 3]", "RETURN", 1, "n"),
    ]
    got, want = pipeline(local, commands), pipeline(pin, commands)
    check(got[:2], want[:2], commands[:2])
    check(got[2], want[2], commands[2], search_reply)
    for idx in (name, jname):
        pair(("FT.DROPINDEX", idx))
        pair(("FT.INFO", idx))

    third = f"opts{proto}"
    left, right = third + ":left:", third + ":right:"
    for args in [
        ("HSET", left + "one", "t", " A ;B", "hidden", "hidden", "n", "1.25e-08"),
        ("HSET", right + "two", "t", "a;B", "n", "1e16"),
        ("FT.CREATE", third, "PREFIX", 2, left, right, "SCHEMA",
         "t", "TAG", "SEPARATOR", ";", "CASESENSITIVE",
         "n", "NUMERIC", "hidden", "TAG", "NOINDEX"),
    ]:
        pair(args)
    ready(local, third)
    pair(("FT.INFO", third))
    for query in ("@t:{A}", "@t:{a}", "@t:{B}", "@hidden:{hidden}", "@n:[1e-09 1e17]"):
        pair(("FT.SEARCH", third, query), search_reply)
        pair(("FT.EXPLAIN", third, query))
    pair(("FT.TAGVALS", third, "hidden"), unordered_set)
    pair(("FT.DROPINDEX", third))


def backfill_and_limits():
    with tempfile.TemporaryDirectory() as data, daemon(data) as (proc, addr), Client(addr) as c:
        commands = [("HSET", f"b:{n:04d}", "tag", "blue") for n in range(80)]
        assert all(tag == b":" for tag, _ in pipeline(c, commands))
        ok(c, *create("backfill", "b:"))
        info = c.command("FT.INFO", "backfill")
        assert (b"+", b"indexing") in info[1], info
        assert c.command("FT.SEARCH", "backfill", "*") == BUILDING
        assert c.command("FT._LIST") == (b"*", [])
        assert c.command("DEL", "b:0079") == (b":", 1)
        assert c.command("HSET", "b:0000", "tag", "red") == (b":", 0)
        assert c.command("HSET", "b:9999", "tag", "red") == (b":", 1)
        proc.kill()
        proc.wait()

        # Reopen while the first generation still has work to do.
        with daemon(data) as (_, restarted), Client(restarted) as c:
            ready(c, "backfill")
            assert keys(c.command("FT.SEARCH", "backfill", "@tag:{red}")) == [b"b:0000", b"b:9999"]
            assert keys(c.command("FT.SEARCH", "backfill", "@tag:{blue}", "LIMIT", 77, 3)) == [b"b:0078"]
            assert c.command("FT.SEARCH", "backfill", "*", "LIMIT", 0, 4097) == LIMIT
            assert c.command("FT.SEARCH", "backfill", "*", "LIMIT", 4097, 1) == LIMIT
            assert c.command("FT.SEARCH", "backfill", "*", "LIMIT", 4096, 1) == EMPTY
            assert c.command("FT.CREATE", "vec", "ON", "HASH", "SCHEMA", "v", "VECTOR",
                             "HNSW", 6, "TYPE", "FLOAT64", "DIM", 2, "DISTANCE_METRIC", "L2") == (
                b"-", b"ERR Kvslate does not support VECTOR search indexes"
            )
            assert c.command("FT.INFO", "vec") == MISSING
            ok(c, "FT.DROPINDEX", "backfill")
            ok(c, *create("backfill", "fresh:"))
            ready(c, "backfill")
            assert c.command("FT.SEARCH", "backfill", "*") == EMPTY
            ok(c, *create("size", "large:"))
            ready(c, "size")
            for n in range(3):
                assert c.command("HSET", f"large:{n}", "tag", b"x" * 300_000) == (b":", 1)
            assert c.command("FT.SEARCH", "size", "*") == LIMIT
            assert c.command("FT.SEARCH", "size", "*", "LIMIT", 0, 0) == EMPTY
            assert c.command("HGET", "large:0", "tag") == (b"$", b"x" * 300_000)
            ok(c, *create("rows", "row:", "JSON"))
            ready(c, "rows")
            for start in range(0, 4096, 256):
                args = [arg for n in range(start, start + 256)
                        for arg in (f"row:{n:04}", "$", '{"tag":"green"}')]
                ok(c, "JSON.MSET", *args)
            assert keys(c.command("FT.SEARCH", "rows", "@tag:{green}", "LIMIT", 4095, 1)) == [b"row:4095"]
            ok(c, "JSON.SET", "row:4096", "$", '{"tag":"green"}')
            assert c.command("FT.SEARCH", "rows", "@tag:{green}", "LIMIT", 0, 1) == LIMIT
            assert c.command("FT.TAGVALS", "rows", "tag") == LIMIT
    print("search: bounded backfill, concurrent edits, SIGKILL mid-build, drop/recreate and query budgets passed")


def auth(address, password):
    client = Client(address)
    if password == SETTINGS["KVSLATE_OPERATOR_PASSWORD"]:
        ok(client, "AUTH", "operator", password)
    else:
        ok(client, "AUTH", password)
    return client


def scopes_and_exec():
    with tempfile.TemporaryDirectory() as data, daemon(data, **SETTINGS) as (_, addr):
        with auth(addr, SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) as operator:
            ok(operator, "NAMESPACE", "ADD", "blue", "blue-token")
            ok(operator, "NAMESPACE", "ADD", "red", "red-token")
            with auth(addr, "blue-token") as blue, auth(addr, "red-token") as red:
                for client in (operator, blue, red):
                    ok(client, *create("idx", "doc:"))
                    ready(client, "idx")
                for client, value in [(blue, "azure"), (red, "rose"), (operator, "black")]:
                    assert client.command("HSET", "doc:a", "tag", value, "n", 1) == (b":", 2)
                    assert keys(client.command("FT.SEARCH", "idx", "@tag:{" + value + "}")) == [b"doc:a"]
                assert blue.command("FT.SEARCH", "idx", "@tag:{rose}") == EMPTY
                for proto in (2, 3):
                    blue.command("HELLO", proto)
                    args = [
                        ("WATCH", "doc:a"), ("MULTI",),
                        ("HSET", "doc:a", "tag", "3.1415926"), ("FT.SEARCH", "idx", "@tag:{3.1415926}"),
                        ("RENAME", "doc:a", "doc:b"), ("FT.SEARCH", "idx", r"@tag:{3\.1415926}"),
                        ("RENAME", "doc:b", "doc:a"), ("EXEC",),
                    ]
                    replies = pipeline(blue, args)
                    assert replies[:2] == [OK, OK] and replies[2:7] == [QUEUED] * 5, replies
                    assert replies[-1][0] == b"*" and keys(replies[-1][1][1]) == [b"doc:a"], replies
                    assert keys(replies[-1][1][3]) == [b"doc:b"], replies

                with auth(addr, "blue-token") as peer:
                    ok(blue, "WATCH", "doc:a")
                    ok(blue, "MULTI")
                    assert blue.command("HDEL", "doc:a", "tag") == QUEUED
                    assert peer.command("HSET", "doc:a", "tag", "lavender") == (b":", 0)
                    assert blue.command("EXEC") == (b"_", None)
                    assert keys(blue.command("FT.SEARCH", "idx", "@tag:{lavender}")) == [b"doc:a"]

                ok(blue, "MULTI")
                assert blue.command("FT.DROPINDEX", "idx") == (b"-", b"ERR FT.DROPINDEX inside MULTI is not allowed")
                assert blue.command("EXEC")[1].startswith(b"EXECABORT")
                assert blue.command("EVAL", "return redis.call('FT.CREATE','script','SCHEMA')", 0)[0] == b"-"
                assert blue.command("FT.INFO", "script") == MISSING
                assert blue.command("EVAL", "redis.call('HSET',KEYS[1],'tag','3.1415926');"
                                    "return redis.call('FT.SEARCH','idx','@tag:{3.1415926}')", 1, "doc:a")[0] == b"*"
                assert keys(blue.command("FT.SEARCH", "idx", "@tag:{3.1415926}")) == [b"doc:a"]
                ok(blue, "FLUSHDB")
                assert blue.command("FT.SEARCH", "idx", "*") == EMPTY
                assert keys(red.command("FT.SEARCH", "idx", "*")) == [b"doc:a"]
                assert blue.command("HSET", "doc:a", "tag", "azure", "n", 1) == (b":", 2)
                ok(operator, "FLUSHALL")
                for client in (blue, red, operator):
                    assert client.command("FT.SEARCH", "idx", "*") == EMPTY
                ok(operator, "SELECT", 1)
                assert operator.command("FT.INFO", "idx") == MISSING
                ok(operator, "SELECT", 0)
                ok(operator, "NAMESPACE", "DEL", "blue")
                ok(operator, "NAMESPACE", "ADD", "blue", "blue-token")
                ok(blue, "AUTH", "blue-token")
                assert blue.command("FT.INFO", "idx") == MISSING
    print("search: scope isolation, watched EXEC, Lua and namespace epoch changes passed")


def mutate(c, rng, cut):
    for step in range(24):
        number = rng.randrange(12)
        key = f"h:{number}"
        jkey = f"j:{number}"
        mode = step % 12
        if mode == 0:
            assert c.command("HSET", key, "tag", ["red", "blue"][number % 2], "n", number)[0] == b":"
            ok(c, "JSON.SET", jkey, "$", f'{{"tag":"red","n":{number}}}')
        elif mode == 1:
            # Seed a source so each relocation is a real write.
            c.command("HSET", "h:rename", "tag", "orange", "n", 1)
            ok(c, "RENAME", "h:rename", key)
            ok(c, "JSON.SET", "j:rename", "$", '{"tag":"blue","n":4}')
            ok(c, "RENAME", "j:rename", jkey)
        elif mode == 2:
            assert c.command("COPY", f"h:{rng.randrange(12)}", "h:copied", "REPLACE")[0] == b":"
            ok(c, "JSON.SET", "j:source", "$", '{"tag":"orange","n":4}')
            assert c.command("COPY", "j:source", "j:copy", "REPLACE") == (b":", 1)
        elif mode == 3:
            c.command("HSET", "h:restore", "tag", "gold", "n", 8)
            dumped = c.command("DUMP", "h:restore")[1]
            ok(c, "RESTORE", key, 0, dumped, "REPLACE")
            dumped = c.command("DUMP", "j:source")[1]
            ok(c, "RESTORE", jkey, 0, dumped, "REPLACE")
        elif mode == 4:
            assert c.command("DEL", key, jkey)[0] == b":"
            assert c.command("UNLINK", "h:rename", "j:rename")[0] == b":"
        elif mode == 5:
            assert c.command("HSET", "h:key-expiry", "tag", "expire", "n", 1)[0] == b":"
            deadline = time.time_ns() // 1_000_000 + 75
            assert c.command("PEXPIREAT", "h:key-expiry", deadline) == (b":", 1)
            ok(c, "JSON.SET", "j:key-expiry", "$", '{"tag":"expire","n":1}')
            assert c.command("PEXPIREAT", "j:key-expiry", deadline) == (b":", 1)
        elif mode == 6:
            assert c.command("HSET", "h:field", "tag", "ephemeral", "n", 9)[0] == b":"
            assert c.command("HPEXPIRE", "h:field", 150, "FIELDS", 1, "tag") == (b"*", [(b":", 1)])
            assert c.command("HSET", "h:last-field", "tag", "ephemeral")[0] == b":"
            assert c.command("HPEXPIRE", "h:last-field", 150, "FIELDS", 1, "tag") == (b"*", [(b":", 1)])
        elif mode == 7:
            code = "redis.call('HSET',KEYS[1],'tag','lua','n',7); return redis.call('NO-SUCH-COMMAND')"
            assert c.command("EVAL", code, 1, key)[0] == b"-"
            assert keys(c.command("FT.SEARCH", "hashes", "@tag:{lua}"))
        elif mode == 8:
            assert c.command("FCALL", "set_tag", 1, key)[0] == b":"
            assert c.command("HGET", key, "tag") == bulk("fcall")
        elif mode == 9:
            assert c.command("HDEL", key, "tag")[0] == b":"
            assert c.command("JSON.DEL", jkey, "$.tag")[0] == b":"
        elif mode == 10:
            # Replace a key's type and then delete it from the indexed prefix.
            ok(c, "SET", "h:wrong", "plain")
            assert c.command("DEL", "h:wrong") == (b":", 1)
        else:
            ok(c, "SELECT", 1)
            assert c.command("HSET", "h:cross", "tag", "moved", "n", cut)[0] == b":"
            assert c.command("MOVE", "h:cross", 0) == (b":", 1)
            ok(c, "SELECT", 0)
            assert c.command("DEL", "h:cross") == (b":", 1)


def signatures(c, index):
    def collect(*args):
        result = c.command(*args)
        assert result[0] != b"-", (args, result)
        return search_reply(result)

    tag, values = c.command("FT.TAGVALS", index, "tag")
    assert tag == b"*", values
    return (
        collect("FT.SEARCH", index, "*"),
        collect("FT.SEARCH", index, "@tag:{red|blue}"),
        collect("FT.SEARCH", index, "@n:[0 10]", "SORTBY", "n", "DESC", "LIMIT", 0, 12),
        collect("FT.SEARCHSQL", f"select n,tag from {index} where n >= 1 order by n limit 12"),
        sorted(values),
    )


def recovery():
    import json
    from .changes import effects, head, payload

    settings = dict(SETTINGS, KVSLATE_CHANGE_CAPTURE="1")
    rng = random.Random(2170)
    state = {}
    stream = None
    position = 1

    def catch_up(c):
        nonlocal stream, position
        stream_id, end = head(c)
        if stream is None:
            stream = stream_id
        assert stream_id == stream
        while position < end:
            for key, value in effects(payload(c, stream, position)):
                if value is None:
                    state.pop(key, None)
                else:
                    state[key] = value
            position += 1

    def doc_rows(prefix):
        return {key[17:] for key in state if key.startswith(prefix)}

    def index_prefix(name):
        definition = json.loads(state[b"\x01\x18" + bytes(8) + name.encode()])
        return b"\x45" + definition["generation"].to_bytes(8, "big") + definition["epoch"].to_bytes(8, "big")

    with tempfile.TemporaryDirectory() as data:
        for cut in range(4):
            with daemon(data, **settings) as (proc, addr), auth(addr, SETTINGS["KVSLATE_OPERATOR_PASSWORD"]) as c:
                if cut == 0:
                    ok(c, *create("hashes", "h:"))
                    ok(c, *create("jsons", "j:", "JSON"))
                    assert c.command("FUNCTION", "LOAD",
                                     "#!lua name=search_fixture\nredis.register_function('set_tag',"
                                     "function(keys,args) return redis.call('HSET',keys[1],'tag','fcall','n',3) end)") == bulk("search_fixture")
                else:
                    # Rebuild from the recovered data in the same epoch. Compare both
                    # typed query replies and the actual durable document row keys.
                    for name, prefix, kind in (("hashes", "h:", "HASH"), ("jsons", "j:", "JSON")):
                        ready(c, name)
                        shadow = name + "_rebuild"
                        ok(c, *create(shadow, prefix, kind))
                        ready(c, shadow)
                        assert signatures(c, name) == signatures(c, shadow), (cut, name)
                        catch_up(c)
                        incremental, rebuilt = index_prefix(name), index_prefix(shadow)
                        assert doc_rows(incremental) == doc_rows(rebuilt), (cut, name, doc_rows(incremental), doc_rows(rebuilt))
                        ok(c, "FT.DROPINDEX", shadow)
                        # Reclaim the dropped generation without affecting the original.
                        until = time.monotonic() + 5
                        while doc_rows(rebuilt):
                            assert time.monotonic() < until, (rebuilt, doc_rows(rebuilt))
                            time.sleep(0.05)
                            catch_up(c)
                        assert doc_rows(incremental)
                    assert c.command("FT.SEARCH", "hashes", "@tag:{ephemeral}") == EMPTY
                    assert c.command("FT.SEARCH", "hashes", "@tag:{expire}") == EMPTY
                if cut == 3:
                    break
                for name in ("hashes", "jsons"):
                    ready(c, name)
                if cut == 1:
                    ok(c, "FLUSHDB")
                if cut == 2:
                    ok(c, "FLUSHALL")
                mutate(c, rng, cut)
                assert c.command("HSET", "h:ack", "tag", "ack", "n", 10)[0] == b":"
                catch_up(c)
                # Some of these can commit before the cut. Rebuild from what the
                # recovered store actually contains instead of assuming an ACK.
                ops = [("HSET", f"h:unacked:{i}", "tag", "racing", "n", i) for i in range(16)]
                c.sock.sendall(b"".join(frame(*op) for op in ops))
                time.sleep(rng.uniform(0, 0.012))
                proc.kill()
                assert proc.wait(timeout=15) == -9
                time.sleep(0.16)  # Both absolute expiry paths have crossed their deadlines.
    print(f"search: three seeded SIGKILL cuts, six full rebuilds and {position - 1} captured transactions matched")



def replication():
    from tls_fixture import fixture
    from . import replication as repl

    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        cert = root / "cert"
        cert.mkdir()
        tls, trust, ca = fixture(cert)
        settings = repl.node_settings(tls, ca)
        _, source_addr = stack.enter_context(daemon(root / "source", **settings))
        _, replica_addr = stack.enter_context(daemon(root / "replica", **settings))
        source = stack.enter_context(Client(source_addr, trust))
        replica = stack.enter_context(Client(replica_addr, trust))
        repl.auth(source)
        repl.auth(replica)
        assert source.command("HSET", "h:legacy", "tag", "red", "n", 1) == (b":", 2)
        ok(source, *create("idx", "h:"))
        ready(source, "idx")
        ok(replica, "REPLICAOF", *source_addr)
        repl.wait_for(source, replica)
        assert signatures(source, "idx") == signatures(replica, "idx")
        assert replica.command("FT.DROPINDEX", "idx") == repl.READONLY

        ok(source, "RENAME", "h:legacy", "h:moved")
        assert source.command("HSET", "h:new", "tag", "blue", "n", 2) == (b":", 2)
        ok(source, *create("late", "h:"))
        ready(source, "late")
        repl.wait_for(source, replica)
        ready(replica, "late")
        assert signatures(source, "late") == signatures(replica, "late")
        ok(source, "FT.DROPINDEX", "idx")
        repl.wait_for(source, replica)
        assert replica.command("FT.INFO", "idx") == MISSING

        # No client traffic uses the source after the supervised fence.
        replica_id = repl.info(replica)[b"kvslate_node_id"]
        ok(source, "REPLCONF", "KVSLATE-FENCE", replica_id)
        repl.until(lambda: repl.info(replica)[b"kvslate_promotion_ready"] == b"1")
        ok(replica, "REPLICAOF", "NO", "ONE")
        assert replica.command("DEL", "h:moved") == (b":", 1)
        assert replica.command("HSET", "h:promoted", "tag", "green", "n", 3) == (b":", 2)
        assert keys(replica.command("FT.SEARCH", "late", "*")) == [b"h:new", b"h:promoted"]
        ok(replica, "FLUSHDB")
        assert replica.command("FT.SEARCH", "late", "*") == EMPTY
    print("search: replicated snapshot, incremental definitions, drop and fenced promotion passed")

def format_upgrade(baseline):
    off = {"KVSLATE_CHANGE_CAPTURE": "0"}
    with tempfile.TemporaryDirectory() as source, tempfile.TemporaryDirectory() as rollback:
        settings = {"binary": baseline} if baseline else {}
        with daemon(source, **off, **settings) as (_, addr), Client(addr) as c:
            assert c.command("HSET", "h:legacy", "tag", "saved", "n", 7) == (b":", 2)
        checkpoint = admin(source, off, "checkpoint")
        with daemon(source, **off) as (proc, addr), Client(addr) as c:
            ok(c, *create("format", "h:"))
            ready(c, "format")
            assert keys(c.command("FT.SEARCH", "format", "@tag:{saved}")) == [b"h:legacy"]
            proc.kill()
            assert proc.wait(timeout=15) == -9
        if baseline:
            old = subprocess.run([baseline], env=fixture_env(source, off), capture_output=True, timeout=20)
            assert old.returncode != 0 and b"format" in old.stderr.lower() and b"READY" not in old.stdout, old
        with daemon(source, **off) as (_, addr), Client(addr) as c:
            assert keys(c.command("FT.SEARCH", "format", "@tag:{saved}")) == [b"h:legacy"]
        assert admin(source, off, "restore", checkpoint, "kvslate", "--local-dir", rollback).startswith("restored ")
        with daemon(rollback, **off, **settings) as (_, addr), Client(addr) as c:
            assert c.command("HGET", "h:legacy", "tag") == bulk("saved")
            if not baseline:
                assert c.command("FT.INFO", "format") == MISSING
    print("search: format 17 activation, reopen and checkpoint rollback passed"
          + (" with refusal by the pre-search binary" if baseline else ""))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-binary", type=Path)
    parser.add_argument("--only", choices=["reference", "limits", "scopes", "recovery", "replication", "formats"])
    args = parser.parse_args()
    for name, run in [
        ("reference", differential), ("limits", backfill_and_limits), ("scopes", scopes_and_exec),
        ("recovery", recovery), ("replication", replication), ("formats", lambda: format_upgrade(args.baseline_binary)),
    ]:
        if args.only in (None, name):
            run()

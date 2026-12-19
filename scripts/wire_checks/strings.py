import select
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .runner import Client, compare_references, daemon, frame, reference, transcript


OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
WRONG_TYPE = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
KV_WRONG_TYPE = (b"-", b"ERR Invalid argument: " + WRONG_TYPE[1])


def expect(client, args, expected):
    actual = client.command(*args)
    assert actual == expected, (args, actual, expected)


def pipeline(client, commands, expected):
    client.sock.sendall(b"".join(frame(*args) for args in commands))
    actual = [client.reply() for _ in commands]
    assert actual == expected, (commands, actual, expected)


def transaction(client, key, commands, expected):
    pipeline(
        client, [("WATCH", key), ("MULTI",), *commands, ("EXEC",)],
        [OK, OK, *([QUEUED] * len(commands)), expected],
    )


def parity_cases(name, cases):
    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address), reference(server) as ref:
            for protocol in (2, 3):
                cases(address, "kvslate", protocol)
                cases(ref, server, protocol)
        print(f"strings/{name}: typed RESP2 and RESP3 cases passed against {server}")


def p1_cases(address, server, protocol):
    kvrocks = server == "kvrocks"
    null = (b"_", None) if protocol == 3 else (b"$", None)
    wrong_type = KV_WRONG_TYPE if kvrocks else WRONG_TYPE
    value = (b"$", b"a\0\xff")
    key = f"p1-{protocol}"
    missing, hash_key, watch = (key + suffix for suffix in ("-missing", "-hash", "-watch"))
    with Client(address) as client, Client(address) as other:
        assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
        conditional_set_cases(client, server, protocol)
        for args, reply in [
            (("STRLEN", missing), (b":", 0)),
            (("GETDEL", missing), null),
            (("GETEX", missing), null),
            (("GETEX", missing, "EX", 0), (b"-", b"ERR out of numeric range") if kvrocks else null),
            (("HSET", hash_key, "f", "v"), (b":", 1)),
            (("SETNX", hash_key, "v"), (b":", 0)),
            (("STRLEN", hash_key), wrong_type),
            (("GETSET", hash_key, "v"), wrong_type),
            (("GETDEL", hash_key), wrong_type),
            (("GETEX", hash_key, "PERSIST"), wrong_type),
            (("HGET", hash_key, "f"), (b"$", b"v")),
            (("GETSET", key, value[1]), null),
            (("STRLEN", key), (b":", 3)),
            (("GETEX", key, "PXAT", 4_102_444_800_123), value),
            (("PEXPIRETIME", key), (b":", 4_102_444_800_123)),
            (("GETEX", key, "EXAT", 4_102_444_800), value),
            (("PEXPIRETIME", key), (b":", 4_102_444_800_000)),
            (("GETEX", key), value),
            (("PEXPIRETIME", key), (b":", 4_102_444_800_000)),
            (("GETEX", key, "PERSIST", "PERSIST"), value),
            (("PTTL", key), (b":", -1)),
            (("GETEX", key, "EX", 0), (b"-", b"ERR out of numeric range" if kvrocks else b"ERR invalid expire time in 'getex' command")),
            (("PTTL", key), (b":", -1)),
            (("GETEX", key, "EX", 1, "PX", 1), (b"-", b"ERR syntax error")),
            (("GETEX", key, "PXAT", 1), value),
            (("GET", key), null),
            (("SET", key, "expired", "PXAT", 1), OK),
            (("SETNX", key, value[1]), (b":", 1)),
            (("SETNX", key, b"other"), (b":", 0)),
        ]:
            expect(client, args, reply)
        for command, expiry in (("SETEX", 60), ("PSETEX", 60_000)):
            expect(client, (command, hash_key, expiry, value[1]), OK)
            assert 55_000 <= client.command("PTTL", hash_key)[1] <= 60_000
            expect(client, (command, hash_key, 0, "wrong"), (
                b"-", b"ERR invalid expire time" if kvrocks
                else f"ERR invalid expire time in '{command.lower()}' command".encode()
            ))
            expect(client, ("GET", hash_key), value)
        for unit, ttl in (("EX", 60), ("PX", 60_000)):
            expect(client, ("GETEX", key, unit, ttl, unit, ttl), value)
            assert 55_000 <= client.command("PTTL", key)[1] <= 60_000
        if server != "kvrocks":
            expect(client, ("GETEX", key, "PX", 2**63 - 1), (b"-", b"ERR invalid expire time in 'getex' command"))
        pipeline(client, [("GETSET", key, b"new"), ("PTTL", key), ("GETDEL", key), ("STRLEN", key)],
                 [value, (b":", -1), (b"$", b"new"), (b":", 0)])
        transaction(client, key, [("SETNX", key, value[1]), ("GETDEL", key)],
                    (b"*", [(b":", 1), value]))
        expect(client, ("SET", watch, value[1]), OK)
        for mutate, reply in [(("SETNX", watch, b"other"), (b":", 0)), (("GETDEL", watch), value)]:
            expect(client, ("WATCH", watch), OK)
            expect(other, mutate, reply)
            abort = mutate[0] == "GETDEL" or kvrocks
            aborted = (b"$" if kvrocks else b"*", None) if protocol == 2 else null
            pipeline(client, [("MULTI",), ("STRLEN", watch), ("EXEC",)],
                     [OK, QUEUED, aborted if abort else (b"*", [(b":", 3)])])


def p1_reopen():
    deadline = 4_102_444_800_123
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_FLUSH_MS="500") as (writer, address), Client(address) as client:
            expect(client, ("PSETEX", "replace", 60_000, b"old\0"), OK)
            expect(client, ("SETEX", "delete", 60, b"gone\xff"), OK)
            expect(client, ("SETNX", "persist", b"forever\0"), (b":", 1))
            started = time.monotonic()
            client.sock.sendall(
                frame("GETSET", "replace", b"new\0\xff")
                + frame("GETEX", "replace", "PXAT", deadline)
                + frame("GETDEL", "delete")
            )
            assert not select.select([client.sock], [], [], 0.05)[0], "reply before WAL flush"
            assert [client.reply() for _ in range(3)] == [
                (b"$", b"old\0"), (b"$", b"new\0\xff"), (b"$", b"gone\xff"),
            ]
            assert time.monotonic() - started >= 0.05
            writer.kill()
            writer.wait()
        with daemon(data) as (_, address), Client(address) as client:
            expect(client, ("GET", "replace"), (b"$", b"new\0\xff"))
            expect(client, ("PEXPIRETIME", "replace"), (b":", deadline))
            expect(client, ("GET", "delete"), (b"$", None))
            expect(client, ("GET", "persist"), (b"$", b"forever\0"))
    print("strings/P1: delayed mutation replies and acknowledged values and deadlines after SIGKILL passed")


def pipelined_durability():
    with tempfile.TemporaryDirectory() as data:
        keys = [f"pipeline:{i}" for i in range(11)]
        with daemon(data) as (writer, address), Client(address) as client:
            wal = Path(data) / "kvslate" / "wal"
            before = set(wal.iterdir())
            writes = [("SET", key, f"value:{i}") for i, key in enumerate(keys)]
            pipeline(client, [
                *writes, ("HSET", "pipeline:hash", "field", "value"),
                ("GET", keys[0]), ("SET", keys[0], "new", "GET"),
                ("GET", keys[0]), ("GET", keys[-1]),
            ], [
                *([OK] * len(writes)), (b":", 1), (b"$", b"value:0"), (b"$", b"value:0"),
                (b"$", b"new"), (b"$", b"value:10"),
            ])
            writer.kill()
            assert writer.wait(timeout=5) == -9
            flushes = len(set(wal.iterdir()) - before)
            assert 1 <= flushes <= 4, flushes
        with daemon(data) as (_, address), Client(address) as client:
            expect(client, ("DBSIZE",), (b":", len(keys) + 1))
            expect(client, ("HGET", "pipeline:hash", "field"), (b"$", b"value"))
            for i, key in enumerate(keys):
                expect(client, ("GET", key), (b"$", b"new" if i == 0 else f"value:{i}".encode()))

            value = b"x" * (768 * 1024)
            expect(client, ("SET", "pipeline:large", value), OK)
            pipeline(client, [("GET", "pipeline:large")] * 3, [(b"$", value)] * 3)
            pipeline(client, [
                ("GET", "pipeline:hash"), ("GET", "pipeline:absent"),
                ("SELECT", 1), ("GET", keys[0]), ("SELECT", 0), ("GET", keys[0]),
            ], [WRONG_TYPE, (b"$", None), OK, (b"$", None), OK, (b"$", b"new")])



def crash_reopen(name, before, after):
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (writer, address), Client(address) as client:
            before(client)
            writer.kill()
            writer.wait()
        with daemon(data) as (_, address), Client(address) as client:
            after(client)
    print(f"strings/{name}: acknowledged state recovered after SIGKILL")


def lcs_indices(protocol, length, matches):
    entries = [((b"$", b"matches"), (b"*", matches)), ((b"$", b"len"), (b":", length))]
    if protocol == 3:
        return b"%", entries
    return b"*", [frame for pair in entries for frame in pair]


def index_pair(a, b, length):
    return b"*", [(b"*", [(b":", a[0]), (b":", a[1])]), (b"*", [(b":", b[0]), (b":", b[1])]), (b":", length)]


def binary_string_cases(address, server, protocol):
    kvrocks = server == "kvrocks"
    invalid_int = (b"-", b"ERR value is not an integer or out of range")
    wrong_type = KV_WRONG_TYPE if kvrocks else WRONG_TYPE
    key = f"binary-{protocol}"
    left, right, empty, hash_key, untouched = (key + s for s in ("-left", "-right", "-empty", "-hash", "-untouched"))
    empty_range = ((b"_", None) if protocol == 3 else (b"$", None)) if kvrocks else (b"$", b"")
    with Client(address) as client:
        assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
        expect(client, ("SET", left, b"a\0z", "PXAT", 4_102_444_800_123), OK)
        pipeline(client, [("APPEND", left, b"\xffe"), ("GETRANGE", left, -4, -2), ("SUBSTR", left, -2, 99)],
                 [(b":", 5), (b"$", b"\0z\xff"), (b"$", b"\xffe")])
        expect(client, ("GETRANGE", left, -100, -99), empty_range if kvrocks else (b"$", b"a"))
        expect(client, ("GETRANGE", left, -1, -2), empty_range)
        expect(client, ("GETRANGE", left, -(2**63), 2**63 - 1), invalid_int if kvrocks else (b"$", b"a\0z\xffe"))
        expect(client, ("GETRANGE", untouched, 0, -1), empty_range)
        expect(client, ("SETRANGE", untouched, 3, b""), (b":", 0))
        expect(client, ("EXISTS", untouched), (b":", 0))
        expect(client, ("APPEND", empty, b""), (b":", 0))
        expect(client, ("EXISTS", empty), (b":", 1))
        expect(client, ("SUBSTR", empty, 0, -1), empty_range)
        expect(client, ("SETRANGE", empty, -1, b""), invalid_int if kvrocks else (b"-", b"ERR offset is out of range"))
        expect(client, ("SET", right, b"a\0\xffe!"), OK)
        matches = [index_pair((3, 4), (2, 3), 2), index_pair((0, 1), (0, 1), 2)]
        expect(client, ("LCS", left, right), (b"$", b"a\0\xffe"))
        expect(client, ("LCS", left, right, "LEN"), (b":", 4))
        expect(client, ("LCS", left, right, "IDX", "WITHMATCHLEN"), lcs_indices(protocol, 4, matches))
        expect(client, ("LCS", left, right, "MINMATCHLEN", 3, "IDX"), lcs_indices(protocol, 4, []))
        expect(client, ("LCS", left, untouched), (b"$", b""))
        expect(client, ("LCS", left, right, "IDX", "LEN"), (b"-", b"ERR If you want both the length and indexes, please just use IDX."))
        expect(client, ("HSET", hash_key, "f", "v"), (b":", 1))
        for cmd, args in (("GETRANGE", (0, -1)), ("SUBSTR", (0, -1)), ("APPEND", ("z",)), ("SETRANGE", (1, ""))):
            expect(client, (cmd, hash_key, *args), wrong_type)
        expect(client, ("LCS", hash_key, left), wrong_type if kvrocks else (b"-", b"ERR The specified keys must contain string values"))
        transaction(client, left,
                    [("SETRANGE", left, 7, b"!\0"), ("GETRANGE", left, 4, -1), ("PEXPIRETIME", left)],
                    (b"*", [(b":", 9), (b"$", b"e\0\0!\0"), (b":", 4_102_444_800_123)]))
        expect(client, ("SETRANGE", right, 2, b"x"), (b":", 5))
        expect(client, ("GET", right), (b"$", b"a\0xe!"))


def binary_string_reopen():
    max_string = 1024 * 1024
    string_limit = (b"-", b"ERR Kvslate string exceeds its size limit")

    def before(client):
        expect(client, ("SET", "sparse", b"start", "PXAT", 4_102_444_800_123), OK)
        expect(client, ("SETRANGE", "sparse", max_string - 2, b"\0\xff"), (b":", max_string))
        transaction(client, "sparse", [
            ("SETRANGE", "sparse", max_string, b"overflow"),
            ("APPEND", "sparse", b"overflow"),
            ("SETRANGE", "never-created", 2**63 - 1, b"overflow"),
            ("STRLEN", "sparse"), ("EXISTS", "never-created"),
        ], (b"*", [string_limit, string_limit, string_limit, (b":", max_string), (b":", 0)]))
        expect(client, ("SET", "a", b"a" * 511), OK)
        expect(client, ("SET", "b", b"a" * 512), OK)
        expect(client, ("LCS", "a", "a", "LEN"), (b":", 511))
        expect(client, ("LCS", "a", "b", "IDX"), (b"-", b"ERR Kvslate LCS exceeds its work limit"))

    def after(client):
        expect(client, ("STRLEN", "sparse"), (b":", max_string))
        expect(client, ("GETRANGE", "sparse", 0, 6), (b"$", b"start\0\0"))
        expect(client, ("GETRANGE", "sparse", -3, -1), (b"$", b"\0\0\xff"))
        expect(client, ("PEXPIRETIME", "sparse"), (b":", 4_102_444_800_123))
        expect(client, ("EXISTS", "never-created"), (b":", 0))

    crash_reopen("P2 binary editing", before, after)


def atomic_string_cases(address, server, protocol):
    redis = server == "redis"
    kvrocks = server == "kvrocks"
    wrong_type = KV_WRONG_TYPE if kvrocks else WRONG_TYPE
    null = (b"_", None) if protocol == 3 else (b"$", None)
    key = f"atomic-{protocol}"
    left, right, missing, hash_key, number = (key + s for s in ("-a", "-b", "-none", "-hash", "-num"))
    with Client(address) as client, Client(address) as other:
        assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
        expect(client, ("HSET", hash_key, "f", "v"), (b":", 1))
        expect(client, ("MSETNX", left, "new", hash_key, "wrong"), (b":", 0))
        expect(client, ("GET", left), null)
        transaction(client, left, [("MSETNX", left, "first", left, b"a\0", right, "b"), ("GET", left)],
                    (b"*", [(b":", 1), (b"$", b"a\0")]))
        expect(client, ("COMMAND", "GETKEYS", "MSETEX", 2, b"a\0", "v", b"b\xff", "x", "PX", 60),
               (b"-", b"ERR Invalid command specified") if redis else
               (b"*", [(b"$", b"a\0"), (b"$", b"b\xff")]))

        if redis:
            for command, args in (
                ("MSETEX", (1, left, "new", "PX", 1000)), ("CAS", (left, "wrong", "new")),
                ("CAD", (left, "wrong")), ("DELEX", (left, "IFEQ", "wrong")),
            ):
                reply = client.command(command, *args)
                assert reply[0] == b"-" and reply[1].startswith(f"ERR unknown command '{command}'".encode()), reply
        else:
            for args, reply in [
                (("MSETEX", 2, missing, "new", left, "wrong", "NX"), (b":", 0)),
                (("MSETEX", 2, left, "wrong", missing, "new", "XX"), (b":", 0)),
                (("GET", left), (b"$", b"a\0")),
                (("EXISTS", missing), (b":", 0)),
                (("MSETEX", 2, left, "new", right, "newer", "PXAT", 4_102_444_800_123), (b":", 1)),
                (("MSETEX", 2, left, "first", left, b"a\0", "KEEPTTL", "XX"), (b":", 1)),
                (("PEXPIRETIME", left), (b":", 4_102_444_800_123)),
                (("PEXPIRETIME", right), (b":", 4_102_444_800_123)),
                (("MSETEX", 2, left, "wrong", right, "wrong", "EX", 0), (b"-", b"ERR out of numeric range")),
                (("MSETEX", 1, left, "wrong", "EX", 0, "EX", 60), (b"-", b"ERR out of numeric range")),
                (("CAS", missing, "none", "new"), (b":", -1)),
                (("CAD", missing, "none"), (b":", -1)),
                (("DELEX", missing), (b":", 0)),
                (("CAS", hash_key, "none", "new"), wrong_type),
                (("CAD", hash_key, "none"), wrong_type),
                (("DELEX", hash_key), wrong_type),
                (("MSETEX", 1, hash_key, b"replaced\0", "XX"), (b":", 1)),
                (("TYPE", hash_key), (b"+", b"string")),
                (("CAS", left, "wrong", "new"), (b":", 0)),
                (("CAS", left, b"a\0", "new", "KEEPTTL"), (b"-", b"ERR syntax error")),
                (("CAS", left, b"a\0", "new", "PX", 0, "PX", 60_000), (b"-", b"ERR out of numeric range")),
                (("PEXPIRETIME", left), (b":", 4_102_444_800_123)),
                (("CAS", left, b"a\0", "updated", "EXAT", 4_102_444_800), (b":", 1)),
                (("PEXPIRETIME", left), (b":", 4_102_444_800_000)),
                (("CAS", left, "updated", b"updated\xff"), (b":", 1)),
                (("PTTL", left), (b":", -1)),
                (("CAD", left, "updated"), (b":", 0)),
                (("CAD", left, b"updated\xff"), (b":", 1)),
                (("DELEX", right, "IFEQ", "wrong"), (b":", 0)),
                (("DELEX", right, "IFNE", "newer"), (b":", 0)),
                (("DELEX", right, "IFEQ", "newer"), (b":", 1)),
                (("DELEX", hash_key, "IFNE", "different"), (b":", 1)),
            ]:
                expect(client, args, reply)
            for unit, ttl in (("EX", 60), ("PX", 60_000)):
                expect(client, ("MSETEX", 1, left, "first", unit, ttl), (b":", 1))
                assert 55_000 <= client.command("PTTL", left)[1] <= 60_000
                expect(client, ("CAS", left, "first", "updated", unit, ttl), (b":", 1))
                assert 55_000 <= client.command("PTTL", left)[1] <= 60_000
            expect(client, ("MSETEX", 1, right, "short", "EXAT", 1), (b":", 1))
            expect(client, ("EXISTS", right), (b":", 0))
            expect(client, ("DELEX", left, "IFDEQ", "zzzzzzzzzzzzzzzz"), (b":", 0))
            expect(client, ("DELEX", left, "IFDEQ", "short"),
                   (b"-", b"ERR ERR digest must be exactly 16 hexadecimal characters"))
            delex_digests(client, left + "-digest")
            if not kvrocks:
                expect(client, ("WATCH", left), OK)
                expect(other, ("CAS", left, "wrong", "wrong"), (b":", 0))
                expect(other, ("MSETEX", 2, left, "wrong", missing, "wrong", "NX"), (b":", 0))
                expect(other, ("MSETNX", left, "wrong", missing, "wrong"), (b":", 0))
                pipeline(client, [("MULTI",), ("GET", left), ("EXEC",)],
                         [OK, QUEUED, (b"*", [(b"$", b"updated")])])
            transaction(client, left, [("CAS", left, "updated", "third"), ("DELEX", left)],
                        (b"*", [(b":", 1), (b":", 1)]))

        expect(client, ("SET", number, "2", "PXAT", 4_102_444_800_123), OK)
        transaction(client, number, [("INCRBYFLOAT", number, "0.5"), ("GET", number)],
                    (b"*", [(b"$", b"2.5"), (b"$", b"2.5")]))
        expect(client, ("PEXPIRETIME", number), (b":", 4_102_444_800_123))
        expect(client, ("INCRBYFLOAT", number, " 1"), (b"-", b"ERR value is not a valid float"))
        expect(client, ("INCRBYFLOAT", number, "inf"), (b"-", (
            b"ERR increment would produce NaN or Infinity" if redis
            else b"ERR Invalid argument: increment would produce NaN or Infinity"
        )))
        expect(client, ("GET", number), (b"$", b"2.5"))
        expect(client, ("HSET", number + "-hash", "f", "v"), (b":", 1))
        expect(client, ("INCRBYFLOAT", number + "-hash", "1"), wrong_type)
        expect(client, ("SET", number, "0.1"), OK)
        expect(client, ("INCRBYFLOAT", number, "0.2"), (b"$", b"0.3" if redis else b"0.30000000000000004"))
        expect(client, ("GET", number), (b"$", b"0.3" if redis else b"0.30000000000000004"))
        expect(client, ("SET", number, "1"), OK)
        result = client.command("INCRBYFLOAT", number, "1e20")
        expected = (b"100000000000000000000", b"100000000000000000001") if redis else (b"1e+20",)
        assert result[0] == b"$" and result[1] in expected, (server, result)
        expect(client, ("GET", number), result)
        if not redis:
            expect(client, ("INCRBYFLOAT", missing, "1e308"), (b"$", b"1e+308"))
            expect(client, ("INCRBYFLOAT", missing, "1e308"),
                   (b"-", b"ERR Invalid argument: increment would produce NaN or Infinity"))
            expect(client, ("GET", missing), (b"$", b"1e+308"))


def conditional_set_cases(client, server, protocol):
    key = f"conditional-set-{protocol}"
    null = (b"_" if protocol == 3 else b"$", None)
    syntax = (b"-", b"ERR syntax error")
    options = {"IFEQ": ("hello", True), "IFNE": ("hello", False),
               "IFDEQ": ("9555E8555C62DCFD", True), "IFDNE": ("9555e8555c62dcfd", False)}
    if server == "redis":
        for flag, (operand, _) in options.items():
            expect(client, ("SET", key, "new", flag, operand), syntax)
        return
    for flag, (operand, equal) in options.items():
        assert client.command("DEL", key)[0] == b":"
        expect(client, ("SET", key, "new", flag, operand), null if equal else OK)
        expect(client, ("SET", key, "hello", "PX", 30000), OK)
        expires = client.command("PEXPIRETIME", key)
        pipeline(client, [("SET", key, "new", "GET", flag, operand, "KEEPTTL"), ("GET", key)],
                 [(b"$", b"hello"), (b"$", b"new" if equal else b"hello")])
        expect(client, ("PEXPIRETIME", key), expires)
        for conflict in [("NX",), ("XX",), ("IFNE" if flag == "IFEQ" else "IFEQ", "hello")]:
            expect(client, ("SET", key, "new", flag, operand, *conflict), syntax)
        expect(client, ("SET", key, "new", flag), (b"-", b"ERR no more item to parse"))
    expect(client, ("SET", key, "new", "IFEQ", "never", "ifeq", "hello", "GET"), (b"$", b"hello"))
    expect(client, ("GET", key), (b"$", b"new"))
    for value, digest in [(b"", b"2d06800538d394c2"), (b"\0\xff", b"a99b043a346c8bf3"),
                          (b"a" * 240, b"993c46d96a01b5c6"), (b"a" * 241, b"f6cfef5c5aca1930"),
                          (b"a" * 1024, b"4a5d6b09a9587a1c")]:
        expect(client, ("SET", key, value), OK)
        if server == "kvrocks":
            expect(client, ("DIGEST", key), (b"$", digest))
        expect(client, ("SET", key, "new", "IFDEQ", digest.upper()), OK)
    expect(client, ("SET", key, "new", "IFDEQ", "0" * 15),
           (b"-", b"ERR ERR digest must be exactly 16 hexadecimal characters"))
    expect(client, ("SET", key, "new", "IFDNE", "x" * 16), OK)
    absolute = 2000000000000
    transaction(client, key, [("SET", key, "hello"), ("SET", key, "world", "IFEQ", "hello", "PXAT", absolute),
                              ("GET", key), ("PEXPIRETIME", key)],
                (b"*", [OK, OK, (b"$", b"world"), (b":", absolute)]))
    expect(client, ("EVAL", "return redis.call('SET',KEYS[1],'script','IFNE','missing','GET','EX',30)", 1, key),
           (b"$", b"world"))
    pttl = client.command("PTTL", key)
    assert pttl[0] == b":" and 29000 <= pttl[1] <= 30000, pttl
    expect(client, ("HSET", key + "-hash", "a", "b"), (b":", 1))
    for flag, (operand, _) in options.items():
        response = client.command("SET", key + "-hash", "new", flag, operand)
        assert response[0] == b"-" and b"WRONGTYPE" in response[1], response


def conditional_set_roles():
    with tempfile.TemporaryDirectory() as data, daemon(data, KVSLATE_PASSWORD="set-default",
            KVSLATE_OPERATOR_PASSWORD="set-operator") as (_, address):
        with Client(address) as operator, Client(address) as tenant:
            expect(operator, ("AUTH", "operator", "set-operator"), OK)
            expect(operator, ("NAMESPACE", "ADD", "conditional-set", "set-tenant"), OK)
            expect(tenant, ("AUTH", "set-tenant"), OK)
            for protocol in (2, 3):
                for client in (operator, tenant):
                    client.command("HELLO", protocol)
                    conditional_set_cases(client, "kvslate", protocol)
                key = f"conditional-set-{protocol}"
                expect(tenant, ("SET", key, "tenant", "IFEQ", "script"), OK)
                expect(operator, ("GET", key), (b"$", b"script"))


def delex_digests(client, key):
    # DIGEST outputs from Kvrocks 2.17.0 at the XXH3 length transitions.
    for length, digest in [
        (0, "2d06800538d394c2"), (3, "522093f641a1c26f"),
        (4, "3dda2df1bb04b10f"), (8, "b430eb805b977250"),
        (9, "01ff8a25ebb0a970"), (16, "4bd2016c38ac0df6"),
        (17, "2ca82f208c17259e"), (128, "1b09a85145c8cde2"),
        (129, "a0767aae43b2165c"), (240, "3155589be125568a"),
        (241, "dd3f6bbe79b4f6e0"), (1024, "7e7d3d69e357b8eb"),
        (1025, "d725da172d0e3d38"), (6149, "45550257e69768bc"),
    ]:
        value = bytes((i * 169 + length) % 256 for i in range(length))
        expect(client, ("SET", key, value), OK)
        expect(client, ("DELEX", key, "IFDEQ", digest.upper()), (b":", 1))
    expect(client, ("SET", key, b""), OK)
    expect(client, ("DELEX", key, "IFDNE", "2d06800538d394c2"), (b":", 0))
    expect(client, ("DELEX", key, "IFDNE", "2d06800538d39400"), (b":", 1))


def atomic_string_reopen():
    deadline = 4_102_444_800_123

    def before(client):
        expect(client, ("MSETEX", 2, "a", b"a\0", "b", b"b\xff", "PXAT", deadline), (b":", 1))
        expect(client, ("INCRBYFLOAT", "number", "1e16"), (b"$", b"10000000000000000"))
        expect(client, ("CAS", "a", b"a\0", b"updated\0", "PXAT", deadline), (b":", 1))
        expect(client, ("CAD", "b", b"b\xff"), (b":", 1))
        expect(client, ("MSETNX", "not-written", "new", "a", "wrong"), (b":", 0))
        transaction(client, "a", [("MSETEX", 2, "not-written", "new", "a", "wrong", "PX", 2**63 - 1),
                                  ("GET", "a"), ("EXISTS", "not-written")],
                    (b"*", [(b"-", b"ERR out of numeric range"), (b"$", b"updated\0"), (b":", 0)]))

    def after(client):
        expect(client, ("GET", "a"), (b"$", b"updated\0"))
        expect(client, ("PEXPIRETIME", "a"), (b":", deadline))
        expect(client, ("MGET", "b", "not-written", "number"),
               (b"*", [(b"$", None), (b"$", None), (b"$", b"10000000000000000")]))

    crash_reopen("P2 atomic strings", before, after)


def bitmap_cases(address, server, protocol):
    kvrocks = server == "kvrocks"
    null = (b"_", None) if protocol == 3 else (b"$", None)
    wrong_type = KV_WRONG_TYPE if kvrocks else WRONG_TYPE
    key = f"bitmap-{protocol}"
    left, right, missing, dest, hash_key, field, failed, wide = (key + s for s in (
        "-a", "-b", "-missing", "-out", "-hash", "-field", "-failed", "-wide",
    ))
    with Client(address) as client:
        assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
        expect(client, ("COMMAND", "GETKEYS", "BITOP", "OR", b"out\0", b"in\xff", "dup", "dup"),
               (b"*", [(b"$", b"out\0"), (b"$", b"in\xff"), (b"$", b"dup"), (b"$", b"dup")]))
        pipeline(client, [("GETBIT", missing, 0), ("SETBIT", left, 9, 1), ("GETBIT", left, 9), ("GET", left)],
                 [(b":", 0), (b":", 0), (b":", 1), (b"$", b"\0@")])
        expect(client, ("GETBIT", missing, 2**32 - 1), (b":", 0))
        expect(client, ("GETBIT", missing, 2**32), (b"-", b"ERR bit offset is not an integer or out of range"))
        expect(client, ("SETBIT", left, 0, 2), (b"-", b"ERR bit is not an integer or out of range"))
        expect(client, ("TYPE", left), (b"+", b"bitmap" if kvrocks else b"string"))
        expect(client, ("STRLEN", left), wrong_type if kvrocks else (b":", 2))
        expect(client, ("BITCOUNT", left, 8, 10, "BIT"), (b":", 1))
        expect(client, ("BITPOS", left, 1), (b":", 9))
        expect(client, ("BITCOUNT", missing), (b":", 0))
        expect(client, ("BITPOS", missing, 0, 3, 4), (b":", 0))
        expect(client, ("BITPOS", missing, 1), (b":", -1))
        expect(client, ("BITPOS", left, 2), (b"-", b"ERR The bit argument must be 1 or 0."))
        expect(client, ("SET", right, b"\xff\0\x81"), OK)
        for args, reply in [
            (("BITCOUNT", right), (b":", 10)),
            (("BITCOUNT", right, 1, -1, "BYTE"), (b":", 2)),
            (("BITCOUNT", right, -100, -99), (b":", 8)),
            (("BITCOUNT", right, 7, 16, "BIT"), (b":", 2)),
            (("BITCOUNT", right, 0), (b"-", b"ERR syntax error")),
            (("BITPOS", right, 0, -1), (b":", 17)),
            (("BITPOS", right, 1, 1, 1), (b":", -1)),
            (("BITPOS", right, 0, 7, 9, "BIT"), (b":", 8)),
            (("BITPOS", right, 0, 0, 7, "BIT"), (b":", -1)),
        ]:
            expect(client, args, reply)
        expect(client, ("SET", dest, b"\xff"), OK)
        expect(client, ("BITPOS", dest, 0), (b":", 8))
        expect(client, ("BITPOS", dest, 0, 0, 0), (b":", -1))
        status = (b"-", b"ERR Not implemented: " + WRONG_TYPE[1]) if kvrocks else (b":", 3)
        expect(client, ("BITOP", "OR", dest, right, left), status)
        expect(client, ("GET", dest), (b"$", b"\xff" if kvrocks else b"\xff@\x81"))
        expect(client, ("DEL", right), (b":", 1))
        expect(client, ("SETBIT", right, 2, 1), (b":", 0))
        expect(client, ("PEXPIREAT", dest, 4_102_444_800_123), (b":", 1))
        transaction(client, dest, [
            ("BITOP", "OR", dest, left, right), ("GET", dest), ("PTTL", dest),
            ("BITOP", "NOT", dest, dest), ("GET", dest), ("BITCOUNT", dest),
            ("BITOP", "XOR", dest, left, left), ("GET", dest),
            ("BITOP", "AND", left, left, missing), ("GET", left),
        ], (b"*", [
            (b":", 2), (b"$", b" @"), (b":", -1), (b":", 2), (b"$", b"\xdf\xbf"), (b":", 14),
            (b":", 2), (b"$", b"\0\0"), (b":", 2), (b"$", b"\0\0"),
        ]))
        expect(client, ("BITOP", "XOR", dest, missing), (b":", 0))
        expect(client, ("GET", dest), null)
        expect(client, ("BITOP", "NOT", dest, left, right), (b"-", b"ERR BITOP NOT must be called with a single source key."))
        expect(client, ("HSET", hash_key, "f", "v"), (b":", 1))
        for args in (("GETBIT", hash_key, 3), ("SETBIT", hash_key, 1, 0), ("BITCOUNT", hash_key),
                     ("BITPOS", hash_key, 0), ("BITOP", "OR", dest, hash_key)):
            expect(client, args, wrong_type)
        for cmd in ("BITFIELD", "BITFIELD_RO"):
            expect(client, (cmd, hash_key, "GET", "u1", 0), (b"*", []) if kvrocks else wrong_type)
        expect(client, ("BITFIELD_RO", field, "GET", "u8", "#1"), (b"*", [(b":", 0)]))
        expect(client, ("EXISTS", field), (b":", 0))
        expect(client, ("BITFIELD_RO", field, "SET", "u8", 0, 3), (b"-", b"ERR BITFIELD_RO only supports the GET subcommand"))
        expect(client, ("BITFIELD", failed, "OVERFLOW", "FAIL", "SET", "u2", 10, 4), (b"*", [null]))
        expect(client, ("EXISTS", failed), (b":", 0 if kvrocks else 1))
        expect(client, ("BITFIELD", field, "SET", "u1", 9, 1, "GET", "u4", 8), (b"*", [(b":", 0), (b":", 4)]))
        expect(client, ("GET", field), (b"$", b"\0\x02" if kvrocks else b"\0@"))
        expect(client, ("PEXPIREAT", field, 4_102_444_800_123), (b":", 1))
        expect(client, ("BITFIELD", field, "OVERFLOW", "SAT", "SET", "i4", "#0", 99,
                        "INCRBY", "i4", "#0", 1, "GET", "i4", "#0"), (b"*", [(b":", 0), (b":", 7), (b":", 7)]))
        expect(client, ("BITFIELD", field, "OVERFLOW", "WRAP", "SET", "u4", "#1", 99,
                        "INCRBY", "u4", "#1", -4, "GET", "u4", "#1"), (b"*", [(b":", 0), (b":", 15), (b":", 15)]))
        expect(client, ("PEXPIRETIME", field), (b":", 4_102_444_800_123))
        expect(client, ("BITFIELD", wide, "SET", "i64", 0, -(2**63), "INCRBY", "i64", 0, -1),
               (b"*", [(b":", 0), (b":", -2 if kvrocks else 2**63 - 1)]))
        expect(client, ("BITFIELD", wide, "SET", "u63", 0, 2**63 - 1, "INCRBY", "u63", 0, 1),
               (b"*", [(b":", 2**63 - 1 if kvrocks else 2**62 - 1), (b":", 0)]))
        expect(client, ("BITFIELD", wide + "-unsigned", "OVERFLOW", "SAT", "SET", "u10", 63, -1,
                        "GET", "u10", 63, "INCRBY", "u10", 63, -1024),
               (b"*", [(b":", 0), (b":", 1023), (b":", 0)]))
        with Client(address) as other:
            expect(client, ("WATCH", left, field), OK)
            expect(other, ("SETBIT", left, 0, 0), (b":", 0))
            expect(other, ("BITFIELD", field, "SET", "i4", "#0", 7), (b"*", [(b":", 7)]))
            aborted = (b"$", None) if protocol == 2 else null
            pipeline(client, [("MULTI",), ("GETBIT", left, 0), ("EXEC",)],
                     [OK, QUEUED, aborted if kvrocks else (b"*", [(b":", 0)])])


def bitmap_reopen():
    max_bits = 8 * 1024 * 1024
    deadline = 4_102_444_800_123
    limit = (b"-", b"ERR Kvslate string exceeds its size limit")

    def before(client):
        expect(client, ("SET", "sparse-bits", b"\0", "PXAT", deadline), OK)
        expect(client, ("SETBIT", "sparse-bits", max_bits - 1, 1), (b":", 0))
        expect(client, ("SETBIT", "sparse-bits", max_bits, 1), limit)
        expect(client, ("BITFIELD", "sparse-bits", "SET", "u1", 0, 1, "SET", "u8", max_bits - 7, 255), limit)
        expect(client, ("BITFIELD_RO", "sparse-bits", "GET", "u8", max_bits - 8), (b"*", [(b":", 1)]))
        expect(client, ("BITOP", "OR", "dest", "sparse-bits", "sparse-bits"), (b":", max_bits // 8))
        transaction(client, "dest", [
            ("BITOP", "XOR", "dest", "sparse-bits", "sparse-bits", "sparse-bits"),
            ("GETBIT", "dest", 0), ("GETBIT", "dest", max_bits - 1),
        ], (b"*", [(b"-", b"ERR Kvslate BITOP exceeds its work limit"), (b":", 0), (b":", 1)]))

    def after(client):
        expect(client, ("PEXPIRETIME", "sparse-bits"), (b":", deadline))
        expect(client, ("BITCOUNT", "sparse-bits"), (b":", 1))
        expect(client, ("BITCOUNT", "dest"), (b":", 1))
        expect(client, ("BITPOS", "dest", 1), (b":", max_bits - 1))

    crash_reopen("bitmaps", before, after)


def hll_cases(address, server, protocol):
    kvrocks = server == "kvrocks"
    null = (b"_", None) if protocol == 3 else (b"$", None)
    invalid = (b"-", b"WRONGTYPE Key is not a valid HyperLogLog string value.")
    key = f"hll-{protocol}"
    left, right, missing, dest, plain, hash_key, empty = (key + s for s in (
        "-a", "-b", "-missing", "-out", "-plain", "-hash", "-empty",
    ))
    a, b, c = b"a\0\xff", b"b\xff", b"c\0"
    with Client(address) as client:
        assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
        expect(client, ("PFCOUNT", missing), (b":", 0))
        expect(client, ("PFADD", empty), (b":", 0 if kvrocks else 1))
        expect(client, ("PFCOUNT", empty), (b":", 0))
        expect(client, ("TYPE", empty), (b"+", b"none" if kvrocks else b"string"))
        expect(client, ("PFMERGE", missing), OK)
        expect(client, ("TYPE", missing), (b"+", b"none" if kvrocks else b"string"))
        pipeline(client, [("PFADD", left, a, b), ("PFADD", left, a), ("PFCOUNT", left)],
                 [(b":", 1), (b":", 0), (b":", 2)])
        expect(client, ("PFADD", right, b, c), (b":", 1))
        expect(client, ("TYPE", right), (b"+", b"hyperloglog" if kvrocks else b"string"))
        if kvrocks:
            expect(client, ("GET", right), KV_WRONG_TYPE)
        else:
            tag, encoded = client.command("GET", right)
            assert tag == b"$" and encoded.startswith(b"HYLL")
        expect(client, ("PFCOUNT", left, right, missing, left), (b":", 3))
        expect(client, ("PFMERGE", dest, left), OK)
        expect(client, ("PEXPIREAT", dest, 4_102_444_800_123), (b":", 1))
        transaction(client, dest, [("PFMERGE", dest, right, dest), ("PFCOUNT", dest), ("PFMERGE", dest, left),
                                   ("PFCOUNT", dest), ("PEXPIRETIME", dest)],
                    (b"*", [OK, (b":", 3), OK, (b":", 3), (b":", 4_102_444_800_123)]))
        expect(client, ("SET", plain, b"not an HLL"), OK)
        expect(client, ("HSET", hash_key, "f", "v"), (b":", 1))
        expect(client, ("PFADD", plain, a), KV_WRONG_TYPE if kvrocks else invalid)
        expect(client, ("PFCOUNT", plain), KV_WRONG_TYPE if kvrocks else invalid)
        expect(client, ("PFCOUNT", hash_key), KV_WRONG_TYPE if kvrocks else WRONG_TYPE)
        expect(client, ("PFMERGE", dest, left, plain), OK if kvrocks else invalid)
        expect(client, ("PFCOUNT", dest), (b":", 3))
        expect(client, ("PEXPIRETIME", dest), (b":", 4_102_444_800_123))
        expect(client, ("GET", plain), (b"$", b"not an HLL"))
        expect(client, ("GET", key + "-control"), null)
        if protocol == 3:
            corpus = [i.to_bytes(4, "big") + b"\0\xff-hll" for i in range(4000)]
            k1, k2 = key + "-corpus-a", key + "-corpus-b"
            for start in range(0, 3000, 500):
                expect(client, ("PFADD", k1, *corpus[start:start + 500]), (b":", 1))
                expect(client, ("PFADD", k2, *corpus[start + 1000:start + 1500]), (b":", 1))
            tag, count = client.command("PFCOUNT", k1, k2)
            assert tag == b":" and 3900 <= count <= 4100, (server, count)
            expect(client, ("PFMERGE", dest, k1, k2), OK)
            tag, count = client.command("PFCOUNT", dest)
            assert tag == b":" and 3900 <= count <= 4105, (server, count)


def hll_interop_reopen():
    deadline = 4_102_444_800_123
    limit = (b"-", b"ERR Kvslate HyperLogLog exceeds its work limit")
    corrupt = (b"-", b"INVALIDOBJ Corrupted HLL object detected")
    with reference("redis") as address, Client(address) as redis:
        corpus = [i.to_bytes(4, "big") + b"\0\xff-wire" for i in range(5500)]
        expect(redis, ("PFADD", "sparse", *corpus[:4]), (b":", 1))
        sparse = redis.command("GET", "sparse")[1]
        assert sparse[:5] == b"HYLL\1"
        for start in range(0, len(corpus), 500):
            expect(redis, ("PFADD", "dense", *corpus[start:start + 500]), (b":", 1))
        dense = redis.command("GET", "dense")[1]
        assert dense[:5] == b"HYLL\0"
        count = redis.command("PFCOUNT", "dense")
        assert count[0] == b":" and 5350 <= count[1] <= 5650, count
        expected = None

        def before(client):
            nonlocal expected
            expect(client, ("SET", "source", dense), OK)
            expect(client, ("SET", "dest", sparse, "PXAT", deadline), OK)
            expect(client, ("PFCOUNT", "dest"), (b":", 4))
            expect(client, ("PFCOUNT", "source"), count)
            expect(client, ("PFMERGE", "dest", "source"), OK)
            expect(client, ("PFCOUNT", "dest"), count)
            expected = client.command("GET", "dest")
            assert expected[0] == b"$" and expected[1][:5] == b"HYLL\0" and len(expected[1]) == 12304
            expect(redis, ("SET", "roundtrip", expected[1]), OK)
            expect(redis, ("PFCOUNT", "roundtrip"), count)
            expect(redis, ("PFADD", "roundtrip", *corpus[:500]), (b":", 0))
            expect(client, ("SET", "corrupt", b"HYLL\1" + b"\0" * 10 + b"\x80\x40"), OK)
            expect(client, ("PFCOUNT", "corrupt"), corrupt)
            expect(client, ("PFADD", "corrupt", b"item"), corrupt)
            expect(client, ("PFCOUNT", *(["source"] * 128)), count)
            expect(client, ("PFCOUNT", *(["source"] * 129)), limit)
            transaction(client, "dest", [
                ("PFMERGE", "dest", "source", "corrupt"),
                ("PFMERGE", "dest", *(["source"] * 128)),
                ("PFCOUNT", "dest"), ("PEXPIRETIME", "dest"),
            ], (b"*", [corrupt, limit, count, (b":", deadline)]))

        def after(client):
            expect(client, ("PFCOUNT", "dest"), count)
            expect(client, ("PEXPIRETIME", "dest"), (b":", deadline))
            expect(client, ("GET", "dest"), expected)

        crash_reopen("HyperLogLog", before, after)


def concurrency(address):
    def contender(_):
        with Client(address) as client:
            winner = client.command("SET", "race", "winner", "NX", "PX", 300000)
            for _ in range(25):
                assert client.command("INCR", "total")[0] == b":"
            return winner

    with ThreadPoolExecutor(max_workers=8) as pool:
        winners = list(pool.map(contender, range(8)))
    assert winners.count((b"+", b"OK")) == 1
    assert winners.count((b"$", None)) == 7
    with Client(address) as client:
        assert client.command("GET", "total") == (b"$", b"200")
        client.command("MSET", "left", "0", "right", "0")

    ready = threading.Barrier(3)
    def writer():
        with Client(address) as client:
            ready.wait(timeout=3)
            for i in range(80):
                assert client.command("MSET", "left", i, "right", i) == (b"+", b"OK")

    def reader():
        with Client(address) as client:
            ready.wait(timeout=3)
            for _ in range(80):
                kind, (left, right) = client.command("MGET", "left", "right")
                assert kind == b"*" and left == right

    with ThreadPoolExecutor(max_workers=3) as pool:
        for result in [pool.submit(writer), pool.submit(reader), pool.submit(reader)]:
            # All three tasks have been submitted before waiting for results.
            result.result()
    print("strings: eight concurrent contenders, 200 increments, and atomic MSET/MGET passed")


def strings():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (_, address):
            transcript("strings", address)
            concurrency(address)

    compare_references("strings", [
        ("GET", "missing"),
        ("SET", b"key\0", b"value\0\xff"),
        ("GET", b"key\0"),
        ("MSET", "a", "first", "b", "second"),
        ("MGET", "b", "missing", "a"),
        ("INCR", "counter"),
    ])
    parity_cases("P1", p1_cases)
    conditional_set_roles()
    p1_reopen()
    pipelined_durability()
    parity_cases("P2 binary editing", binary_string_cases)
    binary_string_reopen()
    parity_cases("P2 atomic strings", atomic_string_cases)
    atomic_string_reopen()
    parity_cases("bitmaps", bitmap_cases)
    bitmap_reopen()
    parity_cases("HyperLogLog", hll_cases)
    hll_interop_reopen()

import random
import tempfile
import time
from collections import Counter
from contextlib import ExitStack

from .runner import Client, compare, daemon, frame, reference, transcript


def hashes():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            transcript("hashes", address)
            with Client(address) as client:
                key = b"model\x00\xff"
                state = {}
                fields = [b"", b"\x00", b"a\xff", b"a", b"4"]
                rng = random.Random(20261214)
                for _ in range(500):
                    action = rng.choice(["set", "del", "read", "reset"])
                    keys = rng.choices(fields, k=rng.randint(1, 4))
                    if action == "set":
                        values = [rng.randbytes(rng.randint(0, 6)) for _ in keys]
                        added = len(set(keys) - state.keys())
                        args = [part for pair in zip(keys, values) for part in pair]
                        assert client.command("HSET", key, *args) == (b":", added)
                        state.update(zip(keys, values))
                    elif action == "del":
                        removed = len(set(keys) & state.keys())
                        assert client.command("HDEL", key, *keys) == (b":", removed)
                        for field in keys:
                            state.pop(field, None)
                    elif action == "reset":
                        assert client.command("DEL", key) == (b":", int(bool(state)))
                        state.clear()
                    else:
                        assert client.command("HMGET", key, *keys) == (b"*", [(b"$", state.get(field)) for field in keys])
                    assert client.command("HLEN", key) == (b":", len(state))
                large = b"x" * (900 * 1024)
                for field in ("a", "b", "c"):
                    assert client.command("HSET", "large", field, large) == (b":", 1)
                assert client.command("HGETALL", "large") == flat_pairs(
                    [(field, large) for field in (b"a", b"b", b"c")]
                )
                assert client.command("HMGET", "large", "a", "a", "a")[0] == b"-"
                assert client.command("HLEN", "large") == (b":", 3)
                assert client.command("HSET", key, b"durable\x00", b"payload\xff")[0] == b":"
                proc.kill()
                proc.wait()
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("HGET", b"model\x00\xff", b"durable\x00") == (b"$", b"payload\xff")
    parity()
    print("hashes: 500 deterministic model steps, bounded replies and binary hash replay passed")


OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
WRONG_TYPE = b"WRONGTYPE Operation against a key holding the wrong kind of value"
KVROCKS_ERROR = b"ERR Invalid argument: "


def pipeline(client, commands):
    client.sock.sendall(b"".join(frame(*args) for args in commands))
    return [client.reply() for _ in commands]


def wrong_type(server):
    return (b"-", KVROCKS_ERROR + WRONG_TYPE if server == "kvrocks" else WRONG_TYPE)


def null(protocol):
    return (b"$" if protocol == 2 else b"_", None)


def conditional(client, observer, server, protocol):
    key = b"nx\x00\xff" + bytes([protocol])
    assert client.command("HSETNX", key, b"", b"") == (b":", 1)
    assert client.command("PEXPIRE", key, 120_000) == (b":", 1)
    deadline = client.command("PEXPIRETIME", key)
    assert deadline[0] == b":" and deadline[1] > 0
    commands = [
        ("HSETNX", key, b"", b"overwrite"),
        ("HSETNX", key, b"\xff", b"\x00\xff"),
        ("HGET", key, b""),
        ("PEXPIRETIME", key),
    ]
    assert pipeline(client, commands) == [(b":", 0), (b":", 1), (b"$", b""), deadline]
    extra = client.command("HSETNX", key, b"", "no", b"a", "first", b"a", "last", b"b", "")
    if server == "redis":
        assert extra == (b"-", b"ERR wrong number of arguments for 'hsetnx' command")
        assert client.command("HGET", key, "a") == null(protocol)
    else:
        assert extra == (b":", 2)
        assert client.command("HGET", key, "a") == (b"$", b"last")
    assert client.command("HGET", key, b"") == (b"$", b"")
    malformed = client.command("HSETNX", key, "bad", "value", "unpaired")
    assert malformed == (b"-", b"ERR wrong number of arguments" if server == "kvrocks" else
                         b"ERR wrong number of arguments for 'hsetnx' command")
    assert client.command("HGET", key, "bad") == null(protocol)

    assert observer.command("WATCH", key) == OK
    assert client.command("HSETNX", key, b"", "ignored") == (b":", 0)
    results = pipeline(observer, [("MULTI",), ("HSETNX", key, "exec", "saved"), ("EXEC",)])
    if server == "kvrocks":
        assert results == [OK, QUEUED, null(protocol)]
        assert client.command("HGET", key, "exec") == null(protocol)
        assert observer.command("WATCH", key) == OK
        results = pipeline(observer, [("MULTI",), ("HSETNX", key, "exec", "saved"), ("EXEC",)])
    assert results == [OK, QUEUED, (b"*", [(b":", 1)])]
    assert observer.command("WATCH", key) == OK
    assert client.command("HSETNX", key, "touch", "new") == (b":", 1)
    assert pipeline(observer, [("MULTI",), ("HSETNX", key, "aborted", "no"), ("EXEC",)]) == [
        OK, QUEUED, (b"*", None) if protocol == 2 and server != "kvrocks" else null(protocol),
    ]
    assert client.command("HGET", key, "aborted") == null(protocol)
    assert client.command("PEXPIRETIME", key) == deadline

    expired = key + b":expired"
    assert client.command("HSET", expired, b"", "old") == (b":", 1)
    assert client.command("PEXPIRE", expired, 1) == (b":", 1)
    time.sleep(0.025)
    assert client.command("HSETNX", expired, b"", "new") == (b":", 1)
    assert client.command("PTTL", expired) == (b":", -1)
    wrong = key + b":wrong"
    assert client.command("SET", wrong, b"\x00") == OK
    assert client.command("HSETNX", wrong, b"", b"\xff") == wrong_type(server)
    assert client.command("GET", wrong) == (b"$", b"\x00")


def conditional_limits(address, client):
    fields = [part for index in range(511) for part in (str(index), b"")]
    assert client.command("HSETNX", "nx-limit", *fields) == (b":", 511)
    assert client.command("HSETNX", "nx-limit", *fields) == (b":", 0)
    with Client(address) as oversized:
        assert oversized.command("HSETNX", "nx-oversized", *fields, "overflow", "value") == (
            b"-", b"ERR Protocol error: invalid array length",
        )
    assert client.command("HLEN", "nx-oversized") == (b":", 0)
    assert client.command("HLEN", "nx-limit") == (b":", 511)


def parity():
    with ExitStack() as fixtures:
        addresses = {name: fixtures.enter_context(reference(name)) for name in ("redis", "kvrocks")}
        data = fixtures.enter_context(tempfile.TemporaryDirectory())
        deadlines = {}
        with daemon(data) as (writer, address):
            for server, endpoint in (("kvslate", address), *addresses.items()):
                with Client(endpoint) as client, Client(endpoint) as observer:
                    for protocol in (2, 3):
                        for connection in (client, observer):
                            assert connection.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
                        conditional(client, observer, server, protocol)
                        arithmetic(client, observer, server, protocol)
                        accessors(client, observer, server, protocol)
                        selection(client, observer, server, protocol)
                        deadline = expiry(client, observer, server, protocol)
                        if server == "kvslate":
                            deadlines[protocol] = deadline
                            field_expiry_forms(client, observer, protocol)
                        else:
                            field_expiry_reference(client, observer, server, protocol)
                            with Client(address) as actual:
                                assert actual.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
                                compare(actual, client, direct_vectors(server, protocol))
                    if server == "kvslate":
                        conditional_limits(address, client)
                        accessor_limits(address, client)
                        selection_limits(client)
                        expiry_limits(address, client)
                        field_expiry_limits(client, address)
                        field_expiry_relocation(client)
                print(f"hash parity: {server} wave 1 and field expiry probes in RESP2/3, pipeline and WATCH/EXEC passed")
            writer.kill()
            writer.wait()
        with daemon(data) as (_, address), Client(address) as client:
            for protocol in (2, 3):
                key = b"nx\x00\xff" + bytes([protocol])
                assert client.command("HGET", key, b"\xff") == (b"$", b"\x00\xff")
                assert client.command("HGET", key, "exec") == (b"$", b"saved")
                assert client.command("HGET", key, b"") == (b"$", b"")
                assert client.command("PTTL", key)[1] > 0
            for protocol in (2, 3):
                key = b"num\x00\xff" + bytes([protocol])
                assert client.command("HGET", key, b"") == (b"$", b"9223372036854775807")
                assert client.command("HGET", key, b"\x00\xff") == (b"$", b"0.30000000000000004")
                assert client.command("HGET", key, "failed") == (b"$", None)
                assert client.command("PTTL", key)[1] > 0
            for protocol in (2, 3):
                key = b"access\x00\xff" + bytes([protocol])
                assert client.command("HSTRLEN", key, b"") == (b":", 3)
                assert client.command("HGET", key, b"\x00a") == (b"$", b"shared")
                assert_members(client.command("HKEYS", key), [(b"$", f) for f in (b"", b"\x00a", b"\xff", b"empty", b"exec")])
                assert_members(client.command("HVALS", key), [(b"$", v) for v in (b"\x00\xff\x00", b"shared", b"shared", b"", b"persisted")])
                assert client.command("HGET", key, b"exec") == (b"$", b"persisted")
                assert client.command("PTTL", key)[1] > 0
            for protocol in (2, 3):
                key = b"select\x00\xff" + bytes([protocol])
                fields = {b"": b"", b"\x00": b"\x00\xff", b"\x00a": b"nul-a", b"a": b"A", b"ab": b"AB", b"\xff": b"F"}
                assert client.command("HRANGEBYLEX", key, "-", "+") == flat_pairs(sorted(fields.items()))
                assert_sample(client.command("HRANDFIELD", key, -9, "WITHVALUES"), fields, 9, False, True)
            for protocol, deadline in deadlines.items():
                key = expiry_key(protocol)
                assert client.command("PEXPIRETIME", key) == deadline
                assert client.command("HGET", key, b"") == (b"$", b"\x00\xff")
                assert client.command("HGET", key, b"\xff") == (b"$", b"kept")
                assert client.command("HGET", key, "exec") == (b"$", b"final")
                assert client.command("HGET", key, "fail") == (b"$", None)
                assert client.command("EXISTS", key + b":zero") == (b":", 0)
            assert client.command("HLEN", "ex-limit") == (b":", 510)
            assert client.command("HLEN", "ex-oversized") == (b":", 0)
            assert client.command("HLEN", "access-oversized") == (b":", 0)
            assert client.command("HLEN", "nx-limit") == (b":", 511)
            assert client.command("HLEN", "nx-oversized") == (b":", 0)
            assert client.command("SELECT", 1) == OK
            assert client.command("HPEXPIRETIME", b"copy\xff", "FIELDS", 1, b"\x00\xff") == integers(FIELD_TEST_DEADLINE)
            assert client.command("SELECT", 2) == OK
            assert client.command("HPEXPIRETIME", b"rename\x00\xff", "FIELDS", 1, b"\x00\xff") == integers(FIELD_TEST_DEADLINE)
    field_expiry_reopen()


def arithmetic(client, observer, server, protocol):
    key = b"num\x00\xff" + bytes([protocol])
    frac = b"\x00\xff"
    new_float = key + b":new"
    assert client.command("HINCRBYFLOAT", new_float, b"", "1.5") == (b"$", b"1.5")
    assert client.command("HGET", new_float, b"") == (b"$", b"1.5")
    max_i64, min_i64 = 2**63 - 1, -(2**63)
    frac_value = b"0.3" if server == "redis" else b"0.30000000000000004"
    assert client.command("HINCRBY", key, b"", max_i64 - 1) == (b":", max_i64 - 1)
    assert client.command("HINCRBYFLOAT", key, frac, "0.1") == (b"$", b"0.10000000000000001" if server != "redis" else b"0.1")
    assert client.command("PEXPIRE", key, 120_000) == (b":", 1)
    deadline = client.command("PEXPIRETIME", key)
    assert observer.command("WATCH", key) == OK
    overflow = (b"-", (KVROCKS_ERROR if server == "kvrocks" else b"ERR ") + b"increment or decrement would overflow")
    results = pipeline(observer, [
        ("MULTI",),
        ("HINCRBY", key, b"", 2),
        ("HINCRBY", key, b"", 1),
        ("HINCRBYFLOAT", key, frac, "2e-1"),
        ("EXEC",),
        ("HMGET", key, b"", frac),
        ("PEXPIRETIME", key),
    ])
    assert results == [
        OK, QUEUED, QUEUED, QUEUED, (b"*", [overflow, (b":", max_i64), (b"$", frac_value)]),
        (b"*", [(b"$", str(max_i64).encode()), (b"$", frac_value)]), deadline,
    ]
    assert client.command("HINCRBY", key, "min", min_i64) == (b":", min_i64)
    assert observer.command("WATCH", key) == OK
    assert client.command("HINCRBY", key, "min", -1) == overflow
    assert pipeline(observer, [("MULTI",), ("HGET", key, "min"), ("EXEC",)]) == [
        OK, QUEUED, (b"*", [(b"$", str(min_i64).encode())]),
    ]
    assert client.command("HINCRBY", key, "failed", max_i64 + 1) == (
        b"-", b"ERR value is not an integer or out of range",
    )
    invalid_float = (b"-", b"ERR value is not a valid float")
    assert client.command("HINCRBYFLOAT", key, "failed", b"1\x00") == invalid_float
    assert client.command("HGET", key, "failed") == null(protocol)

    for command, value, bad_stored in (
        ("HINCRBY", b"", b"ERR Invalid argument: not started as an integer" if server == "kvrocks" else b"ERR hash value is not an integer"),
        ("HINCRBYFLOAT", b"\x00\xff", b"ERR Invalid argument: value is not a number" if server == "kvrocks" else b"ERR hash value is not a float"),
    ):
        assert client.command("HSET", key, "bad", value)[0] == b":"
        assert client.command(command, key, "bad", 1) == (b"-", bad_stored)
        assert client.command("HGET", key, "bad") == (b"$", value)
        wrong = key + b":wrong"
        assert client.command("SET", wrong, b"\xff") == OK
        assert client.command(command, wrong, b"", 1) == wrong_type(server)

    assert client.command("HSET", key, "padded", "01") == (b":", 1)
    for spelling, number in (("01", 1), ("-0", 0)):
        result = client.command("HINCRBY", key, f"spelling:{spelling}", spelling)
        assert result == ((b"-", b"ERR value is not an integer or out of range") if server == "redis" else (b":", number))
    padded = client.command("HINCRBY", key, "padded", 2)
    assert padded == ((b"-", b"ERR hash value is not an integer") if server == "redis" else (b":", 3))
    for old, delta, redis_values, binary64 in (
        ("-0", "-0", (b"0",), b"-0"),
        # Redis uses 64-bit significands on amd64 and 113-bit ones on arm64.
        ("1", "1e20", (b"100000000000000000000", b"100000000000000000001"), b"1e+20"),
        ("1e-5", "0", (b"0.00001",), b"1.0000000000000001e-05"),
        ("1e-18", "0", (b"0",), b"1.0000000000000001e-18"),
    ):
        assert client.command("HSET", key, "float-edge", old)[0] == b":"
        result, stored = pipeline(client, [("HINCRBYFLOAT", key, "float-edge", delta), ("HGET", key, "float-edge")])
        expected = redis_values if server == "redis" else (binary64,)
        assert result[0] == b"$" and result[1] in expected and stored == result, (server, old, delta, result, stored)

    assert client.command("HSET", key, "float-edge", "1e308") == (b":", 0)
    result = client.command("HINCRBYFLOAT", key, "float-edge", "1e308")
    if server == "redis":
        assert result[0] == b"$" and result[1].isdigit()
        # Both Redis long-double formats can represent the result with a small rounding error.
        assert abs(int(result[1]) - 2 * 10**308) < 10**292, result
        assert client.command("HGET", key, "float-edge") == result
    else:
        prefix = KVROCKS_ERROR if server == "kvrocks" else b"ERR "
        assert result == (b"-", prefix + b"increment would produce NaN or Infinity")
        assert client.command("HGET", key, "float-edge") == (b"$", b"1e308")
    result = client.command("HINCRBYFLOAT", key, "failed", "+Inf")
    assert result == (b"-", {
        "redis": b"ERR value is NaN or Infinity",
        "kvrocks": KVROCKS_ERROR + b"increment would produce NaN or Infinity",
        "kvslate": b"ERR increment would produce NaN or Infinity",
    }[server])
    assert client.command("HGET", key, "failed") == null(protocol)

    results = pipeline(observer, [
        ("WATCH", key), ("MULTI",), ("HINCRBYFLOAT", key, "invalid-exec", "x"),
        ("HINCRBY", key, "valid-exec", 1), ("EXEC",), ("HGET", key, "valid-exec"),
    ])
    if server == "kvrocks":
        assert results == [OK, OK, invalid_float, QUEUED, (b"-", b"EXECABORT Transaction discarded"), null(protocol)]
    else:
        assert results == [OK, OK, QUEUED, QUEUED, (b"*", [invalid_float, (b":", 1)]), (b"$", b"1")]


def assert_members(reply, expected):
    assert reply[0] == b"*" and len(reply[1]) == len(expected)
    assert Counter(reply[1]) == Counter(expected)


def accessors(client, observer, server, protocol):
    key = b"access\x00\xff" + bytes([protocol])
    missing = key + b":missing"
    for cmd in ("HKEYS", "HVALS"):
        assert client.command(cmd, missing) == (b"*", [])
    assert client.command("HSTRLEN", missing, b"") == (b":", 0)

    assert client.command("HMSET", key, b"", b"", b"\x00a", b"shared", b"\xff", b"shared") == OK
    assert client.command("HSTRLEN", key, b"") == (b":", 0)
    assert client.command("HSTRLEN", key, "absent") == (b":", 0)
    assert client.command("PEXPIRE", key, 120_000) == (b":", 1)
    deadline = client.command("PEXPIRETIME", key)
    responses = pipeline(client, [
        ("HMSET", key, b"", b"overwritten", b"", b"\x00\xff\x00", "empty", b""),
        ("HKEYS", key), ("HVALS", key), ("HSTRLEN", key, b""), ("PEXPIRETIME", key),
    ])
    assert responses[0] == OK
    keys = [
        null(protocol) if server == "kvrocks" else (b"$", b""),
        (b"$", b"\x00a"), (b"$", b"\xff"), (b"$", b"empty"),
    ]
    vals = [(b"$", b"\x00\xff\x00"), (b"$", b"shared"), (b"$", b"shared"), (b"$", b"")]
    assert_members(responses[1], keys)
    assert_members(responses[2], vals)
    assert responses[3:] == [(b":", 3), deadline]
    assert client.command("HMSET", key, b"", b"bad", "dangling") == (
        b"-", b"ERR wrong number of arguments" if server == "kvrocks" else
        b"ERR wrong number of arguments for 'hmset' command",
    )
    assert client.command("HGET", key, b"") == (b"$", b"\x00\xff\x00")

    results = pipeline(observer, [
        ("WATCH", key), ("MULTI",), ("HKEYS", key), ("HVALS", key),
        ("HMSET", key, "exec", "persisted"), ("HSTRLEN", key, "exec"), ("EXEC",),
    ])
    assert results[:-1] == [OK, OK, QUEUED, QUEUED, QUEUED, QUEUED]
    assert results[-1][0] == b"*" and len(results[-1][1]) == 4
    read_keys, read_vals, write, length = results[-1][1]
    assert_members(read_keys, keys)
    assert_members(read_vals, vals)
    assert (write, length) == (OK, (b":", 9))
    assert client.command("PEXPIRETIME", key) == deadline

    wrong = key + b":wrong"
    assert client.command("SET", wrong, b"\x00") == OK
    for args in (("HKEYS",), ("HVALS",), ("HSTRLEN", b""), ("HMSET", b"", b"\xff")):
        assert client.command(args[0], wrong, *args[1:]) == wrong_type(server)
    assert client.command("GET", wrong) == (b"$", b"\x00")


LIMIT = (b"-", b"ERR Kvslate response exceeds its size limit")


def accessor_limits(address, client):
    key = "hash-enumeration-rows"
    for start in range(0, 4096, 511):
        fields = [part for index in range(start, min(start + 511, 4096)) for part in (str(index), b"")]
        assert client.command("HMSET", key, *fields) == OK
    for cmd in ("HKEYS", "HVALS"):
        tag, items = client.command(cmd, key)
        assert tag == b"*" and len(items) == 4096
    assert client.command("HMSET", key, "over", "value") == OK
    for cmd in ("HKEYS", "HVALS"):
        tag, items = client.command(cmd, key)
        assert tag == b"*" and len(items) == 4097
    assert client.command("HLEN", key) == (b":", 4097)
    assert client.command("HSTRLEN", key, "over") == (b":", 5)

    fields = [part for index in range(512) for part in (str(index), b"")]
    with Client(address) as oversized:
        assert oversized.command("HMSET", "access-oversized", *fields) == (
            b"-", b"ERR Protocol error: invalid array length",
        )
    assert client.command("HLEN", "access-oversized") == (b":", 0)

    large = b"x" * (710 * 1024)
    for suffix in (b"a", b"b", b"c"):
        assert client.command("HMSET", "access-wide-values", suffix, large) == OK
        assert client.command("HMSET", "access-wide-fields", large + suffix, b"v") == OK
    assert client.command("HVALS", "access-wide-values") == (b"*", [(b"$", large)] * 3)
    assert client.command("HKEYS", "access-wide-fields") == (
        b"*", [(b"$", large + suffix) for suffix in (b"a", b"b", b"c")]
    )
    assert client.command("HKEYS", "access-wide-values") == (b"*", [(b"$", v) for v in (b"a", b"b", b"c")])
    assert client.command("HVALS", "access-wide-fields") == (b"*", [(b"$", b"v")] * 3)
    assert client.command("HSTRLEN", "access-wide-values", "a") == (b":", len(large))


def flat_pairs(pairs):
    return (b"*", [(b"$", part) for pair in pairs for part in pair])


def assert_sample(reply, fields, size, unique, with_values=False, nested=False):
    tag, result = reply
    assert tag == b"*"
    if nested:
        pairs = []
        for pair_type, pair in result:
            assert pair_type == b"*" and len(pair) == 2
            pairs.append(pair)
    elif with_values:
        assert len(result) % 2 == 0
        pairs = list(zip(result[::2], result[1::2]))
    else:
        pairs = [(field, None) for field in result]
    assert len(pairs) == size
    seen = set()
    for (field_type, field), value in pairs:
        assert field_type == b"$" and field in fields
        if with_values:
            assert value == (b"$", fields[field])
        seen.add(field)
    if unique:
        assert len(seen) == size
    elif size > len(fields):
        assert len(seen) < size


def selection(client, observer, server, protocol):
    key = b"select\x00\xff" + bytes([protocol])
    missing, wrong = key + b":missing", key + b":wrong"
    fields = {b"": b"", b"\x00": b"\x00\xff", b"\x00a": b"nul-a", b"a": b"A", b"ab": b"AB", b"\xff": b"F"}
    ordered = sorted(fields.items())
    assert client.command("HMSET", key, *(v for pair in reversed(ordered) for v in pair)) == OK
    assert client.command("SET", wrong, "s") == OK

    bare = client.command("HRANDFIELD", key)
    assert bare[0] == b"$" and bare[1] in fields
    assert client.command("HRANDFIELD", missing) == null(protocol)
    assert client.command("HRANDFIELD", missing, 3, "WITHVALUES") == (b"*", [])
    assert client.command("HRANDFIELD", wrong, 0) == wrong_type(server)
    for count in (0, 1, 3, 20, -1, -9):
        assert_sample(client.command("HRANDFIELD", key, count), fields,
                      min(count, len(fields)) if count >= 0 else -count, count >= 0)
    nested = server == "redis" and protocol == 3
    for count, reply in zip((3, -9, 20), pipeline(client, [
        ("HRANDFIELD", key, 3, "withValues"),
        ("HRANDFIELD", key, -9, "WITHVALUES"),
        ("HRANDFIELD", key, 20, "WITHVALUES"),
    ])):
        assert_sample(reply, fields, min(count, len(fields)) if count > 0 else -count, count > 0, True, nested)
    for count in ("01", "-0"):
        result = client.command("HRANDFIELD", key, count)
        if server == "redis":
            assert result == (b"-", b"ERR value is not an integer or out of range")
        else:
            assert_sample(result, fields, int(count), True)
    for count in ("x", "+1", "9223372036854775808"):
        assert client.command("HRANDFIELD", key, count) == (b"-", b"ERR value is not an integer or out of range")
    assert client.command("HRANDFIELD", key, "1", "BAD") == (b"-", b"ERR syntax error")
    assert client.command("HRANDFIELD", key, "1", "WITHVALUES", "extra") == (b"-", b"ERR syntax error")
    if server == "redis":
        result = client.command("HRANGEBYLEX", key, "-", "+")
        assert result[0] == b"-" and result[1].startswith(b"ERR unknown command 'HRANGEBYLEX'")
    else:
        vectors = [
            (("-", "+"), ordered),
            (("[", b"[\x00"), ordered[:2]),
            (("(", "[a"), ordered[1:4]),
            ((b"(\x00", "(ab"), ordered[2:4]),
            (("[ab", "[a"), []),
            ((b"[\xff", "(a", "rEv"), ordered[4:][::-1]),
            (("+", "-", "REV"), ordered[::-1]),
            (("+", "-", "LIMIT", 1, 2, "REV"), ordered[::-1][1:3]),
            (("-", "+", "LIMIT", -1, 2), ordered[:2]),
            (("-", "+", "LIMIT", 1, -1), ordered[1:]),
            (("-", "+", "LIMIT", 0, 2, "LIMIT", 2, 4), ordered[2:]),
            (("-", "+", "LIMIT", 2**63 - 1, 1), []),
            (("-", "+", "LIMIT", 0, 2**32), ordered[:1] if server == "kvrocks" else ordered),
            (("-", "+", "LIMIT", 0, 0), []),
        ]
        assert pipeline(client, [("HRANGEBYLEX", key, *args) for args, _ in vectors]) == [
            flat_pairs(expected) for _, expected in vectors
        ]
        for args, error in (
            (("+", "-"), b"ERR min > max"),
            (("garbage", "+"), b"ERR the min is illegal"),
            (("-", "garbage"), b"ERR the max is illegal"),
            (("-", "+", "LIMIT", "bad", 1), b"ERR not started as an integer"),
            (("-", "+", "LIMIT", 0, 2**63), b"ERR out of range of integer type"),
            (("-", "+", "LIMIT", 0), b"ERR no more item to parse"),
            (("-", "+", "WITHVALUES"), b"ERR syntax error"),
        ):
            assert client.command("HRANGEBYLEX", key, *args) == (b"-", error)
        assert client.command("HRANGEBYLEX", missing, "-", "+") == (b"*", [])
        assert client.command("HRANGEBYLEX", wrong, "-", "+") == wrong_type(server)
        assert client.command("HRANGEBYLEX", wrong, "-", "+", "LIMIT", 0, 0) == (b"*", [])

    read = ("HSTRLEN", key, b"\x00") if server == "redis" else ("HRANGEBYLEX", key, "-", "+")
    results = pipeline(observer, [
        ("WATCH", key), ("MULTI",), ("HRANDFIELD", key, 2, "WITHVALUES"), read, ("EXEC",),
    ])
    assert results[:-1] == [OK, OK, QUEUED, QUEUED]
    assert results[-1][0] == b"*" and len(results[-1][1]) == 2
    sample, other = results[-1][1]
    assert_sample(sample, fields, 2, True, True, nested)
    assert other == ((b":", 2) if server == "redis" else flat_pairs(ordered))
    assert client.command("HLEN", key) == (b":", len(fields))


def selection_limits(client):
    assert client.command("HDEL", "hash-enumeration-rows", "over") == (b":", 1)
    tag, items = client.command("HRANGEBYLEX", "hash-enumeration-rows", "-", "+")
    assert tag == b"*" and len(items) == 8192
    one = client.command("HRANDFIELD", "hash-enumeration-rows")
    assert one[0] == b"$" and 0 <= int(one[1]) < 4096
    assert client.command("HMSET", "hash-enumeration-rows", "over", "value") == OK
    assert client.command("HRANGEBYLEX", "hash-enumeration-rows", "-", "+") == LIMIT
    assert client.command("HRANDFIELD", "hash-enumeration-rows")[0] == b"$"
    assert client.command("HLEN", "hash-enumeration-rows") == (b":", 4097)
    assert client.command("HRANGEBYLEX", "access-wide-values", "+", "-", "REV") == LIMIT
    tag, items = client.command("HRANDFIELD", "access-wide-values", 3, "WITHVALUES")
    assert tag == b"*" and sorted(items[::2]) == [(b"$", x) for x in (b"a", b"b", b"c")]
    assert items[1::2] == [(b"$", b"x" * (710 * 1024))] * 3
    assert client.command("HLEN", "access-wide-values") == (b":", 3)
    assert client.command("HMSET", "hash-one-sample", b"", b"\x00") == OK
    assert client.command("HRANDFIELD", "hash-one-sample", -4096) == (b"*", [(b"$", b"")] * 4096)
    assert client.command("HRANDFIELD", "hash-one-sample", -131073) == LIMIT
    assert client.command("HRANDFIELD", "hash-one-sample", -(2**63)) == LIMIT
    assert client.command("HLEN", "hash-one-sample") == (b":", 1)


def expiry_key(protocol):
    return b"expiry\x00\xff" + bytes([protocol])


def expiry(client, observer, server, protocol):
    key = expiry_key(protocol)
    wrong = key + b":wrong"
    assert client.command("SET", wrong, b"\x00") == OK
    if server == "redis":
        results = pipeline(client, [
            ("HSETEXPIRE", key, 60, b"", b"\x00\xff"),
            ("HSETEXPIRE", wrong, 60, "f", "v"),
            ("HGET", key, b""),
        ])
        for reply in results[:2]:
            assert reply[0] == b"-" and reply[1].startswith(b"ERR unknown command 'HSETEXPIRE'")
        assert results[2] == null(protocol)
        result = pipeline(observer, [
            ("WATCH", key), ("MULTI",), ("HSETEXPIRE", key, 60, "f", "v"), ("EXEC",),
        ])
        assert result[:2] == [OK, OK]
        assert result[2][0] == b"-" and result[2][1].startswith(b"ERR unknown command 'HSETEXPIRE'")
        assert result[3] == (b"-", b"EXECABORT Transaction discarded because of previous errors.")
        assert client.command("EXISTS", key) == (b":", 0)
        assert client.command("GET", wrong) == (b"$", b"\x00")
        return None

    assert client.command("HSETEXPIRE", wrong, 60, b"", b"\xff") == wrong_type(server)
    assert client.command("GET", wrong) == (b"$", b"\x00")
    assert client.command("HSETEXPIRE", key, "060", b"", b"first", b"", b"\x00\xff", b"\xff", b"kept") == OK
    ttl = client.command("PTTL", key)
    assert ttl[0] == b":" and 58_000 <= ttl[1] <= 60_000
    assert client.command("HGET", key, b"") == (b"$", b"\x00\xff")
    old_deadline = client.command("PEXPIRETIME", key)
    assert pipeline(client, [
        ("HSETEXPIRE", key, 120, b"", b"\x00\xff"), ("HGET", key, b"\xff"),
    ]) == [OK, (b"$", b"kept")]
    deadline = client.command("PEXPIRETIME", key)
    assert deadline[1] > old_deadline[1] + 59_000
    assert client.command("HSETEXPIRE", key, 60, "fail", "x", "dangling") == (
        b"-", b"ERR Invalid number of arguments: field-value pairs must be complete",
    )
    assert client.command("HSETEXPIRE", key, 2**64, "fail", "x") == (
        b"-", b"ERR out of range of integer type",
    )
    assert client.command("HSETEXPIRE", key, "+1", "fail", "x") == (
        b"-", b"ERR not started as an integer",
    )
    wrap_key = key + b":overflow"
    assert client.command("HSET", wrap_key, "old", "kept") == (b":", 1)
    wrap_reply = client.command("HSETEXPIRE", wrap_key, 18_446_744_073_709_612, "new", "v")
    if server == "kvrocks":
        assert wrap_reply == OK
        ttl = client.command("PTTL", wrap_key)
        assert ttl[0] == b":" and 58_000 <= ttl[1] <= 60_384
        assert client.command("HGET", wrap_key, "new") == (b"$", b"v")
    else:
        assert wrap_reply == (b"-", b"ERR invalid expire time in 'hsetexpire' command")
        assert client.command("PTTL", wrap_key) == (b":", -1)
        assert client.command("HGET", wrap_key, "new") == null(protocol)
    assert client.command("HGET", wrap_key, "old") == (b"$", b"kept")
    assert client.command("PEXPIRETIME", key) == deadline

    commands = [("WATCH", key), ("MULTI",), ("HSETEXPIRE", key, -1, "fail", "x"), ("EXEC",)]
    error = (b"-", b"ERR not started as an integer")
    if server == "kvrocks":
        assert pipeline(observer, commands) == [OK, OK, error, (b"-", b"EXECABORT Transaction discarded")]
    else:
        assert pipeline(observer, commands) == [OK, OK, QUEUED, (b"*", [error])]
    assert client.command("HGET", key, "fail") == null(protocol)

    assert observer.command("WATCH", key) == OK
    assert client.command("HSETEXPIRE", key, 180, b"", b"\x00\xff") == OK
    assert pipeline(observer, [("MULTI",), ("HSETEXPIRE", key, 20, "fail", "watch"), ("EXEC",)]) == [
        OK, QUEUED, (b"*", None) if server == "kvslate" and protocol == 2 else null(protocol),
    ]
    assert client.command("HGET", key, "fail") == null(protocol)
    assert pipeline(client, [
        ("WATCH", key), ("MULTI",), ("HSETEXPIRE", key, 180, "exec", "final"),
        ("HGET", key, "exec"), ("EXEC",),
    ]) == [OK, OK, QUEUED, QUEUED, (b"*", [OK, (b"$", b"final")])]
    deadline = client.command("PEXPIRETIME", key)

    zero_key = key + b":zero"
    assert client.command("HSET", zero_key, "old", "will-expire") == (b":", 1)
    assert client.command("HSETEXPIRE", zero_key, 0, "new", "will-expire") == OK
    time.sleep(0.025)
    assert client.command("PTTL", zero_key) == (b":", -2)
    assert client.command("HGET", zero_key, "old") == null(protocol)
    assert client.command("HGET", zero_key, "new") == null(protocol)
    return deadline


def expiry_limits(address, client):
    near_max = (2**63 - 1 - (time.time_ns() // 1_000_000 + 60_000)) // 1000
    assert client.command("HSETEXPIRE", "ex-deadline-limit", near_max, "f", "before") == OK
    deadline = client.command("PEXPIRETIME", "ex-deadline-limit")
    assert deadline[0] == b":" and deadline[1] >= 2**63 - 62_000
    assert client.command("HSETEXPIRE", "ex-deadline-limit", near_max + 120, "f", "bad", "other", "bad") == (
        b"-", b"ERR invalid expire time in 'hsetexpire' command",
    )
    assert client.command("PEXPIRETIME", "ex-deadline-limit") == deadline
    assert client.command("HLEN", "ex-deadline-limit") == (b":", 1)
    assert client.command("HGET", "ex-deadline-limit", "f") == (b"$", b"before")
    fields = [part for index in range(510) for part in (str(index), b"")]
    assert client.command("HSETEXPIRE", "ex-limit", 180, *fields) == OK
    with Client(address) as oversized:
        assert oversized.command("HSETEXPIRE", "ex-oversized", 180, *fields, "overflow", "value") == (
            b"-", b"ERR Protocol error: invalid array length",
        )
    assert client.command("HLEN", "ex-oversized") == (b":", 0)



def direct_vectors(server, protocol):
    key = b"hash-shared:" + server.encode() + bytes([protocol])
    vectors = [
        ("HSETNX", key, b"field", "5"),
        ("HINCRBY", key, b"field", 2),
        ("HINCRBYFLOAT", key, b"float", "1.25"),
        ("HKEYS", key, {"unordered": b"*"}),
        ("HVALS", key, {"unordered": b"*"}),
        ("HMSET", key, b"field", b"tail\0", b"more", b""),
        ("HSTRLEN", key, b"field"),
    ]
    vectors.append(("HRANDFIELD", key, 0))
    if server == "kvrocks":
        vectors.append(("HRANGEBYLEX", key, "-", "+", "LIMIT", 1, 1))
        vectors.extend([
            ("HSETEXPIRE", key, 60, b"\xff", b"expires"),
            ("HGET", key, b"\xff"),
            ("PTTL", key, {"window": (58_000, 60_000)}),
        ])
    return vectors


FIELD_TEST_DEADLINE = (int(time.time()) + 3600) * 1000 + 234


FIELD_EXPIRY_FORMS = (
    ("HEXPIRE", 300), ("HPEXPIRE", 300_000),
    ("HEXPIREAT", FIELD_TEST_DEADLINE // 1000), ("HPEXPIREAT", FIELD_TEST_DEADLINE),
    ("HTTL",), ("HPTTL",), ("HEXPIRETIME",), ("HPEXPIRETIME",), ("HPERSIST",),
)


def integers(*items):
    return b"*", [(b":", item) for item in items]


def field_expiry_reference(client, observer, server, protocol):
    key = b"field-reference\x00\xff" + bytes([protocol])
    commands = [(form[0], key, *form[1:], "FIELDS", 1, b"\x00\xff") for form in FIELD_EXPIRY_FORMS]
    assert client.command("HSET", key, b"\x00\xff", b"\xff") == (b":", 1)
    quote = b"'" if server == "redis" else b"`"
    for (name, *_), reply in zip(commands, pipeline(client, commands), strict=True):
        prefix = b"ERR unknown command " + quote + name.encode() + quote
        assert reply[0] == b"-" and reply[1].startswith(prefix), (server, name, reply)
        assert client.command("COMMAND", "INFO", name) == (b"*", [(b"$", None) if server == "kvrocks" else null(protocol)])
    assert observer.command("WATCH", key) == OK
    replies = pipeline(observer, [("MULTI",), *commands, ("EXEC",)])
    assert replies[0] == OK and all(tag == b"-" for tag, _ in replies[1:])
    assert replies[-1][1].startswith(b"EXECABORT")
    assert client.command("HGET", key, b"\x00\xff") == (b"$", b"\xff")


def field_expiry_forms(client, observer, protocol):
    key = b"field-forms\x00\xff" + bytes([protocol])
    wrong = key + b":wrong"
    forever = FIELD_TEST_DEADLINE
    field, persistent = b"\x00\xff", b""
    assert client.command("SET", wrong, "string") == OK
    for form in FIELD_EXPIRY_FORMS:
        name, *args = form
        assert client.command(name, key, *args, "FIELDS", 2, field, persistent) == integers(-2, -2)
        assert client.command(name, wrong, *args, "FIELDS", 1, field) == wrong_type("kvslate")
        metadata = client.command("COMMAND", "INFO", name)[1][0][1]
        assert metadata[1] == (b":", -6 if args else -5) and metadata[3:6] == [(b":", 1)] * 3
        assert client.command("COMMAND", "GETKEYS", name, key, *args, "FIELDS", 1, field) == (b"*", [(b"$", key)])
    assert client.command("HSET", key, field, b"\xff\x00", persistent, b"persistent") == (b":", 2)
    assert client.command("HTTL", key, "FIELDS", 3, field, persistent, b"absent") == integers(-1, -1, -2)

    assert pipeline(client, [
        ("HEXPIREAT", key, forever // 1000, "NX", "FIELDS", 2, field, field),
        ("HPEXPIREAT", key, forever, "GT", "FIELDS", 2, field, persistent),
        ("HPEXPIREAT", key, forever, "LT", "FIELDS", 2, field, persistent),
        ("HPEXPIRETIME", key, "FIELDS", 2, field, persistent),
        ("HEXPIRETIME", key, "FIELDS", 2, persistent, b"absent"),
        ("HPERSIST", key, "FIELDS", 3, persistent, persistent, b"absent"),
    ]) == [integers(1, 0), integers(1, 0), integers(0, 1), integers(forever, forever),
           integers((forever + 999) // 1000, -2), integers(1, -1, -2)]
    assert client.command("HPEXPIRE", key, 20_000, "XX", "FIELDS", 2, field, persistent) == integers(1, 0)
    assert 18_000 <= client.command("HPTTL", key, "FIELDS", 1, field)[1][0][1] <= 20_000
    assert client.command("HEXPIRE", key, 40, "FIELDS", 1, field) == integers(1)
    assert 38 <= client.command("HTTL", key, "FIELDS", 1, field)[1][0][1] <= 40

    assert client.command("WATCH", key) == OK
    assert observer.command("HPEXPIRE", key, 1, "NX", "FIELDS", 1, field) == integers(0)
    assert pipeline(client, [("MULTI",), ("HPEXPIRETIME", key, "FIELDS", 1, field), ("EXEC",)])[-1][0] == b"*"
    assert client.command("WATCH", key) == OK
    assert observer.command("HPERSIST", key, "FIELDS", 1, field) == integers(1)
    assert pipeline(client, [("MULTI",), ("HDEL", key, field), ("EXEC",)]) == [
        OK, QUEUED, (b"*", None) if protocol == 2 else (b"_", None),
    ]
    assert pipeline(client, [
        ("WATCH", key), ("MULTI",), ("HPEXPIREAT", key, forever, "FIELDS", 1, field),
        ("HPEXPIRETIME", key, "FIELDS", 1, field), ("HPERSIST", key, "FIELDS", 1, field),
        ("HEXPIRE", key, 0, "FIELDS", 2, field, field), ("HLEN", key), ("EXEC",),
    ]) == [OK, OK, *([QUEUED] * 5), (b"*", [
        integers(1), integers(forever), integers(1), integers(2, -2), (b":", 1),
    ])]

    assert client.command("HSET", key, field, 3, "replace", "old") == (b":", 2)
    assert client.command("HPEXPIREAT", key, forever, "FIELDS", 3, field, persistent, "replace") == integers(1, 1, 1)
    assert client.command("HINCRBY", key, field, 1) == (b":", 4)
    assert client.command("HSETEXPIRE", key, 120, "replace", "new") == OK
    assert client.command("HPEXPIRETIME", key, "FIELDS", 3, field, persistent, "replace") == integers(forever, forever, -1)
    assert 118_000 <= client.command("PTTL", key)[1] <= 120_000
    assert client.command("PERSIST", key) == (b":", 1)
    for args in (
        (-1, "FIELDS", 1, field), (2**63 - 1, "FIELDS", 1, field),
        (forever, "NX", "XX", "FIELDS", 1, field),
        (forever, "FIELDS", 0, field), (forever, "FIELDS", 3, field, persistent),
    ):
        assert client.command("HPEXPIREAT", key, *args)[0] == b"-"
        assert client.command("HPEXPIRETIME", key, "FIELDS", 3, field, persistent, "replace") == integers(forever, forever, -1)
    watch_key = key + b":natural-watch"
    assert client.command("HSET", watch_key, "gone", "old", "keep", "live") == (b":", 2)
    until = time.time_ns() // 1_000_000 + 700
    assert client.command("HPEXPIREAT", watch_key, until, "FIELDS", 1, "gone") == integers(1)
    assert client.command("WATCH", watch_key) == OK
    time.sleep(max(0, (until - time.time_ns() // 1_000_000) / 1000) + 0.015)
    assert pipeline(client, [("MULTI",), ("HGET", watch_key, "keep"), ("EXEC",)]) == [
        OK, QUEUED, (b"*", None) if protocol == 2 else (b"_", None),
    ]
    assert client.command("HLEN", watch_key) == (b":", 1)


def field_expiry_limits(client, address):
    key, at = "field-expiry-bound", FIELD_TEST_DEADLINE
    fields = [str(i) for i in range(4097)]
    for i in range(0, len(fields), 500):
        batch = fields[i:i + 500]
        assert client.command("HSET", key, *(p for f in batch for p in (f, "v"))) == (b":", len(batch))
    for i in range(0, 4095, 1019):
        batch = fields[i:min(i + 1019, 4095)]
        assert client.command("HPEXPIREAT", key, at, "FIELDS", len(batch), *batch) == integers(*([1] * len(batch)))
    limit = (b"-", b"ERR Kvslate hash field expiry exceeds its work limit")
    assert client.command("HPEXPIREAT", key, at, "FIELDS", 2, *fields[-2:]) == limit
    assert client.command("HPEXPIRETIME", key, "FIELDS", 3, *fields[-3:]) == integers(at, -1, -1)
    assert client.command("HPEXPIREAT", key, at, "FIELDS", 1, fields[-2]) == integers(1)
    with Client(address) as oversized:
        assert oversized.command("HPEXPIREAT", key, at + 1, "FIELDS", 1020, *fields[:1020]) == (
            b"-", b"ERR Protocol error: invalid array length",
        )
    assert client.command("HPEXPIRETIME", key, "FIELDS", 1, fields[0]) == integers(at)

    key = "field-expiry-timestamps"
    assert client.command("HSET", key, *(p for f in fields[:510] for p in (f, "v"))) == (b":", 510)
    assert client.command("HSET", key, *(p for f in fields[510:514] for p in (f, "v"))) == (b":", 4)
    assert pipeline(client, [
        ("HPEXPIREAT", key, at + i, "FIELDS", 1, field)
        for i, field in enumerate(fields[:512])
    ]) == [integers(1)] * 512
    assert client.command("HPEXPIREAT", key, at + 512, "FIELDS", 2, *fields[512:514]) == limit
    assert client.command("HPEXPIRETIME", key, "FIELDS", 3, *fields[511:514]) == integers(at + 511, -1, -1)

    large_key = b"\x00" * 90_000
    assert client.command("HSET", large_key, "a", "v", "b", "v", "c", "v", "d", "v") == (b":", 4)
    assert client.command("HPEXPIREAT", large_key, at, "FIELDS", 4, "a", "b", "c", "d") == limit
    assert client.command("HPEXPIRETIME", large_key, "FIELDS", 4, "a", "b", "c", "d") == integers(-1, -1, -1, -1)


def field_expiry_relocation(client):
    source, copy, rename = b"relocate\x00", b"copy\xff", b"rename\x00\xff"
    field, deadline = b"\x00\xff", FIELD_TEST_DEADLINE
    assert client.command("HSET", source, field, b"value\xff", b"", b"live") == (b":", 2)
    assert client.command("PEXPIREAT", source, deadline + 60_000) == (b":", 1)
    assert client.command("HPEXPIREAT", source, deadline, "FIELDS", 1, field) == integers(1)
    assert client.command("COPY", source, copy) == (b":", 1)
    assert client.command("RENAME", source, rename) == OK
    assert client.command("HPEXPIRETIME", source, "FIELDS", 1, field) == integers(-2)
    for key in (copy, rename):
        assert client.command("HGET", key, field) == (b"$", b"value\xff")
        assert client.command("HPEXPIRETIME", key, "FIELDS", 2, field, b"") == integers(deadline, -1)
        assert client.command("PEXPIRETIME", key) == (b":", deadline + 60_000)
        assert client.command("DUMP", key) == (b"-", b"ERR Kvslate DUMP cannot encode live hash field deadlines")
    assert client.command("COPY", rename, copy, "DB", 1) == (b":", 1)
    assert client.command("HPERSIST", copy, "FIELDS", 1, field) == integers(1)
    assert client.command("DUMP", copy)[0] == b"$"
    assert client.command("MOVE", rename, 2) == (b":", 1)
    assert client.command("HPEXPIRETIME", rename, "FIELDS", 1, field) == integers(-2)
    for database, key in ((1, copy), (2, rename)):
        assert client.command("SELECT", database) == OK
        assert client.command("HGET", key, field) == (b"$", b"value\xff")
        assert client.command("HPEXPIRETIME", key, "FIELDS", 1, field) == integers(deadline)
        assert client.command("PEXPIRETIME", key) == (b":", deadline + 60_000)
        field_expiry_restore_rejection(client, key, field, deadline)
    assert client.command("SELECT", 0) == OK


def field_expiry_restore_rejection(client, key, field, deadline):
    # Redis 7.4.2 DUMP replies for listpack and hashtable encodings with one timed field.
    for dump in (
        "19d2244aa9d1010000181800000003008200ff03817602f4d2244aa9d101000009ff0c00606e48681d29c6f4",
        "18d2244aa9d101000001010200ff01760c0017bf6538c067e3b1",
    ):
        payload = bytes.fromhex(dump)
        rejected = (b"-", b"ERR Kvslate RESTORE cannot decode hash field deadlines")
        assert client.command("RESTORE", key, 0, payload, "REPLACE") == rejected
        assert client.command("RESTORE", key + b":missing", 0, payload) == rejected
        assert client.command("EXISTS", key + b":missing") == (b":", 0)
        assert client.command("HPEXPIRETIME", key, "FIELDS", 1, field) == integers(deadline)
        assert client.command("HGET", key, field) == (b"$", b"value\xff")


def field_expiry_reopen():
    # Expire the fields while the writer is dead so the maintenance loop
    # cannot have deleted them before the crash.
    import os
    import subprocess
    from .runner import DEFAULT_BINARY

    operator = "field-expiry-fixture-operator"
    source_settings = {"KVSLATE_OPERATOR_PASSWORD": operator}
    importer_env = {**os.environ, "KVSLATE_MIGRATE_SOURCE_OPERATOR_PASSWORD": operator}
    with tempfile.TemporaryDirectory() as source, tempfile.TemporaryDirectory() as dest:
        with daemon(source, **source_settings) as (writer, address), daemon(dest) as (_, destination):
            def migrate(mode):
                return subprocess.run(
                    [DEFAULT_BINARY.with_name("kvslate-migrate"), mode, "%s:%d" % address, "%s:%d" % destination],
                    capture_output=True, text=True, timeout=30, env=importer_env,
                )

            with Client(address) as client, Client(destination) as target:
                key, alone, stable = b"mixed\x00\xff", b"last\x00\xff", b"durable\x00\xff"
                assert client.command("HSET", key, b"\xff", "gone", b"", "live") == (b":", 2)
                assert client.command("HSET", alone, "a", "gone") == (b":", 1)
                assert client.command("HSET", stable, "a", "live") == (b":", 1)
                assert client.command("HPEXPIREAT", stable, FIELD_TEST_DEADLINE, "FIELDS", 1, "a") == integers(1)
                copied = migrate("copy")
                assert copied.returncode == 0, copied
                assert target.command("HPEXPIRETIME", stable, "FIELDS", 1, "a") == integers(FIELD_TEST_DEADLINE)
                assert target.command("DEL", key, alone, stable) == (b":", 3)
                deadline = time.time_ns() // 1_000_000 + 1500
                for name, field in ((key, b"\xff"), (alone, "a")):
                    assert client.command("HPEXPIREAT", name, deadline, "FIELDS", 1, field) == integers(1)
                assert client.command("HLEN", key) == (b":", 2)
                writer.kill()
                assert writer.wait(timeout=20) == -9
            time.sleep(max(0, (deadline - time.time_ns() // 1_000_000) / 1000) + 0.015)

        with daemon(source, **source_settings) as (_, address), daemon(dest) as (target_writer, destination):
            with Client(address) as client:
                assert client.command("EXISTS", alone) == (b":", 0)
                assert client.command("TYPE", alone) == (b"+", b"none")
                assert client.command("GET", alone) == (b"$", None)
                assert client.command("TTL", alone) == (b":", -2)
                assert client.command("PEXPIRETIME", alone) == (b":", -2)
                assert client.command("EXPIRE", alone, 120) == (b":", 0)
                assert client.command("UNLINK", alone) == (b":", 0)
                assert client.command("DEL", alone) == (b":", 0)
                assert client.command("OBJECT", "ENCODING", alone) == (b"$", None)
                assert client.command("MEMORY", "USAGE", alone) == (b"$", None)
                scan = client.command("SCAN", 0, "TYPE", "hash")
                assert scan == (b"*", [(b"$", b"0"), (b"*", [(b"$", stable), (b"$", key)])]), scan
                assert client.command("HGET", key, b"\xff") == (b"$", None)
                assert client.command("HLEN", key) == (b":", 1)
                assert client.command("HGETALL", key) == flat_pairs([(b"", b"live")])
                assert client.command("HSCAN", key, 0) == (b"*", [(b"$", b"0"), flat_pairs([(b"", b"live")])])
                assert client.command("HRANDFIELD", key) == (b"$", b"")
                payload = client.command("DUMP", key)
                assert payload[0] == b"$" and isinstance(payload[1], bytes), payload
                assert client.command("RESTORE", "restored-mixed", 0, payload[1]) == OK
                assert client.command("HGETALL", "restored-mixed") == flat_pairs([(b"", b"live")])
                assert client.command("HPEXPIRETIME", stable, "FIELDS", 1, "a") == integers(FIELD_TEST_DEADLINE)
            copied = migrate("copy")
            assert copied.returncode == 0, copied
            with Client(destination) as target:
                assert target.command("HGETALL", key) == flat_pairs([(b"", b"live")])
                assert target.command("TYPE", alone) == (b"+", b"none")
            verified = migrate("verify")
            assert verified.returncode == 0, verified
            target_writer.kill()
            assert target_writer.wait(timeout=20) == -9
        with daemon(source, **source_settings) as (_, address), daemon(dest) as (_, destination):
            verified = migrate("verify")
            assert verified.returncode == 0, verified
            with Client(address) as client:
                assert client.command("HSETNX", key, b"\xff", "recreated") == (b":", 1)
                assert client.command("HPEXPIRETIME", key, "FIELDS", 1, b"\xff") == integers(-1)
    print("hash field expiry: acknowledged deadlines, expiry during SIGKILL, and migration verified")


def field_expiry_format(baseline):
    import subprocess
    from .runner import DEFAULT_BINARY, admin, fixture_env

    with tempfile.TemporaryDirectory() as data, tempfile.TemporaryDirectory() as rollback:
        with daemon(data, binary=baseline) as (_, address), Client(address) as old:
            assert old.command("HSET", b"legacy\x00", b"\xff", b"before") == (b":", 1)
            assert old.command("SADD", "legacy-set", "member") == (b":", 1)
        checkpoint = admin(data, {}, "checkpoint")
        with daemon(data) as (writer, address), Client(address) as current:
            assert current.command("HPEXPIRETIME", b"legacy\x00", "FIELDS", 1, b"\xff") == integers(-1)
            assert current.command("HPEXPIREAT", b"legacy\x00", FIELD_TEST_DEADLINE, "FIELDS", 1, b"\xff") == integers(1)
            assert current.command("SADD", "after-upgrade", "member") == (b":", 1)
            writer.kill()
            assert writer.wait(timeout=20) == -9
        rejected = subprocess.run([baseline], env=fixture_env(data, {}), capture_output=True, timeout=20)
        assert rejected.returncode != 0 and b"Error: Format" in rejected.stderr and b"READY" not in rejected.stdout, rejected
        with daemon(data) as (_, address), Client(address) as current:
            assert current.command("HPEXPIRETIME", b"legacy\x00", "FIELDS", 1, b"\xff") == integers(FIELD_TEST_DEADLINE)
            assert current.command("SISMEMBER", "after-upgrade", "member") == (b":", 1)
        assert admin(data, {}, "restore", checkpoint, "kvslate", "--local-dir", rollback, binary=DEFAULT_BINARY).startswith("restored ")
        with daemon(rollback, binary=baseline) as (_, address), Client(address) as old:
            assert old.command("HGET", b"legacy\x00", b"\xff") == (b"$", b"before")
            assert old.command("SISMEMBER", "legacy-set", "member") == (b":", 1)
            assert old.command("EXISTS", "after-upgrade") == (b":", 0)
    print("hash field expiry format: 2-to-12 upgrade, old-binary rejection, checkpoint rollback passed")

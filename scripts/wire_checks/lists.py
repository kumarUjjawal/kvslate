import select
import sys
import tempfile
from contextlib import ExitStack

from .runner import Client, compare, daemon, frame, reference
from .waiters import OK, QUEUED, null, parked, wrong_type


VECTORS = [
    ('LPOP', 'l', 2),
    ('LPUSH', 'l', 'a', 'b', ''),
    ('RPUSH', 'l', 'c', b'\x00'),
    ('LLEN', 'l'),
    ('LRANGE', 'l', 0, -1),
    ('LRANGE', 'l', -9, -2),
    ('LRANGE', 'l', -3, -8),
    ('LRANGE', 'l', 1, 99),
    ('RPOP', 'l', 2),
    ('LPOP', 'l', 0),
    ('LPOP', 'l', -1),
    ('LPOP', 'l'),
    ('RPOP', 'l', 10),
    ('TYPE', 'l'),
    ('LTRIM', 'l', 0, -1),
    ('LREM', 'l', 0, 'missing'),
    ('RPUSH', 'l', b'\xff', 'a', b'\xff', 'b', b'\xff', 'c'),
    ('LREM', 'l', -1, b'\xff'),
    ('LRANGE', 'l', 0, -1),
    ('LREM', 'l', 1, b'\xff'),
    ('LRANGE', 'l', 0, -1),
    ('PEXPIREAT', 'l', 4000000000000),
    ('LTRIM', 'l', 1, -2),
    ('PEXPIRETIME', 'l'),
    ('LRANGE', 'l', 0, -1),
    ('LREM', 'l', 0, b'\xff'),
    ('LRANGE', 'l', 0, -1),
    ('LTRIM', 'l', 2, 1),
    ('TYPE', 'l'),
    ('RPUSH', 'l', 'last', 'last'),
    ('LREM', 'l', 0, 'last'),
    ('TYPE', 'l'),
]

RESP3 = [
    ("RPUSH", "l", "durable", b"\x00"),
    ("LRANGE", "l", 0, -1),
]


def bounded(actual):
    for offset in range(0, 4100, 1000):
        keys = [f"bound:{i}" for i in range(offset, min(offset + 1000, 4100))]
        assert actual.command("RPUSH", "bounded-list", *keys) == (b":", offset + len(keys))

    assert actual.command("MULTI") == (b"+", b"OK")
    assert actual.command("LREM", "bounded-list", 0, "bound:0") == (b"+", b"QUEUED")
    assert actual.command("LTRIM", "bounded-list", 0, 0) == (b"+", b"QUEUED")
    assert actual.command("EXEC") == (b"*", [WORK_LIMIT, WORK_LIMIT])
    assert actual.command("LLEN", "bounded-list") == (b":", 4100)
    assert actual.command("LRANGE", "bounded-list", 0, 0) == (b"*", [(b"$", b"bound:0")])


def reopened(client):
    assert client.command("LRANGE", "l", 0, -1) == (b"*", [(b"$", b"durable"), (b"$", b"\x00")])


WRONG_TYPE = b"WRONGTYPE Operation against a key holding the wrong kind of value"
INVALID_INT = b"ERR value is not an integer or out of range"
WORK_LIMIT = (b"-", b"ERR Kvslate list operation exceeds its work limit")
DEADLINE = 4000000000000


def array(*items):
    return b"*", list(items)


def bulk(value):
    return b"$", value.encode() if isinstance(value, str) else value


def differences(actual, ref, vectors, server, protocol):
    for args, want, kvrocks in vectors:
        assert actual.command(*args) == want, (args, want)
        expected = kvrocks if server == "kvrocks" else want
        result = ref.command(*args)
        assert result == expected, (server, protocol, args, result, expected)


def pipeline(client, commands):
    client.sock.sendall(b"".join(frame(*command) for command in commands))
    return [client.reply() for _ in commands]


def watched(client, peer, protocol, key, commands, effect, server=None):
    ok = (b"+", b"OK")
    assert client.command("WATCH", key) == ok
    assert client.command("MULTI") == ok
    assert client.command("TYPE", key) == (b"+", b"QUEUED")
    assert pipeline(peer, commands) == effect
    null = (b"_", None) if protocol == 3 else (b"$" if server == "kvrocks" else b"*", None)
    result = client.command("EXEC")
    assert result == null, (commands, result, null)


def editing(actual, ref, server, protocol, prefix):
    key = prefix + b":\x00list\xff"
    wrong, missing, out = (prefix + suffix for suffix in (b":wrong", b":missing", b":out"))
    null = (b"_", None) if protocol == 3 else (b"$", None)
    compare(actual, ref, [
        ("RPUSH", key, b"\x00", b"\xff", b"\xff", "", "last"),
        ("PEXPIREAT", key, DEADLINE),
        ("SET", wrong, "wrong"),
        ("LINDEX", key, 0),
        ("LINDEX", key, -5),
        ("LINDEX", key, -1),
        ("LINDEX", key, 5),
        ("LINDEX", key, -6),
        ("LINDEX", missing, 0),
        ("LSET", missing, "01", "no-op"),
        ("LSET", key, -1, b"new\x00"),
        ("LINSERT", missing, "BEFORE", "a", "b"),
        ("LINSERT", key, "before", b"\xff", b"x\xff"),
        ("LINSERT", key, "After", b"\xff", b"y\x00"),
        ("LINSERT", key, "AFTER", "absent", b"z"),
        ("LINSERT", key, "NEAR", b"\xff", b"z"),
        ("LPOS", key, b"\xff"),
        ("LPOS", key, b"\xff", "RANK", 2),
        ("LPOS", key, b"\xff", "RANK", -2),
        ("LPOS", key, b"\xff", "MAXLEN", 1),
        ("LPOS", key, b"\xff", "RANK", 0),
        ("LPOS", key, b"\xff", "COUNT", -1),
        ("LPOS", key, b"\xff", "MAXLEN", -1),
        ("LPOS", missing, "absent"),
        ("LPOS", missing, "absent", "COUNT", 0),
        ("LPOS", key, "absent", "COUNT", 0),
        ("LPUSHX", missing, b"\xff", ""),
        ("RPUSHX", missing, b"\x00", ""),
        ("LPUSHX", key, b"left\xff", ""),
        ("RPUSHX", key, b"right\x00", ""),
        ("LRANGE", key, 0, -1),
        ("PEXPIRETIME", key),
        ("TYPE", missing),
        ("RPUSH", out, "kept"),
    ])
    error_cases = [
        ("LINDEX", wrong, 0),
        ("LSET", wrong, 0, "x"),
        ("LINSERT", wrong, "BEFORE", "a", "a"),
        ("LPOS", wrong, "a"),
        ("LPUSHX", wrong, "a"),
        ("RPUSHX", wrong, "a"),
    ]
    differences(actual, ref, [
        (args, (b"-", WRONG_TYPE), (b"-", b"ERR Invalid argument: " + WRONG_TYPE))
        for args in error_cases
    ], server, protocol)
    result = array((b":", 6), (b":", 4))
    kv_result = array(bulk(b"6"), bulk(b"4"))
    rank_range = b"ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807"
    differences(actual, ref, [
        (("LINDEX", key, "01"), (b"-", INVALID_INT), bulk(b"left\xff")),
        (("LINDEX", key, -(2**63)), null, (b"-", INVALID_INT)),
        (("LSET", key, 999, "no"), (b"-", b"ERR index out of range"),
         (b"-", b"ERR Invalid argument: index out of range")),
        (("LPOS", key, b"\xff", "RANK", -1, "COUNT", 0, "MAXLEN", 7), result, kv_result),
        (("LPOS", key, b"\xff", "RANK", -(2**63)), (b"-", rank_range), (b"-", b"ERR rank would overflow")),
        (("LPOS", key, b"\xff", "RANK", "bad"), (b"-", INVALID_INT), (b"-", b"ERR not started as an integer")),
        (("LPOS", key, b"\xff", "COUNT"), (b"-", b"ERR syntax error"), (b"-", b"ERR no more item to parse")),
    ], server, protocol)
    assert actual.command("LSET", out, 2**32, "wrapped") == (b"-", b"ERR index out of range")
    if server == "redis":
        assert ref.command("LSET", out, 2**32, "wrapped") == (b"+", b"OK")
        assert ref.command("LINDEX", out, 0) == bulk(b"wrapped")
    else:
        assert ref.command("LSET", out, 2**32, "wrapped") == (b"-", INVALID_INT)
        assert ref.command("LINDEX", out, 0) == bulk(b"kept")
    assert actual.command("LINDEX", out, 0) == bulk(b"kept")


def editing_contexts(client, peer, protocol, prefix, server=None):
    key = prefix + b":contexts"
    assert client.command("RPUSH", key, b"a\x00", "b") == (b":", 2)
    commands = [
        ("LINDEX", key, -2),
        ("LSET", key, -1, b"c\xff"),
        ("LINSERT", key, "BEFORE", b"c\xff", "b"),
        ("LPOS", key, b"c\xff"),
        ("LPUSHX", key, "head"),
        ("RPUSHX", key, "tail"),
    ]
    replies = [bulk(b"a\x00"), (b"+", b"OK"), (b":", 3), (b":", 2), (b":", 4), (b":", 5)]
    assert pipeline(client, commands) == replies
    assert client.command("LTRIM", key, 1, 1) == (b"+", b"OK")
    assert client.command("RPUSH", key, "b") == (b":", 2)
    queue = [("WATCH", key), ("MULTI",), *commands, ("EXEC",)]
    assert pipeline(client, queue) == [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")] * 6 + [array(*replies)]
    for command, reply in [
        (("LSET", key, -1, "changed"), (b"+", b"OK")),
        (("LINSERT", key, "AFTER", "changed", "pivot"), (b":", 6)),
        (("LPUSHX", key, "left"), (b":", 7)),
        (("RPUSHX", key, "right"), (b":", 8)),
    ]:
        watched(client, peer, protocol, key, [command], [reply], server)
    assert client.command("PEXPIREAT", key, DEADLINE) == (b":", 1)


def editing_limits(client):
    key = "bounded-edit"
    for offset in range(0, 4097, 1000):
        end = min(offset + 1000, 4097)
        assert client.command("RPUSH", key, *range(offset, end)) == (b":", end)
    assert client.command("LPOS", key, 4095, "MAXLEN", 4096) == (b":", 4095)
    assert client.command("LPOS", key, 4096, "COUNT", 1) == array((b":", 4096))
    assert client.command("LPOS", key, 4096, "MAXLEN", 4096) == (b"$", None)
    assert client.command("LINSERT", key, "AFTER", 4096, "overflow") == WORK_LIMIT
    assert client.command("LINSERT", key, "BEFORE", 4095, "overflow") == WORK_LIMIT
    assert pipeline(client, [
        ("WATCH", key), ("MULTI",), ("LINSERT", key, "AFTER", 4096, "overflow"),
        ("LINDEX", key, -1), ("EXEC",),
    ]) == [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")] * 2 + [array(WORK_LIMIT, bulk(b"4096"))]
    assert client.command("LLEN", key) == (b":", 4097)
    assert client.command("LRANGE", key, -3, -1) == array(*map(bulk, (b"4094", b"4095", b"4096")))

    # A short list can still exceed the bytes retained before shifting its elements.
    large = b"x" * 800_000
    for i, item in enumerate((large, large, "pivot", large, large), 1):
        assert client.command("RPUSH", "bounded-bytes", item) == (b":", i)
    assert client.command("LINSERT", "bounded-bytes", "BEFORE", "pivot", b"y" * 600_000) == WORK_LIMIT
    assert client.command("LLEN", "bounded-bytes") == (b":", 5)
    assert client.command("LINDEX", "bounded-bytes", 2) == bulk(b"pivot")


def moves(actual, ref, server, protocol, prefix):
    src, dst, missing, wrong, one = (prefix + part for part in
        (b":src\x00", b":dst\xff", b":missing", b":wrong", b":one"))
    compare(actual, ref, [
        ("RPUSH", src, b"a\xff", b"b\x00", b"c"),
        ("RPUSH", dst, b"kept"),
        ("SET", wrong, "text"),
        ("PEXPIREAT", src, DEADLINE),
        ("PEXPIREAT", dst, DEADLINE - 1),
        ("LMOVE", missing, wrong, "LEFT", "RIGHT"),
        ("RPOPLPUSH", missing, wrong),
        ("LMOVE", src, dst, "left", "left"),
        ("LMOVE", dst, src, "LEFT", "RIGHT"),
        ("LMOVE", src, src, "RIGHT", "RIGHT"),
        ("LMOVE", src, src, "LEFT", "LEFT"),
        ("LMOVE", src, src, "LEFT", "RIGHT"),
        ("LMOVE", src, src, "RIGHT", "LEFT"),
        ("RPOPLPUSH", src, src),
        ("LMOVE", src, dst, "RIGHT", "RIGHT"),
        ("RPOPLPUSH", dst, src),
        ("LMOVE", src, dst, "RIGHT", "UP"),
        ("LRANGE", src, 0, -1),
        ("LRANGE", dst, 0, -1),
        ("PEXPIRETIME", src),
        ("PEXPIRETIME", dst),
        ("RPUSH", one, "single"),
        ("PEXPIREAT", one, DEADLINE),
        ("RPOPLPUSH", one, one),
        ("PEXPIRETIME", one),
        ("LMPOP", 3, missing, src, wrong, "left"),
        ("LMPOP", 3, missing, src, src, "RIGHT", "COUNT", 8),
        ("TYPE", src),
        ("LMPOP", 1, dst, "RIGHT"),
        ("TYPE", dst),
        ("GET", wrong),
    ])
    compare(actual, ref, [
        ("RPUSH", src, "source"),
        ("RPUSH", dst, "destination"),
    ])
    null = (b"_", None) if protocol == 3 else (b"*", None)
    kv_null = (b"_", None) if protocol == 3 else (b"$", None)
    errors = [
        ("LMOVE", src, wrong, "LEFT", "LEFT"),
        ("LMOVE", wrong, dst, "LEFT", "RIGHT"),
        ("RPOPLPUSH", dst, wrong),
        ("RPOPLPUSH", wrong, missing),
        ("LMPOP", 3, missing, wrong, src, "LEFT", "COUNT", 2),
    ]
    differences(actual, ref, [
        (args, (b"-", WRONG_TYPE), (b"-", b"ERR Invalid argument: " + WRONG_TYPE))
        for args in errors
    ] + [
        (("LMPOP", 2, missing, missing, "RIGHT"), null, kv_null),
        (("LMPOP", 1, src, "LEFT", "COUNT", 0), (b"-", b"ERR count should be greater than 0"), kv_null),
        (("LMPOP", 4, src, "LEFT", "COUNT", 1), (b"-", b"ERR syntax error"), (b"-", b"ERR no more item to parse")),
        (("LMPOP", 0, missing, "LEFT"), (b"-", b"ERR numkeys should be greater than 0"), (b"-", b"ERR syntax error")),
    ], server, protocol)
    compare(actual, ref, [("LINDEX", src, 0), ("LINDEX", dst, 0), ("TYPE", missing)])
    large_pop = ("LMPOP", 1, dst, "RIGHT", "COUNT", 2**63 - 1)
    result = array(bulk(dst), array(bulk(b"destination")))
    assert actual.command(*large_pop) == result
    expected = (b"-", b"ERR out of range of integer type") if server == "kvrocks" else result
    assert ref.command(*large_pop) == expected


def move_contexts(client, peer, protocol, prefix, server=None):
    src, dst, missing = (prefix + part for part in (b":transfer", b":target", b":missing"))
    commands = [
        ("RPUSH", src, b"a\x00", b"b\xff", "c"),
        ("LMOVE", src, dst, "LEFT", "RIGHT"),
        ("RPOPLPUSH", src, dst),
        ("LMPOP", 2, missing, dst, "LEFT"),
        ("LMOVE", src, dst, "RIGHT", "RIGHT"),
    ]
    expected = [(b":", 3), bulk(b"a\x00"), bulk(b"c"),
                array(bulk(dst), array(bulk(b"c"))), bulk(b"b\xff")]
    assert pipeline(client, commands) == expected
    assert client.command("DEL", dst) == (b":", 1)
    assert pipeline(client, [("WATCH", dst), ("MULTI",), *commands, ("EXEC",)]) == (
        [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")] * len(commands) + [array(*expected)]
    )
    watched(client, peer, protocol, dst, [("LMOVE", dst, dst, "LEFT", "LEFT")], [bulk(b"a\x00")], server)
    watched(client, peer, protocol, dst, [("RPOPLPUSH", dst, dst)], [bulk(b"b\xff")], server)
    watched(client, peer, protocol, dst, [("LMPOP", 2, missing, dst, "RIGHT")],
            [array(bulk(dst), array(bulk(b"a\x00")))], server)
    assert client.command("PEXPIREAT", dst, DEADLINE) == (b":", 1)


def move_limits(client):
    limit = (b"-", b"ERR Kvslate response exceeds its size limit")
    key = "bounded-edit"
    overflow = ("LMPOP", 1, key, "LEFT", "COUNT", 4097)
    assert client.command(*overflow) == limit
    assert pipeline(client, [("WATCH", key), ("MULTI",), overflow, ("LLEN", key), ("EXEC",)]) == (
        [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")] * 2 + [array(limit, (b":", 4097))]
    )
    result = client.command("LMPOP", 1, key, "LEFT", "COUNT", 4096)
    assert result == array(bulk(b"bounded-edit"), array(*(bulk(str(i).encode()) for i in range(4096))))
    assert client.command("LLEN", key) == (b":", 1)
    assert client.command("LMPOP", 1, "bounded-bytes", "RIGHT", "COUNT", 4) == limit
    assert client.command("LLEN", "bounded-bytes") == (b":", 5)



def sorting(actual, ref, server, protocol, prefix):
    num, seq, dst, missing, wrong, members, zset, binary, bad = (
        prefix + b":sort:" + kind for kind in
        (b"num", b"seq", b"destination\xff", b"missing", b"wrong", b"set", b"zset", b"binary", b"bad")
    )
    weight, value, record = (prefix + b":sort:" + kind for kind in (b"weight:", b"value:", b"hash:"))
    hash_weight = weight + b"field:"
    weighted = seq + b":mixed"
    member = b"\x00member\xff"
    compare(actual, ref, [
        ("RPUSH", num, "5", "-2", "10", "2", "2", "1"),
        ("SORT", num),
        ("SORT_RO", num, "dEsC", "LIMIT", 1, 3),
        ("SORT_RO", num, "ASC", "ALPHA", "LIMIT", -2, -1),
        ("SORT", num, "DESC", "ASC", "LIMIT", 1, 0),
        ("SORT", num, "LIMIT", 99, 1),
        ("RPUSH", seq, "z", "x", "y"),
        ("SET", weight + b"z", 20),
        ("SET", weight + b"x", 10),
        ("SET", weight + b"y", -4),
        ("HSET", hash_weight + b"x", "score", 10),
        ("HSET", hash_weight + b"y", "score", 20),
        ("HSET", hash_weight + b"z", "score", -4),
        ("SET", value + b"x", b"\x00x\xff"),
        ("SET", value + b"z", b"old"),
        ("PEXPIREAT", value + b"z", 1),
        ("HSET", record + b"y", b"f\xff", b"\x00f"),
        ("RPUSH", record + b"z", "wrong-type-projection"),
        ("SORT", seq, "BY", weight + b"*"),
        ("SORT_RO", seq, "BY", hash_weight + b"*->score", "GET", "#"),
        ("SORT_RO", seq, "BY", weight + b"*", "ALPHA", "DESC"),
        ("SORT", seq, "BY", weight + b"*", "GET", "#", "GET", value + b"*",
         "GET", record + b"*->f\xff"),
        ("SORT_RO", seq, "BY", "nOsOrT", "DESC", "LIMIT", 0, 2, "GET", "#"),
        ("SORT", seq, "BY", value + b"no-star", "GET", value + b"x"),
        ("SADD", members, "10", "2", "1"),
        ("SORT", members),
        ("SORT_RO", members, "BY", "nosort", {"unordered": b"*"}),
        ("SORT_RO", members, "ALPHA", "DESC"),
        ("ZADD", zset, 10, "10", 1, "2", 5, "1"),
        ("SORT", zset, "BY", "nosort"),
        ("SORT", zset, "BY", "nosort", "DESC", "LIMIT", 1, 1),
        ("SORT_RO", zset),
        ("SORT", zset, "ALPHA", "DESC"),
        ("SORT", seq, "BY", "nosort", "GET", "#", "GET", record + b"*->f\xff", "STORE", dst),
        ("LRANGE", dst, 0, -1),
        ("PEXPIREAT", dst, DEADLINE),
        ("SORT", num, "DESC", "LIMIT", 1, 2, "STORE", dst),
        ("PEXPIRETIME", dst),
        ("SORT", num, "LIMIT", 100, 1, "STORE", dst),
        ("TYPE", dst),
        ("PEXPIREAT", num, DEADLINE),
        ("SORT", num, "STORE", num),
        ("LRANGE", num, 0, -1),
        ("PEXPIRETIME", num),
        ("SET", wrong, "text"),
        ("SORT", wrong, "STORE", dst),
        ("SORT_RO", wrong),
        ("TYPE", dst),
        ("RPUSH", binary, b"b\x00y", b"a\xff", "", b"b\x00x"),
        ("SORT", binary, "ALPHA", "STORE", binary),
        ("LRANGE", binary, 0, -1),
        ("RPUSH", bad, "NaN"),
        ("RPUSH", weighted, "z", member, "y"),
        ("SET", value + member, b"binary lookup\x00"),
        ("SORT_RO", weighted, "BY", weight + b"*", "GET", "#", "GET", value + b"*"),
    ])
    null = (b"_", None) if protocol == 3 else (b"$", None)
    score_failure = (b"-", b"ERR One or more scores can't be converted into double")
    cleared = dst + b":cleared"
    compare(actual, ref, [("SET", cleared, "old"), ("PEXPIREAT", cleared, DEADLINE)])
    # Kvrocks closed its connection in a preliminary ALPHA probe with missing weights.
    # Keep this case on Kvslate and Redis.
    if server == "redis":
        compare(actual, ref, [("SORT_RO", weighted, "BY", weight + b"*", "ALPHA")])
    differences(actual, ref, [
        (("SORT", missing), array(), (b"-", WRONG_TYPE)),
        (("SORT_RO", missing), array(), (b"-", WRONG_TYPE)),
        (("SORT", missing, "STORE", dst), (b":", 0), (b"-", WRONG_TYPE)),
        (("SORT", missing, "STORE", cleared), (b":", 0), (b"-", WRONG_TYPE)),
        (("SORT_RO", seq, "STORE", wrong), (b"-", b"ERR syntax error"),
         (b"-", b"ERR SORT_RO is read-only and does not support the STORE parameter")),
        (("SORT", seq, "GET"), (b"-", b"ERR syntax error"), (b"-", b"ERR no more item to parse")),
        (("SORT_RO", num, "LIMIT", 2**32, 1), array(), (b"-", b"ERR out of range of integer type")),
        (("SORT", num, "LIMIT", "01", 1), (b"-", INVALID_INT), array(bulk(b"1"))),
        (("SORT", bad, "LIMIT", 0, 0), score_failure, array()),
        (("SORT", bad), score_failure, array(bulk(b"NaN"))),
        (("SORT", seq, "BY", "nosort", "GET", weight + b"*->"), array(null, null, null),
         array(bulk(b"20"), bulk(b"10"), bulk(b"-4"))),
    ], server, protocol)
    assert actual.command("TYPE", cleared) == (b"+", b"none")
    assert ref.command("TYPE", cleared) == (b"+", b"string" if server == "kvrocks" else b"none")
    compare(actual, ref, [
        ("RPUSH", bad, "invalid-score"),
        ("RPUSH", dst, b"preserved\x00"),
        ("PEXPIREAT", dst, DEADLINE),
        ("SET", value + b"x*", "first-star"),
        ("SET", value + b"x!", "with-suffix"),
        ("SET", weight + b"y", 20),
    ])
    tied = ("SORT_RO", seq, "BY", weight + b"*", "ALPHA", "DESC", "ASC")
    assert actual.command(*tied) == array(*map(bulk, (b"x", b"y", b"z")))
    assert ref.command(*tied) == array(*map(bulk, (b"x", b"z", b"y")))
    differences(actual, ref, [
        (("SORT", bad), score_failure,
         (b"-", b"One or more scores can't be converted into double")),
        (("SORT", bad, "STORE", dst), score_failure,
         (b"-", b"One or more scores can't be converted into double")),
        (("SORT", seq, "BY", "nosort", "LIMIT", 1, 1, "GET", value + b"**"),
         array(bulk(b"first-star")), array(bulk(b"\x00x\xff"))),
        (("SORT", seq, "BY", "nosort", "LIMIT", 1, 1, "GET", value + b"*!"),
         array(bulk(b"with-suffix")), array(bulk(b"\x00x\xff"))),
        (("SORT_RO", seq, "BY", weight + b"*"), array(*map(bulk, (b"x", b"y", b"z"))),
         array(*map(bulk, (b"x", b"z", b"y")))),
        (("SORT", seq, "BY", weight + b"*", "GET", weight + b"*", "STORE", weight + b"x"),
         (b":", 3), (b"-", b"ERR Invalid argument: " + WRONG_TYPE)),
    ], server, protocol)
    for client in (actual, ref):
        assert client.command("LRANGE", dst, 0, -1) == array(bulk(b"preserved\x00"))
        assert client.command("PEXPIRETIME", dst) == (b":", DEADLINE)
    assert actual.command("LRANGE", weight + b"x", 0, -1) == array(bulk(b"10"), bulk(b"20"), bulk(b"20"))
    if server == "redis":
        assert ref.command("LRANGE", weight + b"x", 0, -1) == array(bulk(b"10"), bulk(b"20"), bulk(b"20"))
    else:
        assert ref.command("GET", weight + b"x") == bulk(b"10")

    # Redis's non-STORE ALPHA comparator treats bytes after a NUL as equal.
    raw = binary + b":direct"
    compare(actual, ref, [("RPUSH", raw, b"\x00y", b"\x00x")])
    ordered = array(bulk(b"\x00x"), bulk(b"\x00y"))
    assert actual.command("SORT_RO", raw, "ALPHA") == ordered
    want = ordered if server == "kvrocks" else array(bulk(b"\x00y"), bulk(b"\x00x"))
    assert ref.command("SORT_RO", raw, "ALPHA") == want

    for i, (value, accepted_locally) in enumerate(((b"0x1p1", False), (b"\x002", False), (b" 4", True))):
        key = num + str(i).encode()
        compare(actual, ref, [("RPUSH", key, value)])
        ordered = array(bulk(value))
        assert actual.command("SORT_RO", key) == (ordered if accepted_locally else score_failure)
        want = ordered if server == "redis" else (b"-", b"One or more scores can't be converted into double")
        assert ref.command("SORT_RO", key) == want


def extracted_keys(actual, ref, server, protocol, prefix):
    source, dst = (prefix + key for key in (b":keys:\x00", b":keys:\xff"))
    command = ("COMMAND", "GETKEYS")
    compare(actual, ref, [
        (*command, "SORT_RO", source, "BY", "weight:*", "GET", "value:*->field"),
        (*command, "SORT", source, "GET", "STORE"),
        (*command, "LMPOP", 3, source, source, dst, "RIGHT", "COUNT", 2),
    ])
    for args, keys in [
        (("SORT", source, "BY", "weight:*", "GET", "value:*->field", "STORE", dst),
         array(bulk(source), bulk(dst))),
        (("SORT", source, "STORE", "first", "STORE", dst),
         array(bulk(source), bulk(dst))),
        (("SORT", source, "STORE", source), array(bulk(source), bulk(source))),
    ]:
        differences(actual, ref, [((*command, *args), keys, array(bulk(source)))], server, protocol)
    invalid = (*command, "SORT_RO", source, "STORE", dst)
    assert actual.command(*invalid) == (b"-", b"ERR Invalid arguments specified for command")
    rejected = b"ERR Invalid syntax found in this command arguments: SORT_RO is read-only and does not support the STORE parameter"
    assert ref.command(*invalid) == ((b"-", rejected) if server == "kvrocks" else array(bulk(source)))
    compare(actual, ref, [("TYPE", source), ("TYPE", dst)])


def sort_contexts(client, peer, protocol, prefix, server=None):
    src, dst = (prefix + b":sort:" + suffix for suffix in (b"context", b"stored"))
    commands = [
        ("RPUSH", src, "3", "1", "2"),
        ("SORT_RO", src, "LIMIT", 1, 2),
        ("SORT", src, "DESC", "STORE", dst),
        ("LRANGE", dst, 0, -1),
    ]
    expected = [(b":", 3), array(bulk(b"2"), bulk(b"3")), (b":", 3),
                array(bulk(b"3"), bulk(b"2"), bulk(b"1"))]
    assert pipeline(client, commands) == expected
    assert client.command("DEL", src) == (b":", 1)
    assert pipeline(client, [("WATCH", dst), ("MULTI",), *commands, ("EXEC",)]) == (
        [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")] * len(commands) + [array(*expected)]
    )
    if server == "kvrocks":
        assert pipeline(client, [("WATCH", dst), ("MULTI",), ("TYPE", dst)]) == (
            [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")]
        )
        assert peer.command("SORT", src, "STORE", dst) == (b":", 3)
        assert client.command("EXEC") == array((b"+", b"list"))
    else:
        watched(client, peer, protocol, dst, [("SORT", src, "STORE", dst)], [(b":", 3)])
    watched(client, peer, protocol, src, [("SORT", src, "STORE", src)], [(b":", 3)], server)


def sort_limits(client):
    key, dst = "sort-bounded-rows", "sort-bounded-out"
    for offset in range(0, 4096, 1000):
        end = min(offset + 1000, 4096)
        assert client.command("RPUSH", key, *range(offset, end)) == (b":", end)
    assert client.command("SORT", key, "DESC", "LIMIT", 0, 1, "STORE", dst) == (b":", 1)
    assert client.command("PEXPIREAT", dst, DEADLINE) == (b":", 1)
    assert client.command("SORT", key, "GET", "#", "GET", "#", "STORE", dst) == WORK_LIMIT
    assert client.command("SORT", key, "LIMIT", 0, 1, "GET", "extra:*", "STORE", dst) == WORK_LIMIT
    assert client.command("RPUSH", key, "4096") == (b":", 4097)
    overflow = ("SORT", key, "LIMIT", 0, 1, "STORE", dst)
    assert client.command(*overflow) == WORK_LIMIT
    assert pipeline(client, [("WATCH", dst), ("MULTI",), overflow, ("LINDEX", dst, 0), ("EXEC",)]) == (
        [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")] * 2 + [array(WORK_LIMIT, bulk(b"4095"))]
    )
    assert client.command("SORT", "bounded-bytes", "ALPHA", "STORE", dst) == WORK_LIMIT
    assert client.command("LRANGE", dst, 0, -1) == array(bulk(b"4095"))
    assert client.command("PEXPIRETIME", dst) == (b":", DEADLINE)

    # Source bytes fit the temporary budget, but framing pushes the reply over 2 MiB.
    wide = "sort-wide-rows"
    for i in range(1, 4):
        assert client.command("RPUSH", wide, b"x" * 699_050) == (b":", i)
    assert client.command("SORT_RO", wide, "BY", "nosort") == (
        b"-", b"ERR Kvslate response exceeds its size limit"
    )
    assert client.command("LLEN", wide) == (b":", 3)


def check_lists():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (writer, address):
            for server in ("redis", "kvrocks"):
                with reference(server) as endpoint:
                    for protocol in (2, 3):
                        prefix = f"{server}-{protocol}".encode()
                        with Client(address) as actual, Client(endpoint) as ref:
                            with Client(address) as peer, Client(endpoint) as ref_peer:
                                for client in (actual, ref, peer, ref_peer):
                                    assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
                                editing(actual, ref, server, protocol, prefix)
                                editing_contexts(actual, peer, protocol, prefix)
                                editing_contexts(ref, ref_peer, protocol, prefix, server)
                                moves(actual, ref, server, protocol, prefix)
                                move_contexts(actual, peer, protocol, prefix)
                                move_contexts(ref, ref_peer, protocol, prefix, server)
                                sorting(actual, ref, server, protocol, prefix)
                                extracted_keys(actual, ref, server, protocol, prefix)
                                sort_contexts(actual, peer, protocol, prefix)
                                sort_contexts(ref, ref_peer, protocol, prefix, server)
            with Client(address) as actual:
                editing_limits(actual)
                move_limits(actual)
                sort_limits(actual)
            writer.kill()
            writer.wait()
        with daemon(data) as (_, address), Client(address) as actual:
            for server in ("redis", "kvrocks"):
                for protocol in (2, 3):
                    key = f"{server}-{protocol}:contexts"
                    expected = (b"left", b"head", b"a\x00", b"b", b"c\xff", b"changed", b"pivot", b"right")
                    assert actual.command("LRANGE", key, 0, -1) == array(*map(bulk, expected))
                    assert actual.command("PEXPIRETIME", key) == (b":", DEADLINE)
                    target = f"{server}-{protocol}:target"
                    assert actual.command("LRANGE", target, 0, -1) == array(bulk(b"b\xff"))
                    assert actual.command("PEXPIRETIME", target) == (b":", DEADLINE)
                    assert actual.command("TYPE", f"{server}-{protocol}:transfer") == (b"+", b"none")
                    sorted_list = array(*map(bulk, (b"1", b"2", b"3")))
                    assert actual.command("LRANGE", f"{server}-{protocol}:sort:stored", 0, -1) == sorted_list
                    assert actual.command("LRANGE", f"{server}-{protocol}:sort:context", 0, -1) == sorted_list
            assert actual.command("LRANGE", "sort-bounded-out", 0, -1) == array(bulk(b"4095"))
            assert actual.command("PEXPIRETIME", "sort-bounded-out") == (b":", DEADLINE)
            assert actual.command("LLEN", "bounded-edit") == (b":", 1)
            assert actual.command("LINDEX", "bounded-edit", -1) == bulk(b"4096")
    print("lists: editing, search, moves, multi-key pops and sorting matched pinned Redis and Kvrocks forms in RESP2/RESP3; limits and SIGKILL reopen passed")


def blocking_lists(address, server, protocol):
    rocks = server == "kvrocks"
    prefix = f"blocking:{protocol}:"
    a, b, dest, missing, invalid = (prefix + key for key in ("a", "b", "d", "m", "bad"))
    with Client(address) as first, Client(address) as second, Client(address) as producer:
        for client in (first, second, producer):
            client.command("HELLO", protocol)
        first.command("DEL", a, b, dest, invalid)
        first.command("RPUSH", b, b"b\xff", b"c")
        first.command("RPUSH", a, b"a\x00", b"d")
        assert first.command("BLPOP", a, b, 1) == array(bulk(a), bulk(b"a\x00"))
        assert first.command("BRPOP", a, b, 1) == array(bulk(a), bulk(b"d"))
        assert first.command("BLMPOP", 1, 2, a, b, "RIGHT", "COUNT", 2) == array(
            bulk(b), array(bulk("c"), bulk(b"b\xff"))
        )
        first.command("RPUSH", a, "first", "last")
        assert first.command("BLMOVE", a, dest, "LEFT", "RIGHT", 1) == bulk("first")
        assert first.command("BLMOVE", a, a, "RIGHT", "LEFT", 1) == bulk("last")
        legacy = first.command("BRPOPLPUSH", a, dest, 1)
        if rocks:
            assert legacy[0] == b"-" and legacy[1].startswith(b"ERR unknown command")
            first.command("DEL", a)
        else:
            assert legacy == bulk("last")
        assert first.command("BLPOP", missing, ".01") == null(protocol, rocks)
        assert first.command("BRPOP", missing, "1e-2") == null(protocol, rocks)
        assert first.command("BLMPOP", ".01", 1, missing, "LEFT") == null(protocol, rocks)
        assert first.command("BLMOVE", missing, dest, "RIGHT", "LEFT", ".01") == null(protocol)
        if not rocks:
            assert first.command("BRPOPLPUSH", missing, dest, ".01") == null(protocol)
        error = b"ERR timeout should not be negative" if rocks else b"ERR timeout is negative"
        assert first.command("BLPOP", missing, -1) == (b"-", error)
        if not rocks:
            assert first.command("BLPOP", missing, "nan") == (
                b"-", b"ERR timeout is not a float or out of range"
            )
        first.command("SET", invalid, "wrong")
        for command in [
            ("BLPOP", invalid, a, 1), ("BRPOP", invalid, a, 1),
            ("BLMPOP", 1, 2, invalid, a, "LEFT"),
            ("BLMOVE", invalid, dest, "LEFT", "RIGHT", 1),
        ] + ([] if rocks else [("BRPOPLPUSH", invalid, dest, 1)]):
            assert first.command(*command) == wrong_type(server)
        first.command("RPUSH", a, "keep")
        assert first.command("BLMOVE", a, invalid, "RIGHT", "LEFT", 1) == wrong_type(server)
        assert first.command("LPOP", a) == bulk("keep")
        assert first.command("WATCH", a) == OK
        assert first.command("MULTI") == OK
        assert first.command("BLPOP", a, 0) == QUEUED
        assert first.command("BLMOVE", a, dest, "RIGHT", "LEFT", 0) == QUEUED
        assert first.command("BLMPOP", 0, 1, a, "LEFT") == QUEUED
        if not rocks:
            assert first.command("BRPOPLPUSH", a, dest, 0) == QUEUED
        assert first.command("EXEC") == array(
            null(protocol, rocks), null(protocol, not rocks), null(protocol, rocks),
            *([] if rocks else [null(protocol, True)]),
        )
        assert first.command("WATCH", a) == OK
        assert first.command("MULTI") == OK
        assert first.command("BLPOP", a, 0) == QUEUED
        producer.command("RPUSH", a, "watch")
        assert first.command("EXEC") == null(protocol, rocks)
        assert first.command("LPOP", a) == bulk("watch")

        # Wait in registration order, then read a command pipelined behind the pop.
        parked(first, ("BLPOP", a, b, 0), ("ECHO", "after"))
        parked(second, ("BRPOP", b, a, 0))
        assert producer.command("RPUSH", b, "old", "new") == (b":", 2)
        assert first.reply() == array(bulk(b), bulk("old"))
        assert first.reply() == bulk("after")
        assert second.reply() == array(bulk(b), bulk("new"))
        parked(first, ("BLMPOP", 0, 2, a, b, "LEFT", "COUNT", 2))
        producer.command("RPUSH", a, "first", "second")
        assert first.reply() == array(bulk(a), array(bulk("first"), bulk("second")))
        parked(first, ("BLMOVE", a, dest, "RIGHT", "LEFT", 0))
        producer.command("LPUSH", a, "move")
        assert first.reply() == bulk("move")
        if not rocks:
            parked(first, ("BRPOPLPUSH", a, dest, 0))
            producer.command("LPUSH", a, "legacy")
            assert first.reply() == bulk("legacy")

        with Client(address) as gone:
            parked(gone, ("BLPOP", a, 0))
        parked(second, ("BLPOP", a, 0))
        producer.command("LPUSH", a, "connected")
        assert second.reply() == array(bulk(a), bulk("connected"))


def local_waiter_limits_and_reopen():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_OPERATOR_PASSWORD="waiter-admin", KVSLATE_PASSWORD="waiter-default") as (writer, address):
            with ExitStack() as stack:
                admin = stack.enter_context(Client(address))
                peer = stack.enter_context(Client(address))
                assert admin.command("AUTH", "operator", "waiter-admin") == OK
                assert admin.command("CLIENT", "UNBLOCK", 1) == (b":", 0)
                assert peer.command("AUTH", "waiter-default") == OK
                hello = peer.command("HELLO", 3)
                id = dict(hello[1])[bulk("id")][1]
                for how, reply in (
                    ("ERROR", (b"-", b"UNBLOCKED client unblocked via CLIENT UNBLOCK")),
                    ("TIMEOUT", null(3)),
                ):
                    parked(peer, ("BLPOP", "unblock", 0))
                    assert admin.command("CLIENT", "UNBLOCK", id, how) == (b":", 1)
                    assert peer.reply() == reply
                    assert admin.command("CLIENT", "UNBLOCK", id, how) == (b":", 0)

                assert admin.command("NAMESPACE", "ADD", "wait-tenant", "wait-token") == OK
                assert peer.command("AUTH", "wait-token") == OK
                parked(peer, ("BLPOP", "shared", 0))
                admin.command("LPUSH", "shared", "default")
                assert admin.command("NAMESPACE", "SET", "wait-tenant", "wait-new") == OK
                assert peer.reply() == (b"-", b"NOAUTH Kvslate namespace authentication has expired.")
                assert admin.command("LPOP", "shared") == bulk("default")

                waiters = [stack.enter_context(Client(address)) for _ in range(33)]
                for client in waiters:
                    assert client.command("AUTH", "waiter-default") == OK
                parked(waiters[0], ("BLPOP", "restart-parked", 0))
                for client in waiters[1:-1]:
                    client.sock.sendall(frame("BLPOP", "restart-parked", 0))
                # The 32 admissions free their execution slots as they park.
                assert not select.select([client.sock for client in waiters[:-1]], [], [], 0.15)[0]
                assert waiters[-1].command("BLPOP", "restart-parked", 0) == (
                    b"-", b"TRYAGAIN Kvslate waiter limit"
                )
                assert admin.command("BLPOP", *[f"key{i}" for i in range(33)], 0) == (
                    b"-", b"ERR Kvslate blocking key limit"
                )
                for offset in range(0, 4097, 512):
                    admin.command("RPUSH", "large", *("value" for _ in range(min(512, 4097 - offset))))
                assert admin.command("BLMPOP", 1, 1, "large", "LEFT", "COUNT", 4097)[0] == b"-"
                assert admin.command("LLEN", "large") == (b":", 4097)
                assert admin.command("RPUSH", "restart-parked", "consumed") == (b":", 1)
                assert waiters[0].reply() == array(bulk("restart-parked"), bulk("consumed"))
                assert admin.command("RPUSH", "source", "moved") == (b":", 1)
                assert admin.command("BLMOVE", "source", "target", "LEFT", "RIGHT", 1) == bulk("moved")
                writer.kill()
                writer.wait()
                assert waiters[1].sock.recv(1) == b""
        with daemon(data, KVSLATE_PASSWORD="waiter-default") as (_, address), Client(address) as client:
            assert client.command("AUTH", "waiter-default") == OK
            assert client.command("BLPOP", "restart-parked", ".02") == null(2)
            assert client.command("LLEN", "source") == (b":", 0)
            assert client.command("LRANGE", "target", 0, -1) == array(bulk("moved"))
            assert client.command("LLEN", "large") == (b":", 4097)


def check_blocking_lists():
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        for protocol in (2, 3):
            blocking_lists(address, "kvslate", protocol)
        for server in ("redis", "kvrocks"):
            with reference(server) as endpoint:
                for protocol in (2, 3):
                    blocking_lists(endpoint, server, protocol)
            with reference(server) as endpoint, Client(endpoint) as admin, Client(endpoint) as peer:
                if server == "redis":
                    peer_id = peer.command("CLIENT", "ID")[1]
                    for mode, result in (("ERROR", (b"-", b"UNBLOCKED client unblocked via CLIENT UNBLOCK")),
                                         ("TIMEOUT", null(2))):
                        parked(peer, ("BLPOP", "unblock-reference", 0))
                        assert admin.command("CLIENT", "UNBLOCK", peer_id, mode) == (b":", 1)
                        assert peer.reply() == result
                else:
                    assert admin.command("CLIENT", "UNBLOCK", 1)[0] == b"-"
    local_waiter_limits_and_reopen()
    print("blocking lists: both pins and both protocols, FIFO, EXEC, cancellation, limits and SIGKILL passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--blocking"]:
        check_blocking_lists()
    else:
        check_lists()
        check_blocking_lists()

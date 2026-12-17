import sys
import tempfile

from .runner import Client, daemon, reference
from .waiters import OK, QUEUED, null, parked, wrong_type
VECTORS = [
    ('ZADD', 'z', 1, 'a', 1, b'\xff', 1, b'\x00', -3, '', 1, 'a'),
    ('ZRANGE', 'z', 0, -1, 'WITHSCORES'),
    ('ZADD', 'z', 4, 'a', -1, b'\xff'),
    ('ZRANGE', 'z', 0, -1, 'REV', 'WITHSCORES'),
    ('ZRANGE', 'z', -2, -1),
    ('ZSCORE', 'z', 'a'),
    ('ZADD', 'z', 'NaN', 'a', 3, 'x'),
    ('ZCARD', 'z'),
    ('ZREM', 'z', 'a', 'a', 'missing'),
    ('ZSCORE', 'z', 'a'),
    ('ZCARD', 'z'),
    ('ZADD', 'z', '-inf', 'min', '+inf', 'max', '-0', 'zero'),
    ('ZRANGE', 'z', 0, -1, 'WITHSCORES'),
    ('ZADD', 'z', '1e18', 'int', '1e-7', 'tiny', '1e19', 'big', '1e-999', 'underflow'),
    ('ZSCORE', 'z', 'big'),
    ('ZADD', 'z', '1e18', 'int', '1e-7', 'tiny', '1e19', 'big'),
    ('ZRANGE', 'z', -4, -1, 'WITHSCORES'),
    ('SET', 'z', 'replacement'),
    ('ZCARD', 'z'),
    ('DEL', 'z'),
    ('ZADD', 'z', 5, 'recreated'),
    ('ZRANGE', 'z', 0, -1),
]

RESP3 = [
    ("ZSCORE", "z", "recreated"),
    ("ZRANGE", "z", 0, -1, "WITHSCORES"),
]


def reopened(client):
    assert client.command("ZSCORE", "z", "recreated") == (b"$", b"5")


def scan_page(reply, score_tag=b"$"):
    tag, (cursor, data) = reply
    assert tag == data[0] == b"*" and cursor[0] == b"$", reply
    assert cursor[1].isdigit() and len(data[1]) % 2 == 0, reply
    pairs = []
    for member, score in zip(data[1][::2], data[1][1::2]):
        assert member[0] == b"$" and score[0] == score_tag, (member, score)
        pairs.append((member[1], float(score[1])))
    return cursor[1], pairs


def walk(client, key, *options, score_tag=b"$", cursor=b"0"):
    pairs = []
    for _ in range(5000):
        cursor, page = scan_page(client.command("ZSCAN", key, cursor, *options), score_tag)
        pairs.extend(page)
        if cursor == b"0":
            return pairs
    raise AssertionError("ZSCAN failed to finish in bounded pages")


def assert_indexes(client, key):
    # ZSCAN reads the member index and ZRANGE reads the independent score index.
    members = walk(client, key, "COUNT", 128)
    count = client.command("ZCARD", key)
    assert count == (b":", len(members)), (count, len(members))
    ordered = sorted(members, key=lambda item: (item[1], item[0]))
    for start in range(0, len(members), 128):
        tag, replies = client.command("ZRANGE", key, start, start + 127, "WITHSCORES")
        assert tag == b"*" and len(replies) % 2 == 0, replies
        expected = [(m[1], float(s[1])) for m, s in zip(replies[::2], replies[1::2])]
        assert expected == ordered[start:start + 128]


def check_scans():
    import tempfile

    from .runner import Client, compare, daemon, frame, reference

    key = b"zscan:\x00\xff"
    other = b"zscan:other"
    scores = {b"m:" + bytes([i, 0, 255]): i for i in range(1, 22)}
    scores.update({b"": 0.2, b"low": float("-inf"), b"high": float("inf")})
    pairs = [field for member, score in scores.items() for field in (score, member)]
    wrong_type = b"WRONGTYPE Operation against a key holding the wrong kind of value"
    invalid = (b"-", b"ERR invalid, expired or mismatched Kvslate scan cursor")
    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
                compare(actual, expected, [
                    ("ZADD", key, *pairs),
                    ("ZADD", other, 1, "a", 2, "b"),
                    ("SET", "wrong", "value"),
                    ("ZSCAN", "missing", 0),
                    ("ZSCAN", key, 0, "TYPE", "zset"),
                ])
                assert_indexes(actual, key)
                for client in (actual, expected):
                    kvrocks = client is expected and server == "kvrocks"
                    assert client.command("ZSCAN", "wrong", 0) == (
                        b"-", (b"ERR Invalid argument: " if kvrocks else b"") + wrong_type,
                    )
                    bad_cursor = client.command("ZSCAN", key, "bad")
                    if kvrocks:
                        assert scan_page(bad_cursor)[1], bad_cursor
                    else:
                        assert bad_cursor == (b"-", b"ERR invalid cursor")
                    assert client.command("ZSCAN", key, 0, "COUNT", 0) == (
                        b"-", b"ERR limit should be a positive integer" if kvrocks else b"ERR syntax error",
                    )
                    for proto in (2, 3):
                        assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
                        score_tag = b"," if kvrocks and proto == 3 else b"$"
                        observed = walk(client, key, "COUNT", 1, "MATCH", "m:*", score_tag=score_tag)
                        assert sorted(observed) == sorted((m, s) for m, s in scores.items() if m.startswith(b"m:"))
                        assert sorted(walk(client, key, "COUNT", 1000, score_tag=score_tag)) == sorted(scores.items())
                        request = [("WATCH", key), ("MULTI",), ("ZSCAN", key, 0, "COUNT", 1000),
                                   ("EXEC",), ("ZSCAN", "missing", 0)]
                        client.sock.sendall(b"".join(frame(*args) for args in request))
                        assert [client.reply() for _ in range(3)] == [(b"+", b"OK")] * 2 + [(b"+", b"QUEUED")]
                        tag, (page,) = client.reply()
                        assert tag == b"*" and sorted(scan_page(page, score_tag)[1]) == sorted(scores.items())
                        assert scan_page(client.reply(), score_tag) == (b"0", [])
                    assert client.command("HELLO", 2)[0] == b"*"

                cursor, page = scan_page(actual.command("ZSCAN", key, 0, "COUNT", 1, "MATCH", "never*"))
                assert cursor != b"0" and not page
                assert actual.command("ZSCAN", other, cursor) == invalid
                assert actual.command("HSET", key + b":hash", "f", "v") == (b":", 1)
                assert actual.command("HSCAN", key + b":hash", cursor) == invalid
                assert actual.command("SCAN", cursor) == invalid
                with Client(addr) as peer:
                    assert actual.command("WATCH", key) == (b"+", b"OK")
                    assert actual.command("MULTI") == (b"+", b"OK")
                    assert actual.command("ZSCAN", key, cursor) == (b"+", b"QUEUED")
                    assert peer.command("ZADD", key, 20, b"transient") == (b":", 1)
                    assert actual.command("EXEC") == (b"*", None)
                    assert peer.command("ZREM", key, b"transient") == (b":", 1)
                    assert_indexes(peer, key)
                    # Continuation after churn and the aborted EXEC is usable across connections.
                    assert sorted(walk(peer, key, cursor=cursor)) == sorted((m, s) for m, s in scores.items() if m)
                assert actual.command("ZSCAN", key, cursor) == invalid

                assert actual.command("MULTI") == (b"+", b"OK")
                assert actual.command("ZADD", "staged", 9, "uncommitted") == (b"+", b"QUEUED")
                assert actual.command("ZSCAN", "staged", 0) == (b"+", b"QUEUED")
                assert actual.command("EXEC") == (
                    b"*", [(b":", 1), (b"*", [(b"$", b"0"), (b"*", [(b"$", b"uncommitted"), (b"$", b"9")])])],
                )
                assert_indexes(actual, "staged")

                cursor, _ = scan_page(actual.command("ZSCAN", key, 0, "COUNT", 1))
                assert actual.command("SET", "large", b"x" * 750_000) == (b"+", b"OK")
                assert actual.command("MULTI") == (b"+", b"OK")
                for args in [("ZSCAN", key, cursor), ("ZADD", key, 6, "discarded"), *[("GET", "large")] * 3]:
                    assert actual.command(*args) == (b"+", b"QUEUED")
                assert actual.command("EXEC") == (
                    b"-", b"EXECABORT Kvslate transaction response exceeds its size limit",
                )
                assert len(walk(actual, key, cursor=cursor)) == len(scores) - 1
                assert_indexes(actual, key)
                assert actual.command("ZSCORE", key, "discarded") == (b"$", None)

                cursor, _ = scan_page(actual.command("ZSCAN", other, 0, "COUNT", 1))
                assert actual.command("DEL", other) == (b":", 1)
                assert actual.command("ZADD", other, 42, "replacement") == (b":", 1)
                assert actual.command("ZSCAN", other, cursor) == invalid
                assert_indexes(actual, other)

                for index in range(0, 129, 43):
                    batch = [part for i in range(index, index + 43) for part in (i, str(i))]
                    assert actual.command("ZADD", "page-limit", *batch) == (b":", 43)
                cursor, page = scan_page(actual.command("ZSCAN", "page-limit", 0, "COUNT", 1000))
                assert len(page) == 128 and cursor != b"0"
                assert len(walk(actual, "page-limit", cursor=cursor)) == 1
                before_restart, _ = scan_page(actual.command("ZSCAN", key, 0, "COUNT", 1))
                proc.kill()
                proc.wait()
            with daemon(data) as (_, addr), Client(addr) as reopened_client:
                assert reopened_client.command("ZSCAN", key, before_restart) == invalid
                assert_indexes(reopened_client, key)
                assert_indexes(reopened_client, other)
                assert_indexes(reopened_client, "staged")
                assert_indexes(reopened_client, "page-limit")
        print(f"zscan: {server} typed walks, pipeline and watched EXEC, cursor bounds and SIGKILL reopen passed")


def check_members():
    import tempfile

    from .runner import Client, daemon, frame, reference

    key = b"members:\x00\xff"
    lex = b"lex:"
    wrong = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
    kv_wrong = (b"-", b"ERR Invalid argument: " + wrong[1])

    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
                def check(args, *, difference=None, mutated=None):
                    want, result = expected.command(*args), actual.command(*args)
                    if difference is not None and server == "kvrocks":
                        assert (result, want) == difference, (args, result, want)
                    else:
                        assert result == want, (args, result, want)
                    if mutated is not None:
                        assert_indexes(actual, mutated)
                    return result

                check(("ZADD", key, "XX", 3, "missing"), mutated=key)
                assert actual.command("EXISTS", key) == (b":", 0)
                check(("ZADD", key, "NX", 1, b"\x00", 1, b"\xff", 0, b""), mutated=key)
                check(("ZADD", key, "NX", 2, b"\x00"), mutated=key)
                check(("ZADD", key, "XX", "GT", "CH", 8, b"\x00", 1, b"\xff", 9, "skip"), mutated=key)
                check(("ZADD", key, "LT", "CH", 4, b"\x00", 2, "new"), mutated=key)
                check(("ZADD", key, "CH", 8, b"\x00", 9, b"\x00"), difference=((b":", 2), (b":", 1)), mutated=key)
                for options in [("NX", "XX", 5, "invalid"), ("NX", "GT", 5, "invalid"),
                                ("GT", "LT", 5, "invalid"), ("INCR", 1, "invalid", 2, "bad")]:
                    assert check(("ZADD", key, *options), mutated=key)[0] == b"-"
                    assert actual.command("ZSCORE", key, "invalid") == (b"$", None)
                check(("ZADD", key, 40, "invalid", "NaN", "bad"), difference=(
                    (b"-", b"ERR value is not a valid float"), (b"-", b"ERR score is not a valid float"),
                ), mutated=key)
                assert actual.command("ZSCORE", key, "invalid") == (b"$", None)
                check(("ZADD", key, "XX", "INCR", 1, "missing"), mutated=key)
                check(("ZADD", key, "NX", "INCR", 0, b"\x00"), mutated=key)
                check(("ZADD", key, "GT", "INCR", -3, b"\x00"), mutated=key)
                check(("ZADD", key, "GT", "INCR", 3, b"\x00"), mutated=key)
                check(("ZADD", key, "LT", "INCR", -3, b"\x00"), mutated=key)
                check(("ZINCRBY", key, 0.1, "fraction"),
                      difference=((b"$", b"0.1"), (b"$", b"0.10000000000000001")), mutated=key)
                check(("ZINCRBY", key, 0.2, "fraction"), mutated=key)
                check(("ZINCRBY", key, "+inf", "top"), mutated=key)
                check(("ZINCRBY", key, "-inf", "top"), difference=(
                    (b"-", b"ERR resulting score is not a number (NaN)"),
                    (b"-", b"ERR Invalid argument: resulting score is not a number (NaN)"),
                ), mutated=key)
                check(("ZADD", key, 1, b"a", "-inf", "bottom"), mutated=key)
                check(("ZADD", lex, 0, b"", 0, b"\x00", 0, b"c", 0, b"\xff"), mutated=lex)
                check(("SET", "wrong", "value"))
                for proto in (2, 3):
                    for client in (actual, expected):
                        assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
                    for name in ("ZRANK", "ZREVRANK"):
                        check((name, key, b"\xff"))
                        check((name, key, b"\xff", "WITHSCORE"))
                        check((name, key, "absent", "WITHSCORE"))
                        check((name, "missing", "absent"))
                        check((name, key, b"\xff", "WITHSCORES"))
                        check((name, "wrong", "m"), difference=(wrong, kv_wrong))
                    check(("ZMSCORE", key, b"", "top", "missing", "bottom", "fraction", b"\x00"))
                    check(("ZMSCORE", "missing", b"m", b"n"))
                    check(("ZMSCORE", "wrong", "m"), difference=(wrong, kv_wrong))
                    check(("ZADD", "wrong", "INCR", 2, "m"), difference=(wrong, kv_wrong))
                    check(("ZINCRBY", "wrong", 2, "m"), difference=(wrong, kv_wrong))
                    check(("ZRANDMEMBER", "missing"))
                    check(("ZRANDMEMBER", "missing", 1))
                    check(("ZRANDMEMBER", key, 0, "WITHSCORES"))
                    check(("ZRANDMEMBER", key, 1, "unexpected"))
                    check(("ZRANDMEMBER", "wrong", 1), difference=(wrong, kv_wrong))
                    for args in [("ZCOUNT", key, "-inf", "(1"), ("ZCOUNT", key, "(1", "+inf"),
                                 ("ZCOUNT", key, 1, 1), ("ZCOUNT", key, 9, 8),
                                 ("ZCOUNT", "missing", 0, 1), ("ZLEXCOUNT", lex, "-", "+"),
                                 ("ZLEXCOUNT", lex, b"[\x00", b"(\xff"), ("ZLEXCOUNT", "missing", "-", "+")]:
                        check(args)
                    check(("ZCOUNT", "wrong", "-inf", "inf"), difference=(wrong, kv_wrong))
                    check(("ZLEXCOUNT", "wrong", "-", "+"), difference=(wrong, kv_wrong))
                    check(("ZCOUNT", key, "NaN", "inf"), difference=(
                        (b"-", b"ERR min or max is not a float"), (b"-", b"ERR the min isn't double"),
                    ))
                    check(("ZLEXCOUNT", lex, "a", "+"), difference=(
                        (b"-", b"ERR min or max not valid string range item"), (b"-", b"ERR the min is illegal"),
                    ))
                    check(("ZLEXCOUNT", lex, "+", "-"), difference=((b":", 0), (b"-", b"ERR min > max")))

                    for client in (actual, expected):
                        snapshot = dict(walk(client, key, score_tag=b"," if proto == 3 and server == "kvrocks" and client is expected else b"$"))
                        member = client.command("ZRANDMEMBER", key)
                        assert member[0] == b"$" and member[1] in snapshot
                        for count in (2, 40, -12):
                            tag, items = client.command("ZRANDMEMBER", key, count)
                            assert tag == b"*" and all(m[0] == b"$" and m[1] in snapshot for m in items)
                            assert len(items) == (min(count, len(snapshot)) if count > 0 else abs(count))
                            if count > 0:
                                assert len(items) == len(set(items))
                            tag, items = client.command("ZRANDMEMBER", key, count, "WITHSCORES")
                            assert tag == b"*"
                            if proto == 2 or (client is expected and server == "kvrocks"):
                                assert len(items) % 2 == 0
                                items = list(zip(items[::2], items[1::2]))
                            else:
                                assert all(pair[0] == b"*" for pair in items)
                                items = [pair[1] for pair in items]
                            assert len(items) == (min(count, len(snapshot)) if count > 0 else abs(count))
                            assert all(m[0] == b"$" and s[0] == (b"$" if proto == 2 else b",")
                                       and float(s[1]) == snapshot[m[1]] for m, s in items)
                            if count > 0:
                                assert len(items) == len({m for m, _ in items})

                    request = [("WATCH", key), ("MULTI",), ("ZADD", key, "NX", 17, "queued"),
                               ("ZINCRBY", key, 2, "queued"), ("ZMSCORE", key, "queued"), ("EXEC",)]
                    responses = []
                    for client in (actual, expected):
                        client.sock.sendall(b"".join(frame(*args) for args in request))
                        responses.append([client.reply() for _ in request])
                    assert responses[0] == responses[1], responses
                    assert responses[0][-1][0] == b"*", responses
                    for client in (actual, expected):
                        client.command("HELLO", 2)
                    assert_indexes(actual, key)
                with Client(addr) as peer:
                    assert actual.command("WATCH", key) == (b"+", b"OK")
                    assert peer.command("ZADD", key, "NX", 1, b"") == (b":", 0)
                    assert actual.command("MULTI") == (b"+", b"OK")
                    assert actual.command("ZCARD", key) == (b"+", b"QUEUED")
                    assert actual.command("EXEC")[1] is not None
                    assert actual.command("WATCH", key) == (b"+", b"OK")
                    assert peer.command("ZADD", key, "XX", "CH", 40, b"") == (b":", 1)
                    assert actual.command("MULTI") == (b"+", b"OK")
                    assert actual.command("ZCARD", key) == (b"+", b"QUEUED")
                    assert actual.command("EXEC") == (b"*", None)
                assert_indexes(actual, key)
                assert actual.command("ZRANDMEMBER", key, -4096)[0] == b"*"
                assert actual.command("ZRANDMEMBER", key, -4097)[0] == b"-"
                proc.kill()
                proc.wait()
            with daemon(data) as (_, addr), Client(addr) as client:
                for name in (key, lex):
                    assert_indexes(client, name)
        print(f"zsets members: {server} typed differential, sampled invariants, WATCH/EXEC and SIGKILL reopen passed")


def check_ranges():
    import tempfile

    from .runner import Client, daemon, frame, reference

    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
                def check(args, difference=None):
                    reply, want = actual.command(*args), expected.command(*args)
                    if difference is not None and server == "kvrocks":
                        assert (reply, want) == difference, (args, reply, want)
                    else:
                        assert reply == want, (args, reply, want)
                    return reply

                for proto in (2, 3):
                    for client in (actual, expected):
                        assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
                    z, lex, dst = (prefix + bytes([0, proto, 255]) for prefix in (b"score", b"lex", b"dst"))
                    check(("COMMAND", "GETKEYS", "ZRANGESTORE", dst, z, 0, -1), (
                        (b"*", [(b"$", dst), (b"$", z)]), (b"*", [(b"$", dst)]),
                    ))

                    def indexes(key):
                        # Index comparison uses RESP2 to compare both flat projections.
                        with Client(addr) as reader:
                            assert_indexes(reader, key)

                    check(("ZADD", z, "-inf", "low", 1, b"\x00", 1, b"\xff", 2, "c", 9, "d", "inf", "high"))
                    indexes(z)
                    check(("ZADD", lex, 0, b"", 0, b"a", 0, b"b", 0, b"c", 0, b"\xff"))
                    indexes(lex)
                    for args in [
                        ("ZRANGE", z, 0, -1, "REV", "WITHSCORES"),
                        ("ZRANGE", z, "(1", "+inf", "BYSCORE", "WITHSCORES"),
                        ("ZRANGE", z, "+inf", "(1", "BYSCORE", "REV", "LIMIT", 0, 3, "WITHSCORES"),
                        ("ZRANGE", z, "-inf", "+inf", "BYSCORE", "LIMIT", 1, -7),
                        ("ZRANGE", z, "-inf", "+inf", "BYSCORE", "LIMIT", 0, 0),
                        ("ZRANGE", z, 0, -1, "LIMIT", 0, 3),
                        ("ZRANGE", lex, "-", "+", "BYLEX", "WITHSCORES"),
                        ("ZRANGE", lex, "+", "(", "BYLEX", "REV", "LIMIT", 1, 3),
                        ("ZRANGE", lex, "(", "[b", "BYLEX"),
                        ("ZRANGE", lex, "[", "[", "BYLEX"),
                        ("ZRANGE", lex, b"[\xff", "+", "BYLEX"),
                        ("ZRANGEBYSCORE", z, "(1", "+inf", "WITHSCORES", "LIMIT", 0, 3),
                        ("ZREVRANGEBYSCORE", z, "+inf", "(1", "WITHSCORES", "LIMIT", 0, 3),
                        ("ZRANGEBYLEX", lex, "-", "+", "LIMIT", 1, 2),
                        ("ZREVRANGEBYLEX", lex, "+", "-", "LIMIT", 1, 2),
                        ("ZRANGEBYLEX", lex, "-", "+", "WITHSCORES"),
                        ("ZREVRANGE", z, 0, 1, "WITHSCORES"),
                        ("ZREVRANGE", z, -2, -1),
                        ("ZREVRANGE", z, 0, 1, "REV"),
                        ("ZRANGE", "missing", "0", "+inf", "BYSCORE"),
                        ("ZRANGEBYLEX", "missing", "-", "+"),
                    ]:
                        check(args)
                    check(("ZRANGE", z, "-inf", "+inf", "BYSCORE", "LIMIT", -1, 2), (
                        (b"*", []), (b"*", [(b"$", b"low"), (b"$", b"\x00")]),
                    ))
                    assert actual.command("ZRANGE", z, "-", "+", "BYLEX") == (
                        b"*", [(b"$", m) for m in (b"\x00", b"c", b"d", b"high", b"low", b"\xff")],
                    )
                    expected_mixed = (b"low", b"\x00", b"\xff", b"c", b"d", b"high") if server == "redis" else (
                        b"\x00", b"c", b"d", b"high", b"low", b"\xff",
                    )
                    assert expected.command("ZRANGE", z, "-", "+", "BYLEX") == (
                        b"*", [(b"$", m) for m in expected_mixed],
                    )
                    check(("SET", dst, "old", "PX", 30000))
                    check(("ZRANGESTORE", dst, z, 0, 1))
                    check(("PTTL", dst))
                    check(("ZRANGE", dst, 0, -1, "WITHSCORES"))
                    indexes(dst)
                    check(("ZRANGESTORE", z, z, "+inf", "(1", "BYSCORE", "REV", "LIMIT", 1, 2))
                    check(("ZRANGE", z, 0, -1, "WITHSCORES"))
                    indexes(z)
                    check(("ZRANGESTORE", dst, "missing", 0, 1))
                    check(("EXISTS", dst))
                    indexes(dst)
                    check(("ZRANGESTORE", dst, lex, "-", "+", "BYLEX", "WITHSCORES"))
                    check(("ZRANGESTORE", dst, lex, "(a", "[c", "BYLEX"))
                    indexes(dst)
                    check(("ZREMRANGEBYSCORE", z, "(2", "(9"))
                    indexes(z)
                    check(("ZREMRANGEBYRANK", z, -2, -1))
                    indexes(z)
                    check(("ZREMRANGEBYLEX", lex, "(a", "[c"))
                    indexes(lex)
                    check(("ZREMRANGEBYLEX", lex, "+", "-"), ((b":", 0), (b"-", b"ERR min > max")))
                    indexes(lex)
                    check(("ZREMRANGEBYSCORE", lex, "+inf", "-inf"), ((b":", 0), (b"-", b"ERR min > max")))
                    indexes(lex)
                    check(("SET", "wrong", "str"))
                    wrong = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
                    kv_wrong = (b"-", b"ERR Invalid argument: " + wrong[1])
                    for args in [("ZRANGESTORE", lex, "wrong", 0, 1), ("ZREMRANGEBYSCORE", "wrong", 0, 1),
                                 ("ZREMRANGEBYRANK", "wrong", 0, 1), ("ZREMRANGEBYLEX", "wrong", "-", "+"),
                                 ("ZRANGE", "wrong", 0, 1), ("ZRANGEBYSCORE", "wrong", 0, 1),
                                 ("ZRANGEBYLEX", "wrong", "-", "+")]:
                        check(args, (wrong, kv_wrong))
                    indexes(lex)

                    pipeline = [("WATCH", lex), ("MULTI",), ("ZRANGESTORE", dst, lex, "+", "-", "BYLEX", "REV"),
                                ("ZREMRANGEBYSCORE", lex, "-inf", "+inf"), ("ZRANGE", dst, 0, -1, "WITHSCORES"), ("EXEC",)]
                    replies = []
                    for client in (actual, expected):
                        client.sock.sendall(b"".join(frame(*args) for args in pipeline))
                        replies.append([client.reply() for _ in pipeline])
                    assert replies[0] == replies[1] and replies[0][-1][0] == b"*", replies
                    indexes(lex)
                    indexes(dst)

                for start in range(0, 4097, 500):
                    batch = [part for i in range(start, min(4097, start + 500)) for part in (i, f"m{i:04}")]
                    assert actual.command("ZADD", "bound", *batch) == (b":", len(batch) // 2)
                assert actual.command("ZADD", "bound-target", 5, "before") == (b":", 1)
                assert actual.command("ZCOUNT", "bound", "+inf", 10000) == (b":", 0)
                assert actual.command("ZRANGEBYSCORE", "bound", "+inf", 10000) == (b"*", [])
                assert actual.command("ZLEXCOUNT", "bound", "[zzz", "[yyy") == (b":", 0)
                assert actual.command("ZREMRANGEBYLEX", "bound", "[zzz", "[yyy") == (b":", 0)
                rejected = [("ZREMRANGEBYRANK", "bound", 0, -1), ("ZREMRANGEBYSCORE", "bound", "-inf", "+inf"),
                            ("ZREMRANGEBYLEX", "bound", "-", "+"), ("ZRANGESTORE", "bound-target", "bound", 0, -1)]
                for args in rejected:
                    assert actual.command("MULTI") == (b"+", b"OK")
                    assert actual.command(*args) == (b"+", b"QUEUED")
                    assert actual.command("EXEC")[1][0][0] == b"-", args
                    assert actual.command("ZCARD", "bound") == (b":", 4097)
                    assert actual.command("ZSCORE", "bound", "m4096") == (b",", 4096.0)
                    assert actual.command("ZSCORE", "bound-target", "before") == (b",", 5.0)
                assert actual.command("ZREMRANGEBYRANK", "bound", 0, 4095) == (b":", 4096)
                with Client(addr) as reader:
                    assert_indexes(reader, "bound")
                proc.kill()
                proc.wait()
            with daemon(data) as (_, addr), Client(addr) as client:
                for name in (dst, "bound", "bound-target"):
                    assert_indexes(client, name)
                assert client.command("ZSCORE", "bound", "m4096") == (b"$", b"4096")
        print(f"zsets ranges: {server} typed differential, limits with zero partial writes and SIGKILL reopen passed")


def check_pops():
    import tempfile

    from .runner import Client, daemon, frame, reference

    wrong = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
    kv_wrong = (b"-", b"ERR Invalid argument: " + wrong[1])
    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
                def check(args, *, difference=None, mutated=None):
                    reply, want = actual.command(*args), expected.command(*args)
                    if difference is not None and server == "kvrocks":
                        assert (reply, want) == difference, (args, reply, want)
                    else:
                        assert reply == want, (args, reply, want)
                    if mutated is not None:
                        with Client(addr) as reader:
                            assert_indexes(reader, mutated)
                    return reply

                for proto in (2, 3):
                    for client in (actual, expected):
                        assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
                    z = b"pop:\x00" + bytes([proto, 255])
                    check(("COMMAND", "GETKEYS", "ZMPOP", 2, "missing", z, "MIN", "COUNT", 2))
                    check(("ZADD", z, "-inf", b"", 1, b"\xff", 1, b"\x00", 2, "x", "+inf", "y"), mutated=z)
                    check(("ZPOPMAX", z), mutated=z)
                    check(("ZPOPMIN", z), mutated=z)
                    check(("ZPOPMAX", z, 0), mutated=z)
                    check(("ZPOPMIN", z, -1), mutated=z, difference=(
                        (b"-", b"ERR value is out of range, must be positive"), (b"*", []),
                    ))
                    check(("SET", "wrong", "x"))
                    check(("ZPOPMIN", "wrong"), difference=(wrong, kv_wrong))
                    check(("ZPOPMAX", "missing", 5))
                    check(("ZMPOP", 2, "missing", "wrong", "MAX", "COUNT", 2), difference=(wrong, kv_wrong))
                    check(("ZMPOP", 2, "missing", z, "MIN", "COUNT", 0), difference=(
                        (b"-", b"ERR count should be greater than 0"), (b"-", b"ERR out of numeric range"),
                    ), mutated=z)
                    check(("ZMPOP", 1, z, "NOT_A_DIRECTION"), mutated=z)
                    pair1 = [(b"$", b"x"), (b"$", b"2" ) if proto == 2 else (b",", 2.0)]
                    pair2 = [(b"$", b"\xff"), (b"$", b"1") if proto == 2 else (b",", 1.0)]
                    nested = (b"*", [(b"$", z), (b"*", [(b"*", pair1), (b"*", pair2)])])
                    flat = (b"*", [(b"$", z), (b"*", pair1 + pair2)])
                    check(("ZMPOP", 3, "missing", z, "wrong", "MAX", "COUNT", 2),
                          difference=(nested, flat), mutated=z)
                    score = (b"$", b"1") if proto == 2 else (b",", 1.0)
                    member = (b"$", b"\x00")
                    flat = (b"*", [member, score])
                    reply = (b"*", [(b"*", [member, score])]) if proto == 3 else flat
                    check(("ZPOPMIN", z, 9), difference=(reply, flat), mutated=z)
                    check(("ZMPOP", 2, "missing", z, "MIN"))
                    check(("EXISTS", z))
                    keep = b"pop-later:" + bytes([proto])
                    commands = [("WATCH", keep), ("MULTI",), ("ZADD", keep, 1, "discard", 9, "keep"),
                                ("ZPOPMIN", keep), ("ZCARD", keep), ("EXEC",)]
                    replies = []
                    for client in (actual, expected):
                        client.sock.sendall(b"".join(frame(*args) for args in commands))
                        replies.append([client.reply() for _ in commands])
                    assert replies[0] == replies[1] and replies[0][-1][0] == b"*", replies
                    with Client(addr) as reader:
                        assert_indexes(reader, keep)

                for i in range(4):
                    assert actual.command("ZADD", "reply-bound", i, bytes([i]) + b"x" * 700_000) == (b":", 1)
                assert actual.command("ZPOPMIN", "reply-bound", 4)[0] == b"-"
                assert actual.command("ZMPOP", 1, "reply-bound", "MAX", "COUNT", 4)[0] == b"-"
                assert actual.command("ZCARD", "reply-bound") == (b":", 4)
                assert actual.command("ZPOPMIN", "reply-bound", 2)[0] == b"*"
                assert actual.command("ZCARD", "reply-bound") == (b":", 2)
                proc.kill()
                proc.wait()
            with daemon(data) as (_, addr), Client(addr) as client:
                for name in (b"pop-later:\x02", b"pop-later:\x03", "reply-bound"):
                    assert_indexes(client, name)
        print(f"zsets pops: {server} typed differential, atomic reply bound and SIGKILL reopen passed")


def check_algebra():
    import tempfile

    from .runner import Client, daemon, frame, reference

    wrong = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
    kv_wrong = (b"-", b"ERR Invalid argument: " + wrong[1])
    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
                def check(args, *, difference=None, mutated=None, flat_scores=False):
                    reply, want = actual.command(*args), expected.command(*args)
                    if difference is not None and server == "kvrocks":
                        assert (reply, want) == difference, (args, reply, want)
                    elif flat_scores and server == "kvrocks":
                        assert reply[0] == want[0] == b"*"
                        assert all(pair[0] == b"*" for pair in reply[1])
                        assert [x for pair in reply[1] for x in pair[1]] == want[1], (args, reply, want)
                    else:
                        assert reply == want, (args, reply, want)
                    if mutated is not None:
                        with Client(addr) as reader:
                            assert_indexes(reader, mutated)
                    return reply

                for proto in (2, 3):
                    for client in (actual, expected):
                        assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
                    a, b, dst, plain = (name + bytes([0, proto, 255]) for name in (b"a", b"b", b"d", b"s"))
                    for name in ("ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD"):
                        check(("COMMAND", "GETKEYS", name, 2, a, b))
                    for name in ("ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"):
                        check(("COMMAND", "GETKEYS", name, dst, 2, a, b))
                    check(("ZADD", a, 1, b"\x00", 2, "b", "inf", "i", "-inf", "j", 4, b""), mutated=a)
                    check(("ZADD", b, 3, b"\x00", -2, "b", "-inf", "i", "inf", "j", 4, b"\xff"), mutated=b)
                    check(("SADD", plain, b"\x00", "b", b"\xff"))
                    check(("SET", "bad", "string"))
                    for args in [
                        ("ZINTER", 2, a, b, "WITHSCORES"),
                        ("ZUNION", 2, a, b, "WITHSCORES"),
                        ("ZDIFF", 2, a, b, "WITHSCORES"),
                        ("ZINTER", 2, a, b, "WEIGHTS", 0, -2, "AGGREGATE", "SUM", "WITHSCORES"),
                        ("ZUNION", 2, a, b, "AGGREGATE", "MAX", "WITHSCORES"),
                        ("ZUNION", 2, a, b, "WEIGHTS", "inf", "-inf", "AGGREGATE", "MIN", "WITHSCORES"),
                        ("ZUNION", 2, a, a, "WEIGHTS", 1, 2, "WITHSCORES"),
                        ("ZDIFF", 2, a, a),
                        ("ZUNION", 2, "missing", a),
                    ]:
                        check(args, flat_scores=proto == 3 and args[-1] == "WITHSCORES")
                    check(("ZUNION", 2, a, plain), difference=(
                        (b"*", [(b"$", m) for m in (b"j", b"\xff", b"\x00", b"b", b"", b"i")]), kv_wrong,
                    ))
                    check(("ZINTER", 2, a, plain), difference=(
                        (b"*", [(b"$", b"\x00"), (b"$", b"b")]), kv_wrong,
                    ))
                    check(("ZDIFF", 2, a, plain), difference=(
                        (b"*", [(b"$", b"j"), (b"$", b""), (b"$", b"i")]), kv_wrong,
                    ))
                    check(("ZINTERCARD", 2, a, plain), difference=((b":", 2), kv_wrong))
                    for args in [
                        ("ZINTERCARD", 2, a, b),
                        ("ZINTERCARD", 2, a, b, "LIMIT", 2),
                        ("ZINTERCARD", 2, a, b, "LIMIT", 0),
                        ("ZINTERCARD", 2, a, b, "LIMIT", -1),
                        ("ZINTERCARD", 2, a, "missing", "LIMIT", 1),
                    ]:
                        check(args)
                    for command in ("ZINTER", "ZDIFF"):
                        check((command, 2, "missing", "bad"), difference=(wrong, (b"*", [])))
                    check(("ZINTERCARD", 2, "missing", "bad"), difference=(wrong, (b":", 0)))
                    check(("SET", dst, "old", "PX", 30000))
                    check(("ZINTERSTORE", dst, 2, a, b, "WEIGHTS", 2, 1, "AGGREGATE", "MAX"), mutated=dst)
                    check(("PTTL", dst))
                    check(("ZRANGE", dst, 0, -1, "WITHSCORES"))
                    check(("ZDIFFSTORE", dst, 2, a, b), mutated=dst)
                    check(("ZRANGE", dst, 0, -1, "WITHSCORES"))
                    check(("ZDIFFSTORE", dst, 2, a, a), mutated=dst)
                    check(("EXISTS", dst))
                    check(("SET", dst, "old"))
                    check(("ZUNIONSTORE", dst, 2, a, "bad"), difference=(wrong, kv_wrong))
                    check(("GET", dst))
                    check(("ZUNIONSTORE", a, 2, a, b, "AGGREGATE", "MIN"), mutated=a)
                    check(("ZRANGE", a, 0, -1, "WITHSCORES"))
                    check(("ZUNION", 0, a), difference=(
                        (b"-", b"ERR at least 1 input key is needed for 'zunion' command"),
                        (b"-", b"ERR out of numeric range"),
                    ))
                    check(("ZUNION", 2, a), difference=((b"-", b"ERR syntax error"), (b"-", b"ERR no more item to parse")))
                    check(("ZUNION", 1, a, "AGGREGATE", "invalid"), difference=(
                        (b"-", b"ERR syntax error"), (b"-", b"ERR aggregate param error"),
                    ))
                    request = [("WATCH", dst), ("MULTI",), ("ZUNIONSTORE", dst, 2, a, b),
                               ("ZINTERCARD", 2, dst, a, "LIMIT", 1), ("EXEC",)]
                    replies = []
                    for client in (actual, expected):
                        client.sock.sendall(b"".join(frame(*args) for args in request))
                        replies.append([client.reply() for _ in request])
                    assert replies[0] == replies[1] and replies[0][-1][0] == b"*", replies
                    with Client(addr) as reader:
                        assert_indexes(reader, dst)

                for start in range(0, 4097, 500):
                    batch = [part for i in range(start, min(4097, start + 500)) for part in (i, f"m{i:04}")]
                    assert actual.command("ZADD", "bound-union", *batch) == (b":", len(batch) // 2)
                assert actual.command("ZADD", "bound-out", 1, "keep") == (b":", 1)
                assert actual.command("MULTI") == (b"+", b"OK")
                for command in ("ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"):
                    assert actual.command(command, "bound-out", 1, "bound-union") == (b"+", b"QUEUED")
                tag, replies = actual.command("EXEC")
                assert tag == b"*" and all(reply[0] == b"-" for reply in replies)
                assert actual.command("ZCARD", "bound-union") == (b":", 4097)
                assert actual.command("ZSCORE", "bound-out", "keep") == (b",", 1.0)
                assert actual.command("ZADD", "match", 1, "m4096") == (b":", 1)
                assert actual.command("ZINTERCARD", 2, "bound-union", "match", "LIMIT", 1) == (b":", 1)
                assert actual.command("ZINTERCARD", 2, "bound-union", "match", "LIMIT", 0) == (b":", 1)
                proc.kill()
                proc.wait()
            with daemon(data) as (_, addr), Client(addr) as client:
                for name in (a, b, dst, "bound-out"):
                    assert_indexes(client, name)
        print(f"zsets algebra: {server} typed differential, atomic work bounds and SIGKILL reopen passed")


def check_migration():
    import os
    import subprocess
    import tempfile
    import time

    from .runner import Client, ROOT, daemon, reference

    environment = {k: v for k, v in os.environ.items() if not k.startswith("KVSLATE_MIGRATE_")}

    def invoke(mode, *addresses, expected=None):
        result = subprocess.run(
            [ROOT / "target/debug/kvslate-migrate", mode, *(f"{host}:{port}" for host, port in addresses)],
            check=False, env=environment, text=True, capture_output=True, timeout=120,
        )
        if expected is None:
            assert result.returncode == 0, (result.stdout, result.stderr)
        else:
            assert result.returncode != 0 and expected in result.stdout + result.stderr, (result.stdout, result.stderr)
        return result.stdout

    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as source, Client(source) as initial:
            rich = b"\x00rich\xff"
            large = b"\x00large\xff"
            assert initial.command("ZADD", rich, "inf", b"", "-inf", b"\xff\x00", "1e-310", b"\x00close",
                                   "0.30000000000000004", b"fraction", -0.0, b"zero") == (b":", 5)
            for start in range(0, 1100, 300):
                stop = min(start + 300, 1100)
                args = [part for i in range(start, stop) for part in (i // 3, i.to_bytes(2, "big") + b"\x00")]
                assert initial.command("ZADD", large, *args) == (b":", stop - start)
            absolute = time.time_ns() // 1_000_000 + 60_000
            assert initial.command("PEXPIREAT", rich, absolute) == (b":", 1)
            observed_deadline = initial.command("PEXPIRETIME", rich)
            assert 0 <= absolute - observed_deadline[1] < 1000
            assert "zsets: 2" in invoke("inspect", source)

            with daemon(data) as (proc, target), Client(target) as output:
                invoke("copy", source, target)
                assert "matched: 2" in invoke("verify", source, target)
                for key in (large, rich):
                    assert sorted(walk(output, key)) == sorted(walk(initial, key))
                    assert_indexes(output, key)
                assert output.command("PEXPIRETIME", rich) == observed_deadline
                proc.kill()
                proc.wait()

            with daemon(data) as (_, target), Client(target) as output:
                assert "matched: 2" in invoke("verify", source, target)
                assert_indexes(output, large)
                assert_indexes(output, rich)
                assert output.command("PEXPIRETIME", rich) == observed_deadline
                assert output.command("ZADD", rich, "0.3", b"fraction") == (b":", 0)
                assert "mismatched: 1" in invoke("verify", source, target, expected="inventories differ")
                assert output.command("ZADD", rich, "0.30000000000000004", b"fraction") == (b":", 0)
                assert output.command("ZREM", rich, b"\xff\x00") == (b":", 1)
                assert output.command("ZADD", rich, "-inf", b"\xff\x01") == (b":", 1)
                assert "mismatched: 1" in invoke("verify", source, target, expected="inventories differ")
                assert_indexes(output, rich)
            for start in range(1100, 4097, 500):
                stop = min(start + 500, 4097)
                args = [part for i in range(start, stop) for part in (i, i.to_bytes(2, "big") + b"\x00")]
                assert initial.command("ZADD", large, *args) == (b":", stop - start)
            with tempfile.TemporaryDirectory() as fresh, daemon(fresh) as (_, target), Client(target) as output:
                report = invoke("copy", source, target, expected="outside the migration contract")
                assert "oversize_collections: 1" in report
                assert scan_page(output.command("ZSCAN", large, 0)) == (b"0", [])
                assert output.command("EXISTS", rich, large) == (b":", 0)
        print(f"zsets migration: {server} inspect, batched copy, exact verify, mismatch detection and SIGKILL reopen passed")


def check_geo():
    import math
    import tempfile

    from .runner import Client, daemon, frame, reference

    wrong = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
    kv_wrong = (b"-", b"ERR Invalid argument: " + wrong[1])
    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (proc, addr), Client(addr) as actual, Client(ref) as expected:
                def check(args, *, difference=None, mutated=None):
                    reply, want = actual.command(*args), expected.command(*args)
                    if difference is not None and server == "kvrocks":
                        assert (reply, want) == difference, (args, reply, want)
                    else:
                        assert reply == want, (args, reply, want)
                    if mutated is not None:
                        with Client(addr) as reader:
                            assert_indexes(reader, mutated)
                    return reply

                def coordinates(actual_fields, ref_fields):
                    assert len(actual_fields) == len(ref_fields) == 2
                    tag = b"$" if proto == 2 else b","
                    for a, b in zip(actual_fields, ref_fields):
                        assert a[0] == b[0] == tag and math.isclose(float(a[1]), float(b[1]), rel_tol=1e-14, abs_tol=1e-14), (a, b)

                def distance(actual_field, ref_field):
                    want_tag = b"," if server == "kvrocks" and proto == 3 else b"$"
                    assert actual_field[0] == b"$" and ref_field[0] == want_tag, (actual_field, ref_field)
                    assert abs(float(actual_field[1]) - float(ref_field[1])) <= 0.000050001, (actual_field, ref_field)

                def full_search(args):
                    reply, want = actual.command(*args), expected.command(*args)
                    assert reply[0] == want[0] == b"*" and len(reply[1]) == len(want[1]), (args, reply, want)
                    for (a_tag, a), (b_tag, b) in zip(reply[1], want[1]):
                        assert a_tag == b_tag == b"*" and len(a) == len(b) == 4, (a, b)
                        assert a[0] == b[0] and a[0][0] == b"$", (a, b)
                        distance(a[1], b[1])
                        hash_tag = (b"$" if proto == 2 else b",") if server == "kvrocks" else b":"
                        assert a[2][0] == b":" and b[2][0] == hash_tag and a[2][1] == int(b[2][1]), (a, b)
                        assert a[3][0] == b[3][0] == b"*", (a, b)
                        coordinates(a[3][1], b[3][1])

                def stored_distances(key):
                    with Client(addr) as reader:
                        assert_indexes(reader, key)
                    a, b = (client.command("ZRANGE", key, 0, -1, "WITHSCORES") for client in (actual, expected))
                    assert a[0] == b[0] == b"*", (a, b)
                    if proto == 3:
                        assert all(pair[0] == b"*" for pair in a[1] + b[1]), (a, b)
                        a, b = ([x for pair in reply[1] for x in pair[1]] for reply in (a, b))
                    else:
                        a, b = a[1], b[1]
                    assert a[::2] == b[::2] and len(a) == 4, (a, b)
                    for field, ref_field in zip(a[1::2], b[1::2]):
                        assert field[0] == ref_field[0] == (b"$" if proto == 2 else b",")
                        assert math.isclose(float(field[1]), float(ref_field[1]), abs_tol=1e-11), (field, ref_field)

                for proto in (2, 3):
                    for client in (actual, expected):
                        assert client.command("HELLO", proto)[0] == (b"%" if proto == 3 else b"*")
                    key, dst, ends, tie = (name + bytes([0, proto, 255]) for name in (b"geo", b"out", b"edge", b"tie"))
                    check(("COMMAND", "GETKEYS", "GEORADIUS", key, 0, 0, 1, "km", "STORE", dst))
                    check(("COMMAND", "GETKEYS", "GEORADIUSBYMEMBER", key, "m", 1, "km", "STOREDIST", dst))
                    check(("COMMAND", "GETKEYS", "GEOSEARCHSTORE", dst, key, "FROMMEMBER", "m", "BYRADIUS", 1, "km"))
                    check(("GEOADD", key, 13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania", 12.496366, 41.902782, b"Rome\x00"), mutated=key)
                    check(("GEOADD", key, "NX", 0, 0, "Palermo"), difference=(
                        (b":", 0), (b"-", b"ERR wrong number of arguments"),
                    ), mutated=key)
                    check(("GEOADD", key, "XX", "CH", 14, 37, "missing"), difference=(
                        (b":", 0), (b"-", b"ERR wrong number of arguments"),
                    ), mutated=key)
                    check(("GEOADD", key, "NX", "XX", 0, 0, "n"), difference=(
                        (b"-", b"ERR syntax error"), (b"-", b"ERR wrong number of arguments"),
                    ), mutated=key)
                    check(("GEOADD", key, 0, 0, "partial", 181, 0, "bad"), mutated=key)
                    assert actual.command("ZRANK", key, "partial")[1] is None
                    check(("GEOADD", ends, 180, 85.05112878, "max", -180, -85.05112878, "min",
                           180, 0, "e", -180, 0, "w", 0, 85.05112878, "n"), mutated=ends)
                    check(("ZRANGE", ends, 0, -1, "WITHSCORES"))
                    check(("GEOHASH", ends, "max", "min", "e", "w", "n"))
                    check(("GEOHASH", key, "Palermo", "Catania", b"Rome\x00", "missing"))
                    options_key = b"geo-options" + bytes([proto])
                    check(("GEOADD", options_key, 0, 0, "move"), mutated=options_key)
                    check(("GEOADD", options_key, "XX", "CH", 1, 1, "move"), difference=(
                        (b":", 1), (b"-", b"ERR wrong number of arguments"),
                    ), mutated=options_key)
                    check(("GEOADD", options_key, "NX", 2, 2, "new"), difference=(
                        (b":", 1), (b"-", b"ERR wrong number of arguments"),
                    ), mutated=options_key)
                    bad_scores = b"non-geo-scores" + bytes([proto])
                    check(("ZADD", bad_scores, -1, "negative", "+inf", "infinite", 18014398509481984, "too-large"), mutated=bad_scores)
                    for client in (actual, expected):
                        tag, points = client.command("GEOPOS", bad_scores, "negative", "infinite", "too-large")
                        assert tag == b"*" and len(points) == 3
                        if client is actual:
                            assert points == [(b"*" if proto == 2 else b"_", None)] * 3, points
                        else:
                            assert all(tag == b"*" and len(point) == 2 for tag, point in points), points

                    for args in [
                        ("GEOPOS", ends, "max", "min", "e", "w", "n"),
                        ("GEOPOS", key, "Palermo", "Catania", "missing"),
                        ("GEOPOS", "missing", "missing"),
                    ]:
                        reply, want = actual.command(*args), expected.command(*args)
                        assert reply[0] == want[0] == b"*" and len(reply[1]) == len(want[1]), (reply, want)
                        for (a_tag, a), (b_tag, b) in zip(reply[1], want[1]):
                            if a is None:
                                assert b is None and a_tag == (b"*" if proto == 2 else b"_")
                                assert b_tag == ((b"$" if server == "kvrocks" else b"*") if proto == 2 else b"_")
                            else:
                                assert a_tag == b_tag == b"*"
                                coordinates(a, b)
                    for unit in ((), ("m",), ("km",), ("FT",), ("mi",)):
                        command = ("GEODIST", key, "Palermo", "Catania", *unit)
                        distance(actual.command(*command), expected.command(*command))
                    check(("GEODIST", key, "Palermo", "missing", "km"))
                    check(("GEODIST", key, "Palermo", "Catania", "hours"))
                    full_search(("GEORADIUS", key, 15, 37, 200, "km", "WITHDIST", "WITHHASH", "WITHCOORD", "ASC"))
                    full_search(("GEORADIUSBYMEMBER_RO", key, "Palermo", 200, "km", "WITHDIST", "WITHHASH", "WITHCOORD", "ASC"))
                    full_search(("GEOSEARCH", key, "FROMMEMBER", "Palermo", "BYBOX", 400, 200, "km",
                                 "WITHDIST", "WITHHASH", "WITHCOORD", "ASC"))
                    check(("GEORADIUS_RO", key, 15, 37, 200, "km", "DESC", "COUNT", 2))
                    check(("GEORADIUSBYMEMBER", key, "Palermo", 200, "km", "ASC"))
                    check(("GEOSEARCH", key, "FROMLONLAT", 15, 37, "BYRADIUS", 200, "km", "COUNT", 1), difference=(
                        (b"*", [(b"$", b"Catania")]), (b"*", [(b"$", b"Palermo")]),
                    ))
                    check(("GEOSEARCH", key, "FROMLONLAT", 15, 37, "BYRADIUS", 200, "km", "COUNT", 2, "ANY"), difference=(
                        (b"*", [(b"$", b"Palermo"), (b"$", b"Catania")]), (b"-", b"ERR Invalid argument given"),
                    ))
                    check(("GEOSEARCH", key, "FROMLONLAT", 15, 37, "BYRADIUS", 200, "km", "COUNT", 0), difference=(
                        (b"-", b"ERR COUNT must be > 0"), (b"-", b"ERR out of numeric range"),
                    ))
                    check(("GEORADIUSBYMEMBER", "missing", "missing", 200, "km"))
                    check(("GEORADIUSBYMEMBER", key, "missing", 200, "km"), difference=(
                        (b"-", b"ERR could not decode requested zset member"), (b"-", b"ERR Invalid argument: could not decode requested zset member"),
                    ))
                    check(("GEORADIUS_RO", key, 15, 37, 200, "km", "STORE", dst))
                    check(("GEORADIUSBYMEMBER_RO", key, "Palermo", 200, "km", "STOREDIST", dst))
                    check(("GEORADIUS", key, 15, 37, 200, "km", "STORE", dst, "WITHCOORD"), difference=(
                        (b"-", b"ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options"),
                        (b"-", b"ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORDS options"),
                    ))
                    check(("SET", dst, "old", "PX", 30000))
                    check(("GEORADIUS", key, 15, 37, 200, "km", "STORE", dst), mutated=dst)
                    check(("PTTL", dst))
                    check(("ZRANGE", dst, 0, -1, "WITHSCORES"))
                    check(("GEORADIUSBYMEMBER", key, "Palermo", 200, "km", "STOREDIST", dst), mutated=dst)
                    stored_distances(dst)
                    check(("GEOSEARCHSTORE", dst, key, "FROMMEMBER", "Palermo", "BYRADIUS", 200, "km", "STOREDIST", "COUNT", 2), mutated=dst)
                    stored_distances(dst)
                    check(("GEOSEARCHSTORE", dst, "missing", "FROMMEMBER", "Palermo", "BYRADIUS", 200, "km"), mutated=dst)
                    check(("EXISTS", dst))
                    check(("SET", "wrong", "v"))
                    for args in [
                        ("GEOADD", "wrong", 0, 0, "m"), ("GEOPOS", "wrong", "m"), ("GEOHASH", "wrong", "m"),
                        ("GEODIST", "wrong", "a", "m"), ("GEORADIUS", "wrong", 0, 0, 20, "km"),
                        ("GEORADIUSBYMEMBER_RO", "wrong", "m", 2, "mi"),
                        ("GEOSEARCH", "wrong", "FROMLONLAT", 0, 0, "BYRADIUS", 20, "km"),
                        ("GEOSEARCHSTORE", dst, "wrong", "FROMLONLAT", 0, 0, "BYRADIUS", 20, "km"),
                    ]:
                        check(args, difference=(wrong, kv_wrong))
                    check(("GEOADD", tie, 0, 0, b"\xff", 0, 0, b"\x00", 0.5, 0, "c", 1, 0, "d"), mutated=tie)
                    check(("GEOSEARCH", tie, "FROMMEMBER", b"\x00", "BYRADIUS", 1000, "km", "ASC"))
                    request = [("WATCH", key), ("MULTI",), ("GEOSEARCHSTORE", key, key, "FROMLONLAT", 15, 37,
                               "BYRADIUS", 200, "km"), ("GEOHASH", key, b"Rome\x00", "Palermo"), ("EXEC",)]
                    replies = []
                    for client in (actual, expected):
                        client.sock.sendall(b"".join(frame(*args) for args in request))
                        replies.append([client.reply() for _ in request])
                    assert replies[0] == replies[1] and replies[0][-1][0] == b"*", replies
                    with Client(addr) as reader:
                        assert_indexes(reader, key)
                for start in range(0, 4097, 300):
                    args = [part for i in range(start, min(start + 300, 4097)) for part in (0, 0, f"m{i:04}")]
                    assert actual.command("GEOADD", "geo-bound", *args) == (b":", len(args) // 3)
                assert actual.command("ZADD", "geo-target", 1, "keep") == (b":", 1)
                assert actual.command("GEOSEARCHSTORE", "geo-target", "geo-bound", "FROMLONLAT", 0, 0,
                                      "BYRADIUS", 10, "km")[0] == b"-"
                assert actual.command("ZSCORE", "geo-target", "keep") == (b",", 1.0)
                assert actual.command("GEOSEARCH", "geo-bound", "FROMLONLAT", 0, 0, "BYRADIUS", 10,
                                      "km", "COUNT", 1, "ANY") == (b"*", [(b"$", b"m0000")])
                proc.kill()
                proc.wait()
            with daemon(data) as (_, addr), Client(addr) as client:
                for name in (key, ends, tie, "geo-target"):
                    assert_indexes(client, name)
        print(f"zsets geo: {server} typed differential, exact hashes, distance tolerances and SIGKILL reopen passed")


def blocking_zsets(address, server, protocol):
    rocks = server == "kvrocks"
    a, b, bad = (f"zblock:{protocol}:{name}".encode() for name in ("a", "b", "bad"))
    array = lambda *parts: (b"*", list(parts))
    bulk = lambda value: (b"$", value)
    score = lambda value: (b",", float(value)) if protocol == 3 else bulk(str(value).encode())
    def multi(key, *items):
        pairs = [(bulk(member), score(value)) for member, value in items]
        return array(bulk(key), array(*(part for pair in pairs for part in pair))
                     if rocks else array(*(array(*pair) for pair in pairs)))

    with Client(address) as first, Client(address) as second, Client(address) as producer:
        for client in (first, second, producer):
            client.command("HELLO", protocol)
        producer.command("DEL", a, b, bad)
        producer.command("ZADD", a, 1.25, b"a\x00", 3, "end")
        producer.command("ZADD", b, 5, "first", 6, b"last\xff")
        assert first.command("BZPOPMIN", a, b, 1) == array(bulk(a), bulk(b"a\x00"), score(1.25))
        assert first.command("BZPOPMAX", a, b, 1) == array(bulk(a), bulk(b"end"), score(3))
        assert first.command("BZMPOP", 1, 2, a, b, "MAX", "COUNT", 2) == multi(b, (b"last\xff", 6), (b"first", 5))
        producer.command("SET", bad, "wrong")
        assert first.command("BZPOPMIN", bad, b, 1) == wrong_type(server)
        assert first.command("BZPOPMAX", bad, b, 1) == wrong_type(server)
        assert first.command("BZMPOP", 1, 2, bad, b, "MIN") == wrong_type(server)
        assert first.command("BZPOPMIN", a, ".01") == null(protocol)
        assert first.command("BZPOPMAX", a, "1e-2") == null(protocol)
        assert first.command("BZMPOP", ".01", 1, a, "MIN") == null(protocol, rocks)
        assert first.command("WATCH", a) == OK
        assert first.command("MULTI") == OK
        assert first.command("BZPOPMIN", a, 0) == QUEUED
        assert first.command("BZPOPMAX", a, 0) == QUEUED
        assert first.command("BZMPOP", 0, 1, a, "MAX") == QUEUED
        assert first.command("EXEC") == array(null(protocol), null(protocol), null(protocol, rocks))
        assert first.command("WATCH", a) == OK
        assert first.command("MULTI") == OK
        assert first.command("BZPOPMAX", a, 0) == QUEUED
        producer.command("ZADD", a, 1, "watched")
        assert first.command("EXEC") == null(protocol, rocks)
        assert producer.command("ZREM", a, "watched") == (b":", 1)
        parked(first, ("BZPOPMIN", a, b, 0), ("ECHO", "next"))
        parked(second, ("BZPOPMAX", b, a, 0))
        assert producer.command("ZADD", b, 1, "one", 2, "two") == (b":", 2)
        assert first.reply() == array(bulk(b), bulk(b"one"), score(1))
        assert first.reply() == bulk(b"next")
        assert second.reply() == array(bulk(b), bulk(b"two"), score(2))
        parked(first, ("BZMPOP", 0, 2, b, a, "MIN", "COUNT", 2))
        assert producer.command("ZADD", a, 1, "one", 2, "two") == (b":", 2)
        assert first.reply() == multi(a, (b"one", 1), (b"two", 2))
        with Client(address) as gone:
            parked(gone, ("BZPOPMAX", a, 0))
        parked(second, ("BZPOPMAX", a, 0))
        producer.command("ZADD", a, 3, "connected")
        assert second.reply() == array(bulk(a), bulk(b"connected"), score(3))


def check_blocking_zsets():
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        for protocol in (2, 3):
            blocking_zsets(address, "kvslate", protocol)
        for server in ("redis", "kvrocks"):
            with reference(server) as endpoint:
                for protocol in (2, 3):
                    blocking_zsets(endpoint, server, protocol)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (writer, address), Client(address) as peer, Client(address) as waiter:
            for offset in range(0, 4097, 250):
                pairs = [part for i in range(offset, min(offset + 250, 4097)) for part in (i, f"m{i:04}")]
                peer.command("ZADD", "big", *pairs)
            assert peer.command("BZMPOP", 1, 1, "big", "MIN", "COUNT", 4097)[0] == b"-"
            assert peer.command("ZCARD", "big") == (b":", 4097)
            assert peer.command("ZADD", "small", 1, "consumed", 2, "keep") == (b":", 2)
            assert peer.command("BZPOPMIN", "small", 1)[1][1] == (b"$", b"consumed")
            parked(waiter, ("BZPOPMIN", "absent", 0))
            writer.kill()
            writer.wait()
            assert waiter.sock.recv(1) == b""
        with daemon(data) as (_, address), Client(address) as peer:
            assert peer.command("ZCARD", "big") == (b":", 4097)
            assert peer.command("ZSCORE", "small", "consumed") == (b"$", None)
            assert peer.command("ZSCORE", "small", "keep") == (b"$", b"2")
            assert peer.command("BZPOPMIN", "absent", ".01") == null(2)
    print("blocking sorted sets: both pins and protocols, FIFO, EXEC, limits and SIGKILL passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--blocking"]:
        check_blocking_zsets()
    else:
        check_scans()
        check_members()
        check_ranges()
        check_pops()
        check_algebra()
        check_migration()
        check_geo()
        check_blocking_zsets()

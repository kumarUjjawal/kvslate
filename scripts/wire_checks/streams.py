import select
import sys
import tempfile

from .waiters import QUEUED, null as wait_null, parked

from wire_checks.runner import Client, compare, daemon, frame, reference


def bulk(value):
    return b"$", value.encode() if isinstance(value, str) else value


def array(*items):
    return b"*", list(items)


def entry(id, *fields):
    return array(bulk(id), array(*(bulk(field) for field in fields)))


def check(client, expected, *args):
    result = client.command(*args)
    assert result == expected, (args[:4], result, expected)


ZERO = (b":", 0)
OK = (b"+", b"OK")
WRONG_TYPE = (b"-", b"WRONGTYPE Operation against a key holding the wrong kind of value")
WORK_LIMIT = (b"-", b"ERR Kvslate stream operation exceeds its work limit")
REPLY_LIMIT = (b"-", b"ERR Kvslate response exceeds its size limit")
LIMIT_SYNTAX = (b"-", b"ERR syntax error, LIMIT cannot be used without the special ~ option")


def append_and_range(actual, expected, server, proto):
    stream = b"events\x00\xff"
    vectors = [
        ("XLEN", "missing"),
        ("XRANGE", "missing", "-", "+"),
        ("XREVRANGE", "missing", "+", "-"),
        ("XTRIM", "missing", "MAXLEN", 0),
        ("XADD", "missing", "NOMKSTREAM", "1-0", "a", "1"),
        ("XADD", stream, "0-*", b"f\0", b"v\xff", b"f\0", b"", b"", b"\0"),
        ("XADD", stream, "1", "x", "y"),
        ("XADD", stream, "1-*", "x", "z"),
        ("XADD", stream, "3-100", "x", "w"),
        ("XADD", stream, "NOMKSTREAM", "256-0", "x", "q"),
        ("XLEN", stream),
        ("XRANGE", stream, "-", "+"),
        ("XRANGE", stream, "1", "1"),
        ("XRANGE", stream, "(1-0", "(256-0"),
        ("XRANGE", stream, "+", "-"),
        ("XRANGE", stream, "-", "+", "COUNT", 2),
        ("XREVRANGE", stream, "+", "-", "COUNT", 2),
        ("XREVRANGE", stream, "1", "1"),
        ("XREVRANGE", stream, "(3-100", "(0-1"),
        ("XTRIM", stream, "MINID", "=", "1-0"),
        ("XADD", stream, "MAXLEN", "=", 2, "257-1", "f", "v"),
        ("XRANGE", stream, "-", "+"),
        ("XTRIM", stream, "MAXLEN", 1),
        ("XADD", stream, "MINID", "256", "258-0", "x", "t"),
        ("XADD", stream, "MAXLEN", 0, "259-0", "f", "v"),
        ("XLEN", stream),
        ("TYPE", stream),
        ("XADD", stream, "MINID", "=", "300-0", "260-1", "f", "v"),
        ("XRANGE", stream, "-", "+"),
        ("XADD", "future", "9000000000000-18446744073709551615", "f", "v"),
        ("XADD", "future", "*", "f", "v"),
        ("XRANGE", "future", "-", "+"),
        ("SET", "str", "v"),
    ]
    compare(actual, expected, vectors)
    for args in [
        ("XADD", "str", "*", "f", "v"), ("XLEN", "str"),
        ("XRANGE", "str", "-", "+"), ("XREVRANGE", "str", "+", "-"),
        ("XTRIM", "str", "MINID", 0),
    ]:
        check(actual, WRONG_TYPE, *args)
        error = expected.command(*args)
        assert error == (WRONG_TYPE if server == "redis" else (
            b"-", b"ERR Invalid argument: " + WRONG_TYPE[1]
        )), error
    for args in [("XRANGE", stream, "-", "+", "COUNT", 0),
                 ("XREVRANGE", stream, "+", "-", "COUNT", 0)]:
        check(actual, (b"$", None) if proto == 2 else (b"_", None), *args)
        check(expected, (b"*", None) if proto == 2 and server == "redis" else (
            (b"$", None) if proto == 2 else (b"_", None)
        ), *args)
    for args, message in [
        (("XADD", stream, "0-0", "f", "v"),
         b"The ID specified in XADD must be greater than 0-0"),
        (("XADD", stream, "260-1", "f", "v"),
         b"The ID specified in XADD is equal or smaller than the target stream top item"),
    ]:
        check(actual, (b"-", b"ERR " + message), *args)
        prefix = b"ERR " if server == "redis" else b"ERR Invalid argument: "
        check(expected, (b"-", prefix + message), *args)
    invalid_id = (b"-", b"ERR Invalid stream ID specified as stream command argument")
    for token in ("-1-0", "x", "18446744073709551616-0", "1-18446744073709551616"):
        args = ("XADD", stream, token, "f", "v")
        check(actual, invalid_id, *args)
        check(expected, invalid_id, *args)
    compare(actual, expected, [("XRANGE", stream, "-", "+")])
    for direction, count in [("+", 2), ("-", 0)]:
        args = ("XLEN", "future", "9000000000000", direction)
        check(actual, (b":", count), *args)
        check(expected, (b":", count) if server == "kvrocks" else (
            b"-", b"ERR wrong number of arguments for 'xlen' command"
        ), *args)


def id_generation(actual, expected, server):
    def time_ms(client):
        tag, parts = client.command("TIME")
        assert tag == b"*" and [field[0] for field in parts] == [b"$", b"$"]
        return int(parts[0][1]) * 1000 + int(parts[1][1]) // 1000

    for c in (actual, expected):
        start = time_ms(c)
        results = [c.command("XADD", "clock-stream", "*", "f", "v") for _ in range(2)]
        end = time_ms(c)
        assert all(tag == b"$" for tag, _ in results)
        first, second = [tuple(map(int, value.split(b"-"))) for _, value in results]
        assert start <= first[0] <= second[0] <= end and first < second
        check(c, bulk("9000000000000-18446744073709551615"),
              "XADD", "id-overflow", "9000000000000-18446744073709551615", "f", "v")
        check(c, (b"-", b"ERR Invalid argument: Elements are too large to be stored")
              if c is expected and server == "kvrocks" else
              (b"-", b"ERR The ID specified in XADD is equal or smaller than the target stream top item"),
              "XADD", "id-overflow", "9000000000000-*", "f", "v")
        max_half = "18446744073709551615"
        check(c, bulk(max_half + "-" + max_half),
              "XADD", "id-overflow", max_half + "-" + max_half, "x", "y")
        if c is expected and server == "kvrocks":
            check(c, bulk("0-0"), "XADD", "id-overflow", "*", "f", "v")
        else:
            check(c, (b"-", b"ERR The stream has exhausted the last possible ID, unable to add more items"),
                  "XADD", "id-overflow", "*", "f", "v")
            check(c, array(entry(max_half + "-" + max_half, "x", "y")),
                  "XRANGE", "id-overflow", max_half, "+")


def trims(actual, expected, server):
    # A small Redis stream packs these entries into one node. Kvrocks trims rows.
    for kind, threshold in [("MAXLEN", 2), ("MINID", "2-0")]:
        for connection in (actual, expected):
            for seq in range(1, 4):
                check(connection, bulk(f"{seq}-0"), "XADD", kind, f"{seq}-0", "f", "v")
        check(actual, (b":", 1), "XTRIM", kind, kind, "~", threshold)
        check(expected, (b":", int(server == "kvrocks")), "XTRIM", kind, kind, "~", threshold)
        # Zero threshold/id endpoints, both LIMIT values, and exact-form rejection.
        for key, strategy, target in [
            (kind, "MAXLEN", 0), (kind, "MINID", "99-0")
        ]:
            args = ("XTRIM", key, strategy, "~", target, "LIMIT", 1)
            check(actual, (b":", 1), *args)
            check(expected, LIMIT_SYNTAX if server == "kvrocks" else ZERO, *args)
        args = ("XTRIM", kind, "MAXLEN", "~", 0, "LIMIT", 0)
        check(actual, ZERO, *args)
        check(expected, LIMIT_SYNTAX if server == "kvrocks" else (b":", 3), *args)
        for connection in (actual, expected):
            check(connection, LIMIT_SYNTAX, "XTRIM", kind, "MAXLEN", "=", 0, "LIMIT", 1)
    for strategy, target in [("MAXLEN", 0), ("MINID", "99-0")]:
        key = "add-limit-" + strategy
        check(actual, bulk("1-0"), "XADD", key, strategy, "~", target, "LIMIT", 1, "1-0", "f", "v")
        check(expected, LIMIT_SYNTAX if server == "kvrocks" else bulk("1-0"),
              "XADD", key, strategy, "~", target, "LIMIT", 1, "1-0", "f", "v")
        check(actual, ZERO, "XLEN", key)
        args = ("XADD", key, strategy, "~", target, "LIMIT", 0, "2-0", "f", "v")
        check(actual, bulk("2-0"), *args)
        check(expected, LIMIT_SYNTAX if server == "kvrocks" else bulk("2-0"), *args)
        for connection in (actual, expected):
            check(connection, bulk("3-0"), "XADD", key, strategy, "~", target, "3-0", "f", "v")
            check(connection, ZERO, "XLEN", key)
    args = ("XADD", "bad-limit", "MAXLEN", "~", 1, "LIMIT", -1, "1", "f", "v")
    check(actual, (b"-", b"ERR The LIMIT argument must be >= 0."), *args)
    check(expected, LIMIT_SYNTAX if server == "kvrocks" else (
        b"-", b"ERR The LIMIT argument must be >= 0."
    ), *args)


def info_fields(reply):
    if reply[0] == b"%":
        return dict(reply[1])
    assert reply[0] == b"*" and reply[1] is not None
    return dict(zip(reply[1][::2], reply[1][1::2]))


def metadata_commands(actual, expected, server, proto):
    k = b"meta\xff\0"
    vectors = [("XDEL", "absent", "1-0"), ("XINFO", "STREAM", "absent")]
    for seq in range(1, 4):
        vectors.append(("XADD", k, f"{seq}-0", b"f\0", bytes([seq, 255])))
    vectors.extend([
        ("XDEL", k, "1-0", "4-0"),
        ("XDEL", k, "1"),
        ("XSETID", k, "5", "MAXDELETEDID", "4", "ENTRIESADDED", 5),
    ])
    compare(actual, expected, vectors)
    entries = [entry(f"{seq}-0", b"f\0", bytes([seq, 255])) for seq in (2, 3)]
    for opts, detail in [
        ((), [(bulk("first-entry"), entries[0]), (bulk("last-entry"), entries[1])]),
        (("FULL",), [(bulk("entries"), array(*entries))]),
        (("FULL", "COUNT", 0), [(bulk("entries"), array(*entries))]),
        (("FULL", "COUNT", 1), [(bulk("entries"), array(entries[0]))]),
    ]:
        args = ("XINFO", "STREAM", k, *opts)
        fields = [
            (bulk("length"), (b":", 2)), (bulk("last-generated-id"), bulk("5-0")),
            (bulk("max-deleted-entry-id"), bulk("4-0")), (bulk("entries-added"), (b":", 5)),
            (bulk("recorded-first-entry-id"), bulk("2-0")), *detail,
        ]
        ours = (b"%", fields) if proto == 3 else array(*(item for pair in fields for item in pair))
        check(actual, ours, *args)
        response = expected.command(*args)
        if server == "kvrocks":
            assert response == ours, (args, ours, response)
        else:
            assert response[0] == ours[0]
            fields_expected = info_fields(response)
            assert fields_expected.pop(bulk("radix-tree-keys")) == (b":", 1)
            assert fields_expected.pop(bulk("radix-tree-nodes")) == (b":", 2)
            assert fields_expected.pop(bulk("groups")) == (array() if opts else ZERO)
            assert fields_expected == dict(fields), (args, fields_expected, fields)
    for args, reason in [
        (("XSETID", k, "6", "ENTRIESADDED", 1),
         b"The entries_added specified in XSETID is smaller than the target stream length"),
        (("XSETID", k, "6", "MAXDELETEDID", "7"),
         b"The ID specified in XSETID is smaller than the provided max_deleted_entry_id"),
        (("XSETID", k, "4-0"),
         b"The ID specified in XSETID is smaller than the target stream top item"),
    ]:
        check(actual, (b"-", b"ERR " + reason), *args)
        want = (b"-", b"ERR Invalid argument: " + reason) if server == "kvrocks" else (
            OK if args[2] == "4-0" else (b"-", b"ERR " + reason)
        )
        check(expected, want, *args)
    compare(actual, expected, [
        ("XSETID", k, "6", "ENTRIESADDED", 2, "MAXDELETEDID", "0"),
        ("XDEL", k, "2", "3"),
        ("XLEN", k),
        ("TYPE", k),
    ])
    for args, reason in [
        (("XSETID", "missing-meta", "9"), b"an empty stream should have non-zero value of ENTRIESADDED"),
        (("XSETID", "missing-meta", "9", "ENTRIESADDED", 2), b"an empty stream should have MAXDELETEDID"),
    ]:
        check(actual, (b"-", b"ERR " + reason), *args)
        want = (b"-", b"ERR Invalid argument: " + reason) if server == "kvrocks" else (b"-", b"ERR no such key")
        check(expected, want, *args)
    args = ("XSETID", "missing-meta", "9", "ENTRIESADDED", 2, "MAXDELETEDID", "1")
    check(actual, OK, *args)
    check(expected, OK if server == "kvrocks" else (b"-", b"ERR no such key"), *args)
    check(actual, ZERO, "XLEN", "missing-meta")
    if server == "kvrocks":
        compare(actual, expected, [("XINFO", "STREAM", "missing-meta"),
                                   ("XINFO", "STREAM", "missing-meta", "FULL")])

    for c in (actual, expected):
        check(c, bulk("1-0"), "XADD", "duplicate-delete", "1", "a", "1")
        check(c, bulk("2-0"), "XADD", "duplicate-delete", "2", "a", "2")
    check(actual, (b":", 1), "XDEL", "duplicate-delete", "1", "1")
    check(expected, (b":", 2 if server == "kvrocks" else 1), "XDEL", "duplicate-delete", "1", "1")
    check(actual, (b":", 1), "XLEN", "duplicate-delete")
    check(expected, (b":", 0 if server == "kvrocks" else 1), "XLEN", "duplicate-delete")
    for args in [("XDEL", "str", "1"), ("XSETID", "str", "1"), ("XINFO", "STREAM", "str")]:
        check(actual, WRONG_TYPE, *args)
        check(expected, WRONG_TYPE if server == "redis" else (
            b"-", b"ERR Invalid argument: " + WRONG_TYPE[1]
        ), *args)


def nonblocking_read(actual, expected, server, proto):
    a, b = b"read\x00\xff", b"read\x01"
    for c in (actual, expected):
        check(c, bulk("1-0"), "XADD", a, "1", b"\xff", b"")
        check(c, bulk("1-5"), "XADD", a, "1-5", "x", "y")
        check(c, bulk("2-0"), "XADD", b, "2", "x", "z")
    first = entry("1-0", b"\xff", b"")
    second = entry("1-5", "x", "y")
    other = entry("2-0", "x", "z")

    def response(cmd, pairs):
        args = ("XREAD", *cmd)
        reply = array(*(array(bulk(key), entries) for key, entries in pairs))
        check(actual, reply, *args)
        check(expected, (b"%", [(bulk(key), entries) for key, entries in pairs])
              if server == "redis" and proto == 3 else reply, *args)

    response(("STREAMS", a, "0"), [(a, array(first, second))])
    response(("COUNT", 1, "STREAMS", "missing", b, a, "0", "0", "0"),
             [(b, array(other)), (a, array(first))])
    response(("STREAMS", a, a, "1", "0"), [(a, array(second)), (a, array(first, second))])
    response(("STREAMS", a, b, "$", "0"), [(b, array(other))])
    null = (b"*" if proto == 2 else b"_", None)
    for args in [("XREAD", "STREAMS", "missing", "0"), ("XREAD", "STREAMS", a, "$"),
                 ("XREAD", "STREAMS", a, "1-5"),
                 ("XREAD", "STREAMS", a, "18446744073709551615-18446744073709551615")]:
        check(actual, null, *args)
        check(expected, null, *args)
    bad_count = (b"-", b"ERR value is not an integer or out of range")
    for count in (0, -1):
        args = ("XREAD", "COUNT", count, "STREAMS", a, 0)
        wanted = null if count == 0 else bad_count
        check(actual, wanted, *args)
        check(expected, wanted if server == "kvrocks" else (
            array(array(bulk(a), array(first, second))) if proto == 2
            else (b"%", [(bulk(a), array(first, second))])
        ), *args)
    for cursor in ("0", "$"):
        args = ("XREAD", "STREAMS", "str", cursor)
        check(actual, null if cursor == "$" else WRONG_TYPE, *args)
        check(expected, WRONG_TYPE if server == "redis" else (
            null if cursor == "$" else (b"-", b"ERR Invalid argument: " + WRONG_TYPE[1])
        ), *args)
    check(actual, null, "XREAD", "BLOCK", "1", "STREAMS", a, "$")
    blocked = (b"$", None) if proto == 2 and server == "kvrocks" else null
    check(expected, blocked, "XREAD", "BLOCK", "1", "STREAMS", a, "$")
    check(actual, array(bulk(b), bulk(a)), "COMMAND", "GETKEYS", "XREAD", "COUNT", 1,
          "STREAMS", b, a, "$", "0")


def reference_exec(actual, expected, server):
    commands = [
        ("XADD", "stream-txn", "1-0", b"binary\x00", b"value\xff"),
        ("XADD", "stream-txn", "2-0", "f", "v"),
        ("XTRIM", "stream-txn", "MINID", "2-0"),
        ("XREVRANGE", "stream-txn", "+", "-"),
        ("XLEN", "stream-txn"),
        ("XSETID", "stream-txn", "3-0", "ENTRIESADDED", 4),
        ("XDEL", "stream-txn", "2-0"),
    ]
    for c in (actual, expected):
        check(c, OK, "WATCH", "stream-txn")
        c.sock.sendall(frame("MULTI") + b"".join(frame(*cmd) for cmd in commands) + frame("EXEC"))
        assert c.reply() == OK
        assert [c.reply() for _ in commands] == [(b"+", b"QUEUED")] * len(commands)
        range_items = [entry("2-0", "f", "v")]
        if c is expected and server == "kvrocks":
            range_items.append(entry("1-0", b"binary\x00", b"value\xff"))
        observed = c.reply()
        assert observed == array(
            bulk("1-0"), bulk("2-0"), (b":", 1), array(*range_items),
            (b":", 1), OK, (b":", 1),
        ), (c is actual, observed)


def limits_and_recovery():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_FLUSH_MS="5") as (proc, address):
            with Client(address) as c, Client(address) as other:
                check(c, OK, "WATCH", "persist")
                check(c, OK, "MULTI")
                check(c, (b"+", b"QUEUED"), "XADD", "persist", "1-0", b"f\0", b"v\xff")
                check(c, (b"+", b"QUEUED"), "XRANGE", "persist", "-", "+")
                check(c, array(bulk("1-0"), array(entry("1-0", b"f\0", b"v\xff"))), "EXEC")
                check(c, OK, "WATCH", "persist")
                check(c, OK, "MULTI")
                check(c, (b"+", b"QUEUED"), "XLEN", "persist")
                check(other, bulk("2-0"), "XADD", "persist", "2-0", b"f", b"v")
                check(c, (b"*", None), "EXEC")

                # A failed append/trim does not consume the ID or invalidate WATCH.
                for start in range(1, 4098, 128):
                    stop = min(start + 128, 4098)
                    adds = b"".join(frame("XADD", "large", n, "f", "v") for n in range(start, stop))
                    c.sock.sendall(frame("MULTI") + adds + frame("EXEC"))
                    assert c.reply() == OK
                    assert [c.reply() for _ in range(start, stop)] == [(b"+", b"QUEUED")] * (stop - start)
                    assert c.reply() == array(*(bulk(f"{n}-0") for n in range(start, stop)))
                check(c, array(*(entry(f"{n}-0", "f", "v") for n in range(1, 4098))),
                      "XRANGE", "large", "-", "+")
                check(c, array(*(entry(f"{n}-0", "f", "v") for n in range(4097, 0, -1))),
                      "XREVRANGE", "large", "+", "-", "COUNT", 4097)
                check(c, WORK_LIMIT, "XINFO", "STREAM", "large", "FULL", "COUNT", 0)
                relocation_limit = (b"-", b"ERR Kvslate value exceeds its relocation or serialization work limit")
                check(c, OK, "SET", "destination", "preserved")
                check(c, OK, "MULTI")
                check(c, (b"+", b"QUEUED"), "COPY", "large", "destination", "REPLACE")
                check(c, (b"+", b"QUEUED"), "RENAME", "large", "destination")
                check(c, array(relocation_limit, relocation_limit), "EXEC")
                check(c, relocation_limit, "DUMP", "large")
                check(c, bulk("preserved"), "GET", "destination")
                check(c, WORK_LIMIT, "XREAD", "COUNT", 2049, "STREAMS", "large", "large", "0", "0")
                reply = c.command("XRANGE", "large", "-", "+", "COUNT", 4096)
                assert len(reply[1]) == 4096 and reply[1][-1] == entry("4096-0", "f", "v")
                check(c, WORK_LIMIT, "XLEN", "large", "0")
                check(c, OK, "WATCH", "large")
                check(c, OK, "MULTI")
                check(c, (b"+", b"QUEUED"), "XLEN", "large")
                check(other, WORK_LIMIT, "XTRIM", "large", "MINID", "4098-0")
                check(other, WORK_LIMIT, "XTRIM", "large", "MAXLEN", 0)
                check(other, WORK_LIMIT, "XADD", "large", "MAXLEN", 1, "4098", "f", "v")
                check(c, array((b":", 4097)), "EXEC")
                check(c, (b":", 4096), "XTRIM", "large", "MAXLEN", "~", 0, "LIMIT", 4096)
                check(c, bulk("4098-0"), "XADD", "large", "4098", "f", "v")
                check(c, array(entry("4097-0", "f", "v"), entry("4098-0", "f", "v")),
                      "XRANGE", "large", "-", "+")
                for n in (1, 2, 3):
                    check(c, bulk(f"{n}-0"), "XADD", "wide", n, "f", b"x" * 720_000)
                check(c, array(*(entry(f"{n}-0", "f", b"x" * 720_000) for n in range(1, 4))),
                      "XRANGE", "wide", "-", "+")
                tag, entries = c.command("XREVRANGE", "wide", "+", "-", "COUNT", 2)
                assert tag == b"*" and len(entries) == 2
                check(c, (b":", 3), "XLEN", "wide")

                edge = "18446744073709551615-18446744073709551615"
                check(c, bulk(edge), "XADD", "edge", edge, "x", "y")
                check(c, (b"-", b"ERR The stream has exhausted the last possible ID, unable to add more items"),
                      "XADD", "edge", "*", "f", "v")
                check(c, array(entry(edge, "x", "y")), "XRANGE", "edge", "-", "+")
                check(c, array(), "XRANGE", "edge", "(" + edge, "+")
                check(c, (b":", 1), "SADD", "after-format-6", "member")
                check(c, (b":", -1), "TTL", "persist")
                check(c, (b":", 1), "EXPIRE", "persist", 120, "NX")
                check(c, ZERO, "EXPIRE", "persist", 120, "NX")
                check(c, (b":", 1), "PEXPIRE", "persist", 120_000, "XX")
                assert c.command("EXPIRETIME", "persist")[1] > 0
                check(c, (b":", 1), "PERSIST", "persist")
                check(c, (b":", -1), "PTTL", "persist")
                deadline = int(c.command("TIME")[1][0][1]) * 1000 + 120_000
                check(c, (b":", 1), "PEXPIREAT", "persist", deadline)
                check(c, (b":", 1), "EXISTS", "persist")
                check(c, (b"+", b"stream"), "TYPE", "persist")
                check(c, REPLY_LIMIT, "XINFO", "STREAM", "wide", "FULL")
                check(c, REPLY_LIMIT, "XREAD", "COUNT", 1, "STREAMS", "wide", "wide", "wide", "0", "0", "0")
                check(c, OK, "WATCH", "persist")
                check(c, OK, "MULTI")
                check(c, (b"+", b"QUEUED"), "XREAD", "COUNT", 1, "STREAMS", "persist", "1")
                check(c, array(array(array(bulk("persist"), array(entry("2-0", "f", "v"))))), "EXEC")
                check(c, WORK_LIMIT, "XDEL", "wide", "1", "2", "3")
                check(c, (b":", 3), "XLEN", "wide")
                check(c, array(bulk("persist")), "COMMAND", "GETKEYS", "XINFO", "STREAM", "persist")
                check(c, OK, "WATCH", "persist")
                c.sock.sendall(b"".join([
                    frame("MULTI"), frame("XSETID", "persist", "5", "ENTRIESADDED", 8),
                    frame("XDEL", "persist", "1"), frame("XINFO", "STREAM", "persist", "FULL"),
                    frame("EXEC"),
                ]))
                assert c.reply() == OK
                assert [c.reply() for _ in range(3)] == [(b"+", b"QUEUED")] * 3
                tag, values = c.reply()
                assert tag == b"*" and values[:2] == [OK, (b":", 1)]
                persisted = info_fields(values[2])
                assert persisted[bulk("entries")] == array(entry("2-0", "f", "v"))
                assert persisted[bulk("last-generated-id")] == bulk("5-0")
                assert persisted[bulk("entries-added")] == (b":", 8)
                assert persisted[bulk("max-deleted-entry-id")] == bulk("1-0")
                assert 0 < c.command("TTL", "persist")[1] <= 120
                check(c, (b":", deadline), "PEXPIRETIME", "persist")
                assert c.command("MEMORY", "USAGE", "persist")[1] > 0
                check(c, bulk("slatedb-generation"), "OBJECT", "ENCODING", "persist")
                inspected = info_fields(c.command("OBJECT", "DUMP", "persist"))
                assert inspected[bulk("type")] == bulk("stream")
                assert inspected[bulk("size")] == bulk("1")
                _, scan = c.command("SCAN", 0, "TYPE", "stream")
                assert scan[0] == bulk("0") and set(scan[1][1]) == {
                    bulk(key) for key in ("persist", "large", "wide", "edge")
                }
                check(c, (b":", 1), "DEL", "large")
                check(c, (b":", 1), "UNLINK", "wide")
                check(c, bulk("1-0"), "XADD", "wide", "1-0", "fresh", "value")
                check(c, bulk("1-0"), "XADD", "expired", "1-0", "old", "row")
                check(c, (b":", 1), "EXPIREAT", "expired", 1)
                check(c, ZERO, "EXISTS", "expired")
                check(c, bulk("1-0"), "XADD", "expired", "1-0", "new", "row")
            proc.kill()
            proc.wait(timeout=10)
        with daemon(data) as (_, address), Client(address) as c:
            check(c, array(entry("2-0", "f", "v")), "XRANGE", "persist", "-", "+")
            assert info_fields(c.command("XINFO", "STREAM", "persist", "FULL")) == persisted
            check(c, array(array(bulk("persist"), array(entry("2-0", "f", "v")))),
                  "XREAD", "STREAMS", "persist", "1-0")
            check(c, bulk("6-0"), "XADD", "persist", "6-0", "f", "v")
            assert c.command("PTTL", "persist")[1] > 0
            check(c, (b":", deadline), "PEXPIRETIME", "persist")
            check(c, ZERO, "EXISTS", "large")
            check(c, array(entry("1-0", "fresh", "value")), "XRANGE", "wide", "-", "+")
            check(c, array(entry("1-0", "new", "row")), "XRANGE", "expired", "-", "+")
            check(c, (b":", 1), "SCARD", "after-format-6")
    print("streams: pipeline, EXEC/WATCH, work and reply bounds, key hooks and SIGKILL passed")


def rdb_checksum(data):
    checksum = 0
    for byte in data:
        checksum ^= byte
        for _ in range(8):
            checksum = (checksum >> 1) ^ (0x95ac9329ac4bc9b5 if checksum & 1 else 0)
    return checksum.to_bytes(8, "little")


def stream_hooks():
    key = b"rdb\x00\xff"
    next_id = "9000000000000-18446744073709551615"
    expected_entries = array(
        entry("1-50", b"\x00", b"\xff", b"\x00", b""),
        entry("2-2", "positive", "19", "next", b"r" * 18_000),
        entry("3-0", "f", "v"),
    )
    with tempfile.TemporaryDirectory() as data, reference("redis") as redis, reference("kvrocks") as rocks:
        with daemon(data) as (proc, addr), Client(addr) as kv, Client(redis) as r, Client(rocks) as k:
            for client in (kv, r, k):
                check(client, bulk("1-50"), "XADD", key, "1-50", b"\0", b"\xff", b"\0", b"")
                check(client, bulk("2-0"), "XADD", key, "2-0", b"\0", "dropped", b"\0", "entry")
                check(client, bulk("2-2"), "XADD", key, "2-2", "positive", "19", "next", b"r" * 18_000)
                check(client, bulk("3-0"), "XADD", key, "3-0", "f", "v")
                check(client, (b":", 1), "XDEL", key, "2-0")
                check(client, OK, "XSETID", key, next_id, "ENTRIESADDED", 20)
                check(client, (b":", 1), "COPY", key, "copy")
                check(client, OK, "RENAME", "copy", b"relocated\xff")
                check(client, expected_entries, "XRANGE", b"relocated\xff", "-", "+")

            def info(client, key):
                fields = info_fields(client.command("XINFO", "STREAM", key, "FULL", "COUNT", 0))
                return {name: value for name, value in fields.items()
                        if name not in {bulk("radix-tree-keys"), bulk("radix-tree-nodes"), bulk("groups")}}

            assert info(kv, key) == info(r, key) == info(k, key) == info(kv, b"relocated\xff")
            check(k, (b"-", b"ERR Invalid or Not supported object type"), "DUMP", key)
            from_redis = r.command("DUMP", key)
            from_kvslate = kv.command("DUMP", key)
            assert from_redis[0] == from_kvslate[0] == b"$"
            assert from_redis[1][0] == from_kvslate[1][0] == 21
            check(k, (b"-", b"ERR unsupported type: 21"), "RESTORE", "unsupported", 0, from_kvslate[1])
            assert k.command("EXISTS", "unsupported") == ZERO

            deadline = int(kv.command("TIME")[1][0][1]) * 1000 + 120_000
            check(kv, OK, "RESTORE", "from-redis", deadline, from_redis[1], "ABSTTL")
            check(r, OK, "RESTORE", "from-kvslate", deadline, from_kvslate[1], "ABSTTL")
            assert info(kv, "from-redis") == info(r, "from-kvslate") == info(kv, key)
            check(kv, (b":", deadline), "PEXPIRETIME", "from-redis")
            check(r, (b":", deadline), "PEXPIRETIME", "from-kvslate")

            check(kv, (b":", 1), "COPY", "from-redis", key, "DB", 2)
            check(kv, OK, "SELECT", 2)
            check(kv, expected_entries, "XRANGE", key, "-", "+")
            check(kv, (b":", deadline), "PEXPIRETIME", key)
            check(kv, OK, "SELECT", 0)

            for client in (kv, r):
                check(client, bulk("18446744073709551615-18446744073709551615"),
                      "XADD", "max", "18446744073709551615-18446744073709551615", "f", "v")
                check(client, bulk("4-0"), "XADD", "empty", 4, "f", "v")
                check(client, (b":", 1), "XDEL", "empty", 4)

            for src, dst in ((kv, r), (r, kv)):
                for key in ("max", "empty"):
                    payload = src.command("DUMP", key)
                    assert payload[0] == b"$"
                    check(dst, OK, "RESTORE", "restored-" + key, 0, payload[1])
                    assert info(src, key) == info(dst, "restored-" + key)

            # Empty stream fixtures with the two earlier stream RDB layouts.
            for version, body, added in [
                (9, [15, 0, 0, 4, 0, 0], 0),
                (10, [19, 0, 0, 4, 0, 0, 0, 4, 0, 1, 0], 1),
            ]:
                envelope = bytes(body) + version.to_bytes(2, "little")
                payload = envelope + rdb_checksum(envelope)
                for c in (kv, r):
                    check(c, OK, "RESTORE", f"rdb-v{version}", 0, payload)
                observed = info(kv, f"rdb-v{version}")
                reference_info = info(r, f"rdb-v{version}")
                if version == 9:
                    # Redis's legacy decoder uses the maximum ID as its empty first-entry sentinel.
                    assert reference_info[bulk("recorded-first-entry-id")] == bulk(
                        "18446744073709551615-18446744073709551615"
                    )
                    reference_info[bulk("recorded-first-entry-id")] = bulk("0-0")
                    legacy_redump = r.command("DUMP", "rdb-v9")
                    check(kv, OK, "RESTORE", "rdb-v9-redump", 0, legacy_redump[1])
                    assert info(kv, "rdb-v9-redump") == observed
                assert observed == reference_info, (version, observed, reference_info)
                assert observed[bulk("entries-added")] == (b":", added)

            for start in range(1, 4098, 128):
                stop = min(start + 128, 4098)
                r.sock.sendall(b"".join(frame("XADD", "rdb-limit", i, "f", "v") for i in range(start, stop)))
                assert [r.reply() for _ in range(start, stop)] == [bulk(f"{i}-0") for i in range(start, stop)]
            oversized = r.command("DUMP", "rdb-limit")
            assert oversized[0] == b"$"
            error = (b"-", b"ERR Kvslate value exceeds its relocation or serialization work limit")
            check(kv, error, "RESTORE", "from-redis", 0, oversized[1], "REPLACE")
            check(r, OK, "XGROUP", "CREATE", b"rdb\x00\xff", "group", "$")
            groups = r.command("DUMP", b"rdb\x00\xff")
            assert groups[0] == b"$"
            check(kv, (b"-", b"ERR Kvslate RESTORE stream consumer groups are unsupported"),
                  "RESTORE", "from-redis", 0, groups[1], "REPLACE")
            corrupt = from_redis[1][:-1] + bytes([from_redis[1][-1] ^ 1])
            check(kv, (b"-", b"ERR DUMP payload version or checksum are wrong"),
                  "RESTORE", "from-redis", 0, corrupt, "REPLACE")
            check(kv, expected_entries, "XRANGE", "from-redis", "-", "+")
            check(kv, (b":", deadline), "PEXPIRETIME", "from-redis")
            proc.kill()
            proc.wait(timeout=10)

        with daemon(data) as (_, address), Client(address) as kv:
            check(kv, expected_entries, "XRANGE", "from-redis", "-", "+")
            check(kv, (b":", deadline), "PEXPIRETIME", "from-redis")
            assert info(kv, "from-redis")[bulk("entries-added")] == (b":", 20)
            check(kv, bulk("9000000000001-0"), "XADD", "from-redis", "*", "f", "v")
            check(kv, OK, "SELECT", 2)
            check(kv, expected_entries, "XRANGE", b"rdb\x00\xff", "-", "+")
    print("streams: cross-scope copy, pinned stream payload exchange and SIGKILL passed")



def blocking_xread(address, server, protocol):
    rocks = server == "kvrocks"
    a, b, wrong = (f"xblock:{protocol}:{key}" for key in ("a", "b", "wrong"))
    def result(*pairs):
        if server == "redis" and protocol == 3:
            return b"%", [(bulk(key), entries) for key, entries in pairs]
        return array(*(array(bulk(key), entries) for key, entries in pairs))

    with Client(address) as first, Client(address) as second, Client(address) as producer:
        for client in (first, second, producer):
            client.command("HELLO", protocol)
        producer.command("DEL", a, b, wrong)
        assert producer.command("XADD", a, "1-0", "f", "old") == bulk("1-0")
        assert first.command("XREAD", "BLOCK", 0, "STREAMS", a, 0) == result(
            (a, array(entry("1-0", "f", "old")))
        )
        assert first.command("XREAD", "BLOCK", 1, "STREAMS", a, "$") == wait_null(protocol, rocks)
        assert first.command("XREAD", "BLOCK", -1, "STREAMS", a, "$") == (
            b"-", b"ERR timeout is negative"
        )
        producer.command("SET", wrong, "value")
        want = (b"-", b"ERR Invalid argument: " + WRONG_TYPE[1]) if rocks else WRONG_TYPE
        assert first.command("XREAD", "BLOCK", 10, "STREAMS", wrong, 0) == want

        parked(first, ("XREAD", "COUNT", 1, "BLOCK", 0, "STREAMS", b, a, "$", "$"), ("ECHO", "next"))
        parked(second, ("XREAD", "BLOCK", 0, "STREAMS", a, "1-0"))
        assert producer.command("XADD", a, "2-0", "f", "new") == bulk("2-0")
        assert first.reply() == result((a, array(entry("2-0", "f", "new"))))
        if rocks:
            assert not select.select([first.sock], [], [], 0.1)[0]
            first.sock.sendall(frame("PING"))
        assert first.reply() == bulk("next")
        if rocks:
            assert first.reply() == (b"+", b"PONG")
        assert second.reply() == result((a, array(entry("2-0", "f", "new"))))

        parked(first, ("XREAD", "BLOCK", 0, "STREAMS", b, "$"))
        assert producer.command("XADD", b, "1-0", "f", "missing-start") == bulk("1-0")
        assert first.reply() == result((b, array(entry("1-0", "f", "missing-start"))))

        assert first.command("WATCH", a) == OK
        assert first.command("MULTI") == OK
        assert first.command("XREAD", "BLOCK", 0, "STREAMS", a, "$") == QUEUED
        assert first.command("EXEC") == array(wait_null(protocol))
        assert first.command("WATCH", a) == OK
        assert first.command("MULTI") == OK
        assert first.command("XREAD", "BLOCK", 0, "STREAMS", a, "$") == QUEUED
        producer.command("XADD", a, "3-0", "f", "watch")
        assert first.command("EXEC") == wait_null(protocol, rocks)


def check_blocking_xread():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (writer, address):
            for protocol in (2, 3):
                blocking_xread(address, "kvslate", protocol)
            with Client(address) as peer, Client(address) as producer:
                assert producer.command("XADD", "last", "1-0", "f", "durable") == bulk("1-0")
                parked(peer, ("XREAD", "BLOCK", 0, "STREAMS", "last", "$"))
                assert producer.command("XREAD", "BLOCK", 1, "STREAMS", *[f"k{i}" for i in range(33)], *([0] * 33)) == (
                    b"-", b"ERR Kvslate blocking key limit"
                )
                writer.kill()
                writer.wait()
                assert peer.sock.recv(1) == b""
        with daemon(data) as (_, address), Client(address) as peer:
            assert peer.command("XREAD", "BLOCK", 1, "STREAMS", "last", 0) == array(
                array(bulk("last"), array(entry("1-0", "f", "durable")))
            )
            assert peer.command("XREAD", "BLOCK", 1, "STREAMS", "last", "$") == wait_null(2)
    for server in ("redis", "kvrocks"):
        with reference(server) as endpoint:
            for protocol in (2, 3):
                blocking_xread(endpoint, server, protocol)
    print("blocking XREAD: both pins and protocols, cursor capture, fan-out, EXEC and SIGKILL passed")


def main():
    for server, version in (("kvrocks", "2.17.0"), ("redis", "7.2.17")):
        for proto in (2, 3):
            with tempfile.TemporaryDirectory() as data, daemon(data) as (_, addr), reference(server) as ref:
                with Client(addr) as actual, Client(ref) as expected:
                    if proto == 3:
                        assert actual.command("HELLO", 3)[0] == expected.command("HELLO", 3)[0] == b"%"
                    append_and_range(actual, expected, server, proto)
                    id_generation(actual, expected, server)
                    trims(actual, expected, server)
                    metadata_commands(actual, expected, server, proto)
                    reference_exec(actual, expected, server)
                    nonblocking_read(actual, expected, server, proto)
            print(f"streams: {server} {version} RESP{proto} stream command forms passed")
    limits_and_recovery()
    stream_hooks()


if __name__ == "__main__":
    if sys.argv[1:] != ["--blocking"]:
        main()
    check_blocking_xread()

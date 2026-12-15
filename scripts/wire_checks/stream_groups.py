"""Typed consumer-group transcripts and durable recovery checks."""

import sys
import tempfile
from contextlib import ExitStack

from .runner import Client, daemon, frame, reference
from .streams import array, bulk, entry, info_fields as raw_info_fields
from .waiters import OK, QUEUED, null, parked, wrong_type


def int_reply(value):
    return b":", value


def summary(count, first=None, last=None, *owners, protocol=2):
    return array(int_reply(count), bulk(first) if first else null(protocol, True),
                 bulk(last) if last else null(protocol, True),
                 array(*(array(bulk(owner), bulk(str(n))) for owner, n in owners))
                 if owners else null(protocol))


def read_reply(server, protocol, *pairs):
    if protocol == 3 and server == "redis":
        return b"%", [(bulk(key), rows) for key, rows in pairs]
    return array(*(array(bulk(key), rows) for key, rows in pairs))


def pending_info(client, *args):
    reply = client.command("XPENDING", *args)
    assert reply[0] == b"*", reply
    rows = []
    for tag, row in reply[1]:
        assert tag == b"*" and len(row) == 4, row
        id, owner, idle, count = row
        assert id[0] == owner[0] == b"$" and idle[0] == b":" and idle[1] >= 0 and count[0] == b":", row
        rows.append((id[1], owner[1], count[1]))
    return rows


def info_fields(reply):
    return {field[1]: value for field, value in raw_info_fields(reply).items()}


def info(client, *args):
    return info_fields(client.command("XINFO", *args))


def check_case(server, protocol, address):
    key, missing, invalid = (f"group:{protocol}:{suffix}" for suffix in ("key", "missing", "wrong"))
    read = lambda *pairs: read_reply(server, protocol, *pairs)
    rocks = server == "kvrocks"
    with Client(address) as client, Client(address) as peer:
        for connection in (client, peer):
            connection.command("HELLO", protocol)
        client.command("DEL", key, missing, invalid)
        missing_create = client.command("XGROUP", "CREATE", missing, "g", 0)
        assert missing_create[0] == b"-" and b"requires the key to exist" in missing_create[1], missing_create
        assert client.command("XACK", missing, "g", "1-0") == int_reply(0)
        for cmd in ("XPENDING", "XCLAIM", "XAUTOCLAIM"):
            rest = {"XPENDING": [], "XCLAIM": ["a", 0, "1-0"], "XAUTOCLAIM": ["a", 0, "0-0"]}[cmd]
            reply = client.command(cmd, missing, "g", *rest)
            if rocks and cmd == "XPENDING":
                # This pin exposes a varying count for a nonexistent group.
                assert reply[0] == b"*" and len(reply[1]) == 4, reply
            else:
                assert reply[0] == b"-" and reply[1].startswith(b"NOGROUP "), reply
        for cmd, word in (("XGROUP", b"CREATECONSUMER"), ("XINFO", b"CONSUMERS")):
            result = client.command(cmd, "HELP")
            if rocks:
                assert result[0] == b"-", result
            else:
                assert result[0] == b"*" and any(text.startswith(word) for tag, text in result[1] if tag == b"+"), result

        assert client.command("XGROUP", "CREATE", key, "g", 0, "MKSTREAM", "ENTRIESREAD", 0) == OK
        result = client.command("XGROUP", "CREATE", key, "g", 0)
        assert result[0] == b"-" and result[1].startswith(b"BUSYGROUP "), result
        assert client.command("XPENDING", key, "g") == summary(0, protocol=protocol)
        assert client.command("XGROUP", "CREATECONSUMER", key, "g", "idle") == int_reply(1)
        assert client.command("XGROUP", "CREATECONSUMER", key, "g", "idle") == int_reply(0)
        for n in (1, 2, 3, 4):
            assert client.command("XADD", key, f"{n}-0", "f", f"v{n}") == bulk(f"{n}-0")
        assert client.command("XREADGROUP", "GROUP", "g", "a", "COUNT", 2, "STREAMS", key, ">") == read(
            (key, array(entry("1-0", "f", "v1"), entry("2-0", "f", "v2")))
        )
        assert client.command("XREADGROUP", "GROUP", "g", "b", "NOACK", "COUNT", 1, "STREAMS", key, ">") == read(
            (key, array(entry("3-0", "f", "v3")))
        )
        assert client.command("XPENDING", key, "g") == summary(2, "1-0", "2-0", ("a", 2), protocol=protocol)
        history = entry("1-0", "f", "v1") if rocks else entry("2-0", "f", "v2")
        a1, a2 = (2, 1) if rocks else (1, 2)
        assert client.command("XREADGROUP", "GROUP", "g", "a", "COUNT", 1, "STREAMS", key, "1-0") == read(
            (key, array(history))
        )
        assert pending_info(client, key, "g", "-", "+", 10) == [(b"1-0", b"a", a1), (b"2-0", b"a", a2)]
        assert pending_info(client, key, "g", "IDLE", 0, "(1-0", "+", 10, "a") == [(b"2-0", b"a", a2)]
        assert pending_info(client, key, "g", "IDLE", 100000, "-", "+", 10) == []
        assert pending_info(client, key, "g", "-", "+", 10, "idle") == []

        info_row = client.command("XINFO", "GROUPS", key)
        assert info_row[0] == b"*" and len(info_row[1]) == 1, info_row
        fields = info_fields(info_row[1][0])
        assert fields[b"last-delivered-id"] == bulk("3-0")
        assert fields[b"entries-read"] == int_reply(2 if rocks else 3), fields
        assert fields[b"lag"] == int_reply(2 if rocks else 1), fields
        consumers = client.command("XINFO", "CONSUMERS", key, "g")
        assert consumers[0] == b"*", consumers
        fields = {row[b"name"][1]: row for row in map(info_fields, consumers[1])}
        assert fields[b"a"][b"pending"] == int_reply(2)
        assert fields[b"idle"][b"pending"] == int_reply(0)
        assert all(row[b"idle"][0] == row[b"inactive"][0] == b":" for row in fields.values())
        basic = info(client, "STREAM", key)
        assert basic.get(b"groups") == (None if rocks else int_reply(1)), basic
        full = info(client, "STREAM", key, "FULL", "COUNT", 1)
        assert full[b"entries"] == array(entry("1-0", "f", "v1"))
        if rocks:
            assert b"groups" not in full
        else:
            full_group = info_fields(full[b"groups"][1][0])
            assert full_group[b"pel-count"] == int_reply(2)
            assert len(full_group[b"pending"][1]) == 1

        assert client.command("XCLAIM", key, "g", "b", 100000, "1-0") == array()
        assert client.command("XCLAIM", key, "g", "b", 0, "1-0", "IDLE", 200,
                              "RETRYCOUNT", 7, "JUSTID") == array(bulk("1-0"))
        assert pending_info(client, key, "g", "IDLE", 100, "-", "+", 10, "b") == [(b"1-0", b"b", 7)]
        assert client.command("XCLAIM", key, "g", "b", 0, "4-0",
                              "TIME", 100, "FORCE", "LASTID", "4-0") == array(entry("4-0", "f", "v4"))
        acknowledged = client.command("XACK", key, "g", "4-0", "4-0", "999-0")
        assert acknowledged == int_reply(2 if rocks else 1), (server, protocol, acknowledged)
        assert client.command("XAUTOCLAIM", key, "g", "a", 0, "0-0", "COUNT", 1,
                              "JUSTID") == array(bulk("2-0"), array(bulk("1-0")), array())
        assert pending_info(client, key, "g", "-", "+", 10) == [(b"1-0", b"a", 7), (b"2-0", b"a", a2)]
        assert client.command("XTRIM", key, "MINID", "2-0") == int_reply(1)
        reclaimed = client.command("XREADGROUP", "GROUP", "g", "a", "COUNT", 1, "STREAMS", key, "0")
        assert reclaimed == read((key, array(array(bulk("1-0"), null(protocol, rocks))))), reclaimed
        assert client.command("XAUTOCLAIM", key, "g", "b", 0, "0-0", "COUNT", 1) == array(
            bulk("2-0"), array(), array(bulk("1-0"))
        )
        assert client.command("XGROUP", "DELCONSUMER", key, "g", "a") == int_reply(1)
        assert client.command("XPENDING", key, "g") == summary(0, protocol=protocol)
        assert client.command("XGROUP", "SETID", key, "g", "$", "ENTRIESREAD", 4) == OK
        assert client.command("XREADGROUP", "GROUP", "g", "b", "STREAMS", key, ">") == (
            read((key, array())) if rocks else null(protocol)
        )
        assert client.command("WATCH", key) == OK
        assert client.command("MULTI") == OK
        assert client.command("XREADGROUP", "GROUP", "g", "b", "BLOCK", 0, "STREAMS", key, ">") == QUEUED
        assert client.command("EXEC") == array(read((key, array())) if rocks else null(protocol))

        assert client.command("WATCH", key) == OK
        assert client.command("MULTI") == OK
        assert client.command("XREADGROUP", "GROUP", "g", "b", "STREAMS", key, ">") == QUEUED
        assert peer.command("XADD", key, "5-0", "f", "v5") == bulk("5-0")
        assert client.command("EXEC") == null(protocol, rocks)
        assert client.command("XREADGROUP", "GROUP", "g", "b", "STREAMS", key, ">") == read(
            (key, array(entry("5-0", "f", "v5")))
        )
        for command in (
            ("XGROUP", "CREATE", invalid, "g", 0), ("XPENDING", invalid, "g"),
            ("XREADGROUP", "GROUP", "g", "b", "STREAMS", invalid, ">"),
            ("XCLAIM", invalid, "g", "b", 0, "1-0"), ("XAUTOCLAIM", invalid, "g", "b", 0, "0-0"),
            ("XACK", invalid, "g", "1-0"), ("XINFO", "GROUPS", invalid),
        ):
            client.command("SET", invalid, "string")
            result = client.command(*command)
            assert result == wrong_type(server), (server, command, result)
        assert client.command("XGROUP", "DESTROY", key, "g") == int_reply(1)
        assert client.command("XGROUP", "DESTROY", key, "g") == int_reply(0)
        assert client.command("XINFO", "GROUPS", key) == array()

        assert client.command("XGROUP", "CREATE", key, "new-group", 0) == OK
        initial = info_fields(client.command("XINFO", "GROUPS", key)[1][0])
        assert initial[b"entries-read"] == null(protocol, True)
        assert initial[b"lag"] == int_reply(4)
        assert client.command("XREADGROUP", "GROUP", "new-group", "duplicate", "COUNT", 1,
                              "STREAMS", key, key, ">", ">") == read(
            (key, array(entry("2-0", "f", "v2"))), (key, array(entry("3-0", "f", "v3")))
        )
        assert client.command("XGROUP", "SETID", key, "new-group", "$", "ENTRIESREAD", -1) == OK
        initial = info_fields(client.command("XINFO", "GROUPS", key)[1][0])
        assert initial[b"entries-read"] == null(protocol, True)
        assert initial[b"lag"] == int_reply(0)
        assert client.command("XREADGROUP", "GROUP", "new-group", "timed", "BLOCK", 2,
                              "STREAMS", key, ">") == null(protocol, rocks)
        consumers = client.command("XINFO", "CONSUMERS", key, "new-group")
        fields = {row[b"name"][1]: row for row in map(info_fields, consumers[1])}
        assert fields[b"timed"][b"pending"] == int_reply(0)


def check_parked(server, protocol, address):
    key = f"group-park:{protocol}"
    with Client(address) as first, Client(address) as second, Client(address) as peer:
        for client in (first, second, peer):
            client.command("HELLO", protocol)
        peer.command("DEL", key)
        assert peer.command("XGROUP", "CREATE", key, "g", "$", "MKSTREAM") == OK
        command = lambda consumer: ("XREADGROUP", "GROUP", "g", consumer, "BLOCK", 0,
                                    "COUNT", 1, "STREAMS", key, ">")
        parked(first, command("first"))
        parked(second, command("second"))
        assert peer.command("XADD", key, "1-0", "x", "one") == bulk("1-0")
        one = read_reply(server, protocol, (key, array(entry("1-0", "x", "one"))))
        first_reply = first.reply()
        if server == "kvrocks":
            # Both are released by the first append. The losing reader receives
            # a raw null-array reply even in RESP3.
            second_reply = second.reply()
            assert (first_reply, second_reply) in [(one, (b"*", None)), ((b"*", None), one)]
            owner = "first" if first_reply == one else "second"
            assert peer.command("XPENDING", key, "g") == summary(
                1, "1-0", "1-0", (owner, 1), protocol=protocol
            )
        else:
            assert first_reply == one
            assert peer.command("XADD", key, "2-0", "x", "two") == bulk("2-0")
            assert second.reply() == read_reply(server, protocol, (key, array(entry("2-0", "x", "two"))))
            assert peer.command("XPENDING", key, "g") == summary(
                2, "1-0", "2-0", ("first", 1), ("second", 1), protocol=protocol
            )


def bounds_and_recovery():
    settings = dict(KVSLATE_PASSWORD="waiter-default", KVSLATE_OPERATOR_PASSWORD="waiter-admin")
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, **settings) as (writer, address), Client(address) as peer, Client(address) as waiter:
            assert peer.command("AUTH", "operator", "waiter-admin") == OK
            assert peer.command("NAMESPACE", "ADD", "group-tenant", "tenant-token") == OK
            assert waiter.command("AUTH", "tenant-token") == OK
            key, group, owner = b"recover\x00\xff", b"g\x00\x80", b"c\xff"
            assert waiter.command("XGROUP", "CREATE", key, group, "$", "MKSTREAM") == OK
            parked(waiter, ("XREADGROUP", "GROUP", group, owner, "BLOCK", 0, "STREAMS", key, ">"))
            assert peer.command("XADD", key, "1-0", "f", "default") == bulk("1-0")
            assert peer.command("NAMESPACE", "SET", "group-tenant", "tenant-new") == OK
            assert waiter.reply() == (b"-", b"NOAUTH Kvslate namespace authentication has expired.")
            assert waiter.command("AUTH", "tenant-new") == OK
            assert waiter.command("XADD", key, "1-0", "f", "tenant") == bulk("1-0")
            waiter.sock.sendall(frame(
                "XREADGROUP", "GROUP", group, owner, "STREAMS", key, ">"
            ) + frame("XPENDING", key, group))
            assert waiter.reply() == array(array(bulk(key), array(entry("1-0", "f", "tenant"))))
            assert waiter.reply() == summary(1, "1-0", "1-0", (owner, 1))
            assert waiter.command("COPY", key, "copied") == int_reply(1)
            assert waiter.command("XPENDING", "copied", group) == summary(1, "1-0", "1-0", (owner, 1))
            assert waiter.command("DUMP", key) == (b"-", b"ERR Kvslate DUMP cannot encode stream consumer groups")
            atomic = "atomic"
            assert peer.command("XGROUP", "CREATE", atomic, group, 0, "MKSTREAM") == OK
            assert peer.command("COMMAND", "GETKEYS", "XGROUP", "SETID", atomic, group, 0) == array(bulk(atomic))
            assert peer.command("COMMAND", "GETKEYS", "XREADGROUP", "GROUP", group, owner,
                                "STREAMS", atomic, key, ">", ">") == array(bulk(atomic), bulk(key))
            assert peer.command("XADD", atomic, "1-0", "f", "keep") == bulk("1-0")
            failed = peer.command("XREADGROUP", "GROUP", group, owner, "STREAMS", atomic, "no-group-key", ">", ">")
            assert failed[0] == b"-" and failed[1].startswith(b"NOGROUP")
            assert peer.command("XPENDING", atomic, group) == summary(0)
            assert peer.command("XGROUP", "CREATE", atomic, "x" * 129, 0)[0] == b"-"
            assert peer.command("XCLAIM", atomic, group, "caller", 0, *(["1-0"] * 1017), "JUSTID") == array()
            for i in range(64):
                assert peer.command("XGROUP", "CREATECONSUMER", atomic, group, f"name{i}") == int_reply(1)
            assert peer.command("XGROUP", "CREATECONSUMER", atomic, group, "overflow")[0] == b"-"
            assert len(peer.command("XINFO", "CONSUMERS", atomic, group)[1]) == 64
            assert peer.command("XGROUP", "CREATE", "large", "big", 0, "MKSTREAM") == OK
            for i in range(1, 1026):
                assert peer.command("XADD", "large", f"{i}-0", "f", "v") == bulk(f"{i}-0")
            assert peer.command("XREADGROUP", "GROUP", "big", "consumer", "COUNT", 1025,
                                "STREAMS", "large", ">") == (b"-", b"ERR Kvslate consumer group pending limit")
            assert peer.command("XPENDING", "large", "big") == summary(0)
            delivered = peer.command("XREADGROUP", "GROUP", "big", "consumer", "COUNT", 1024,
                                     "STREAMS", "large", ">")
            assert delivered[0] == b"*" and len(delivered[1][0][1][1][1]) == 1024, delivered[:1]
            assert peer.command("XPENDING", "large", "big")[1][0] == int_reply(1024)
            assert peer.command("XGROUP", "CREATE", "at-cap", "g", 0, "MKSTREAM") == OK
            with ExitStack() as clients:
                for index in range(32):
                    blocked = clients.enter_context(Client(address))
                    assert blocked.command("AUTH", "waiter-default") == OK
                    if index == 31:
                        blocked_id = dict(blocked.command("HELLO", 3)[1])[bulk("id")][1]
                    parked(blocked, ("BLPOP", "unrelated-cap", 0))
                assert peer.command("XREADGROUP", "GROUP", "g", "rejected", "BLOCK", 0,
                                    "STREAMS", "at-cap", ">") == (b"-", b"TRYAGAIN Kvslate waiter limit")
                assert peer.command("XINFO", "CONSUMERS", "at-cap", "g") == array()
                assert peer.command("CLIENT", "UNBLOCK", blocked_id) == int_reply(1)
                assert blocked.reply() == null(3)
            parked(waiter, ("XREADGROUP", "GROUP", group, owner, "BLOCK", 0, "STREAMS", key, ">"))
            writer.kill()
            writer.wait()
            assert waiter.sock.recv(1) == b""
        with daemon(data, **settings) as (_, address), Client(address) as peer, Client(address) as tenant:
            assert peer.command("AUTH", "waiter-default") == OK
            assert tenant.command("AUTH", "tenant-new") == OK
            assert peer.command("XINFO", "GROUPS", key) == array()
            assert tenant.command("XPENDING", key, group) == summary(1, "1-0", "1-0", (owner, 1))
            assert tenant.command("XREADGROUP", "GROUP", group, owner, "STREAMS", key, "0") == array(
                array(bulk(key), array(entry("1-0", "f", "tenant")))
            )
            assert tenant.command("XACK", key, group, "1-0") == int_reply(1)
            assert tenant.command("XPENDING", "copied", group) == summary(1, "1-0", "1-0", (owner, 1))
            assert peer.command("XPENDING", "large", "big")[1][0] == int_reply(1024)
            assert peer.command("XACK", "large", "big", "1-0") == int_reply(1)
            assert peer.command("XREADGROUP", "GROUP", "big", "consumer", "COUNT", 1,
                                "STREAMS", "large", ">") == array(array(bulk("large"), array(entry("1025-0", "f", "v"))))


def main():
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        for protocol in (2, 3):
            check_case("kvslate", protocol, address)
            check_parked("kvslate", protocol, address)
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            for protocol in (2, 3):
                check_case(server, protocol, address)
                check_parked(server, protocol, address)
    if "--quick" not in sys.argv:
        bounds_and_recovery()
    print("consumer groups: pinned RESP2 and RESP3, delivery, pending, claims, info and FIFO passed")


if __name__ == "__main__":
    main()

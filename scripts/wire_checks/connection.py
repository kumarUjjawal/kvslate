import json
import select
import subprocess
import tempfile
import time
from contextlib import ExitStack

from .runner import Client, daemon, frame, reference


def skeleton():
    value = b"\0hi\r\n\xff"
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            cli = ["redis-cli", "-h", address[0], "-p", str(address[1]), "--raw"]
            assert subprocess.check_output([*cli, "-x", "SET", "from-cli"], input=value) == b"OK\n"
            assert subprocess.check_output([*cli, "GET", "from-cli"]) == value + b"\n"
            with Client(address) as c:
                command = frame("SET", b"\0\xff", value)
                for byte in command:
                    c.sock.sendall(bytes([byte]))
                assert c.reply() == (b"+", b"OK")
                c.sock.sendall(
                    frame("GET", b"\0\xff") + frame("GET", "") + frame("SET", "", "")
                    + frame("GET", "") + frame("TYPE", "") + frame("EXISTS", "", "")
                    + frame("DEL", "", "") + frame("SELECT", "0") + frame("PING")
                    + frame("ECHO", value) + frame("QUIT")
                )
                assert [c.reply() for _ in range(11)] == [
                    (b"$", value), (b"$", None), (b"+", b"OK"), (b"$", b""),
                    (b"+", b"string"), (b":", 2), (b":", 1), (b"+", b"OK"),
                    (b"+", b"PONG"), (b"$", value), (b"+", b"OK"),
                ]
                assert c.reader.read(1) == b""
            for invalid in [b"*1\r\n$99999999\r\n", b"*1\r\n$-1\r\n", b"*1\r\n$1\r\na00", b"*1025\r\n"]:
                with Client(address) as c:
                    c.sock.sendall(invalid)
                    assert c.reply()[1].startswith(b"ERR Protocol error:")
                    assert c.reader.read(1) == b""
            with ExitStack() as clients:
                for _ in range(128):
                    client = clients.enter_context(Client(address))
                    assert client.command("PING") == (b"+", b"PONG")
                with Client(address) as rejected:
                    assert rejected.reply() == (b"-", b"TRYAGAIN Kvslate connection limit")
                    assert rejected.reader.read(1) == b""
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address):
            with Client(address) as c:
                assert c.command("GET", b"\0\xff") == (b"$", value)
            cli[4] = str(address[1])
            assert subprocess.check_output([*cli, "GET", "from-cli"]) == value + b"\n"
    admission_saturation()
    print("skeleton: redis-cli binary SET/GET, SIGKILL replay, fragmented frames, FIFO pipeline, malformed lengths, engine admission and connection saturation passed")


def admission_saturation():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_FLUSH_MS="500") as (_, address), ExitStack() as stack:
            clients = [stack.enter_context(Client(address)) for _ in range(64)]
            for i, client in enumerate(clients):
                client.sock.sendall(frame("SET", f"admission:{i}", i))
            for client in clients:
                assert client.reply() == (b"+", b"OK")
            for i, client in enumerate(clients):
                increment = frame("INCR", f"admission:{i}")
                client.sock.sendall(increment + increment)
            for i, client in enumerate(clients):
                assert client.reply() == (b":", i + 1)
                assert client.reply() == (b":", i + 2)
            assert clients[0].command("DBSIZE") == (b":", len(clients))


def bootstrap():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_PASSWORD="example-check-password") as (_, address), Client(address) as client:
            assert client.command("PING")[1].startswith(b"NOAUTH")
            assert client.command("AUTH", "other", "example-check-password")[1].startswith(b"WRONGPASS")
            assert client.command("HELLO", 4, "AUTH", "default", "example-check-password", "SETNAME", "ignored")[1].startswith(b"NOPROTO")
            assert client.command("PING")[1].startswith(b"NOAUTH")
            hello = client.command("HELLO", 2, "AUTH", "default", "example-check-password", "SETNAME", "test-client")
            assert hello[0] == b"*" and hello[1][:2] == [(b"$", b"server"), (b"$", b"kvslate")]
            assert client.command("CLIENT", "GETNAME") == (b"$", b"test-client")
            assert client.command("CLIENT", "SETNAME", "renamed") == (b"+", b"OK")
            assert client.command("HELLO", 4, "SETNAME", "ignored")[1].startswith(b"NOPROTO")
            assert client.command("CLIENT", "GETNAME") == (b"$", b"renamed")
            assert client.command("CLIENT", "SETINFO", "LIB-NAME", "kvslate-check") == (b"+", b"OK")
            assert client.command("CLIENT", "SETINFO", "LIB-VER", "1.0") == (b"+", b"OK")
            assert client.command("SELECT", "00") == (b"-", b"ERR value is not an integer or out of range")
            assert client.command("COMMAND", "INFO", "unimplemented") == (b"*", [(b"$", None)])
            info = client.command("COMMAND", "INFO", "SET", "GET")
            assert info[0] == b"*" and [item[1][0] for item in info[1]] == [(b"$", b"set"), (b"$", b"get")]
        print("connection: RESP2 AUTH/HELLO/CLIENT/COMMAND bootstrap passed")
    time_and_reset()
    command_queries()
    client_controls()
    client_namespaces()
    info_sections()
    diagnostics()
    configuration()
    review_commands()


def resp3():
    def hello(client, version):
        result = client.command("HELLO", version)
        expected_tag = b"%" if version == 3 else b"*"
        assert result[0] == expected_tag, result
        pairs = result[1] if version == 3 else list(zip(result[1][::2], result[1][1::2]))
        assert dict(pairs)[(b"$", b"proto")] == (b":", version)

    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address), reference() as ref:
        with Client(address) as actual, Client(ref) as redis:
            hello(actual, 3)
            hello(redis, 3)
            for args in [
                ("GET", "missing"), ("SET", "saved", b"\0\xff"),
                ("SET", "saved", "v", "NX"), ("MGET", "saved", "missing"),
                ("HSET", "mapped", "", "empty", "field", b"\0\xff"),
                ("HGETALL", "mapped"), ("HGETALL", "missing"), ("HMGET", "mapped", "missing", ""),
                ("HEXISTS", "mapped", "field"), ("CLIENT", "GETNAME"),
            ]:
                result, expected = actual.command(*args), redis.command(*args)
                if expected[0] == b"%":
                    assert result[0] == b"%" and sorted(result[1]) == sorted(expected[1]), (args, result, expected)
                else:
                    assert result == expected, (args, result, expected)
            actual.sock.sendall(frame("HELLO", 2) + frame("GET", "missing") + frame("HELLO", 3) + frame("GET", "missing"))
            assert [actual.reply()[0] for _ in range(4)] == [b"*", b"$", b"%", b"_"]
            assert actual.command("HELLO", 4, "SETNAME", "ignored")[0] == b"-"
            assert actual.command("CLIENT", "GETNAME") == (b"_", None)
            assert actual.command("HELLO", 2, "SETNAME", "some name")[0] == b"-"
            assert actual.command("GET", "missing") == (b"_", None)
    with tempfile.TemporaryDirectory() as data, daemon(data, KVSLATE_PASSWORD="resp3-check") as (_, address), Client(address) as client:
        assert client.command("HELLO", 3, "AUTH", "default", "wrong")[1].startswith(b"WRONGPASS")
        assert client.command("GET", "missing")[1].startswith(b"NOAUTH")
        assert client.command("HELLO", 3, "AUTH", "default", "resp3-check", "SETNAME", "named")[0] == b"%"
        assert client.command("CLIENT", "GETNAME") == (b"$", b"named")
    print("RESP3: authentication, protocol switching, failure atomicity, and Redis reply types passed")


def transactions():
    def cases(address):
        with Client(address) as c, Client(address) as peer:
            replies = []
            for args in [
                ("EXEC",), ("MULTI",), ("MULTI",), ("SET", "a", "5"), ("GET", "a"),
                ("INCR", "a"), ("INCR", "invalid"), ("EXEC",), ("GET", "a"),
                ("MULTI",), ("SET", "changed", "yes"), ("GET",), ("EXEC",), ("GET", "changed"),
                ("SET", "invalid", "NaN"), ("MULTI",), ("SET", "b", "set"),
                ("INCR", "invalid"), ("GET", "b"), ("EXEC",), ("GET", "b"),
                ("MULTI",), ("SET", "discarded", "v"), ("DISCARD",), ("GET", "discarded"),
                ("WATCH", "a"), ("MULTI",), ("WATCH", "b"), ("SET", "a", "done"), ("EXEC",),
            ]:
                replies.append(c.command(*args))
            for args in [("WATCH", "a"), ("MULTI",), ("GET", "a")]:
                replies.append(c.command(*args))
            peer.command("SET", "a", "modified")
            replies.append(c.command("EXEC"))
            for args in [("WATCH", "missing-aba"), ("MULTI",), ("SET", "a", "failure")]:
                replies.append(c.command(*args))
            peer.command("SET", "missing-aba", "temp")
            peer.command("DEL", "missing-aba")
            replies.append(c.command("EXEC"))
            for args in [("SET", "expiring", "v", "PX", 100), ("WATCH", "expiring"), ("MULTI",), ("SET", "bad", "v")]:
                replies.append(c.command(*args))
            time.sleep(0.15)
            replies.append(c.command("EXEC"))
            for args in [("HELLO", 3), ("WATCH", "a"), ("MULTI",), ("GET", "a")]:
                result = c.command(*args)
                if args[0] != "HELLO":
                    replies.append(result)
            peer.command("SET", "a", "resp3-fired")
            replies.append(c.command("EXEC"))
            return replies

    with tempfile.TemporaryDirectory() as data, reference() as ref:
        with daemon(data) as (writer, addr):
            expected, actual = cases(ref), cases(addr)
            assert actual == expected, [(i, got, want) for i, (got, want) in enumerate(zip(actual, expected)) if got != want]
            with Client(addr) as c:
                c.sock.sendall(frame("MULTI") + frame("SET", "a", "first") + frame("HSET", "hash", "field", "second") + frame("EXEC"))
                assert [c.reply() for _ in range(4)] == [(b"+", b"OK"), (b"+", b"QUEUED"), (b"+", b"QUEUED"), (b"*", [(b"+", b"OK"), (b":", 1)])]
            writer.kill()
            writer.wait()
        with daemon(data) as (_, reopened), Client(reopened) as c:
            assert c.command("GET", "a") == (b"$", b"first")
            assert c.command("HGET", "hash", "field") == (b"$", b"second")
    print("transactions: Redis reference, WATCH ABA and expiry, mixed runtime outcomes, and binary replay passed")


def time_and_reset():
    def timestamp(reply):
        tag, values = reply
        assert tag == b"*" and len(values) == 2
        assert all(tag == b"$" and value.isdigit() for tag, value in values)
        seconds, micros = (int(value) for _, value in values)
        assert 0 <= micros < 1_000_000
        result = seconds + micros / 1_000_000
        assert abs(result - time.time()) < 5
        return result

    def cases(address, server):
        rocks = server == "kvrocks"
        ok = (b"+", b"OK")
        queued = (b"+", b"QUEUED")
        key = b"reset\xff\0"
        with Client(address) as client, Client(address) as peer:
            for proto in (2, 3):
                assert client.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                timestamp(client.command("TIME"))
                assert client.command("WATCH", key) == ok
                assert client.command("MULTI") == ok
                assert client.command("TIME") == queued
                queued_at = time.time()
                time.sleep(0.02)
                tag, replies = client.command("EXEC")
                assert tag == b"*" and len(replies) == 1
                assert timestamp(replies[0]) > queued_at - 0.005

                assert client.command("CLIENT", "SETNAME", "old-name") == ok
                assert client.command("WATCH", key) == ok
                assert peer.command("SET", key, "changed") == ok
                client.sock.sendall(
                    frame("MULTI") + frame("SET", "reset-discarded", b"\xff")
                    + frame("RESET") + frame("GET", "reset-discarded") + frame("TIME")
                )
                assert [client.reply() for _ in range(3)] == [ok, queued, (b"+", b"RESET")]
                null_tag = b"_" if rocks and proto == 3 else b"$"
                assert client.reply() == (null_tag, None)
                timestamp(client.reply())
                assert client.command("CLIENT", "GETNAME") == (b"$", b"old-name" if rocks else None)
                assert client.command("EXEC") == (b"-", b"ERR EXEC without MULTI")
                assert client.command("MULTI") == ok
                assert client.command("GET", key) == queued
                assert client.command("EXEC") == (b"*", [(b"$", b"changed")])
            for name in ("TIME", "RESET"):
                error = b"ERR wrong number of arguments"
                if not rocks:
                    error += f" for '{name.lower()}' command".encode()
                assert client.command(name, b"\x00") == (b"-", error)

    def auth_cases(address, rocks):
        with Client(address) as client:
            assert client.command("RESET")[1].startswith(b"NOAUTH" if rocks else b"RESET")
            assert client.command("PING")[1].startswith(b"NOAUTH")
            assert client.command("AUTH", "reset-test") == (b"+", b"OK")
            assert client.command("RESET") == (b"+", b"RESET")
            assert client.command("PING")[1].startswith(b"PONG" if rocks else b"NOAUTH")

    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            cases(address, server)
            with Client(address) as client:
                assert client.command("CONFIG", "SET", "requirepass", "reset-test") == (b"+", b"OK")
            auth_cases(address, server == "kvrocks")
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            cases(address, "kvslate")
            proc.kill()
            proc.wait()
        with daemon(data, KVSLATE_PASSWORD="reset-test") as (_, address), Client(address) as client:
            auth_cases(address, False)
            assert client.command("AUTH", "reset-test") == (b"+", b"OK")
            assert client.command("GET", "reset-discarded") == (b"$", None)
            assert client.command("GET", b"reset\xff\0") == (b"$", b"changed")
    print("connection: TIME and RESET checked against both pins, including EXEC, authentication and SIGKILL")


def standalone_command_queries(client, protocol, local):
    names = {
        "role": 1, "wait": 3, "replicaof": 3, "slaveof": 3, "replconf": -1, "psync": -3,
        "cluster": -2, "readonly": 1, "readwrite": 1, "asking": 1, "spublish": 3,
    }
    tag, table = client.command("COMMAND")
    assert tag == b"*" and client.command("COMMAND", "COUNT") == (b":", len(table))
    by_name = {row[1][0][1].decode(): row for row in table}
    assert len(by_name) == len(table)
    for name, arity in names.items():
        row = by_name[name]
        assert row[0] == b"*" and len(row[1]) == 10
        assert row[1][1] == (b":", arity), row

    missing = (b"$" if protocol == 2 else b"_", None)
    unrelated = "invalid-standalone-command"
    assert client.command("COMMAND", "INFO", unrelated) == (b"*", [missing])
    assert client.command("COMMAND", "INFO", "ROLE") == (b"*", [by_name["role"]])
    assert client.command("COMMAND", "INFO", "ROLE", unrelated, "wAiT", "clusterx") == (
        b"*", [by_name["role"], missing, by_name["wait"], missing],
    )
    assert ("waitaof" in by_name) == (not local)
    assert client.command("COMMAND", "GETKEYS", unrelated) == (
        b"-", b"ERR Invalid command specified",
    )
    assert client.command("COMMAND", "GETKEYS", "ROLE") == (
        b"-", b"ERR The command has no key arguments",
    )
    assert client.command("COMMAND", "GETKEYS", "SPUBLISH", "ch", "msg") == (
        b"-", b"ERR The command has no key arguments",
    )
    map_tag = b"*" if protocol == 2 else b"%"
    assert client.command("COMMAND", "DOCS", unrelated, "clusterx") == (map_tag, [])
    tag, rows = client.command("COMMAND", "DOCS", unrelated, "rOlE", "clusterx")
    assert tag == map_tag
    if protocol == 3:
        rows, = rows
    assert rows[0] == (b"$", b"role") and len(rows) == 2 and rows[1][0] == map_tag


def command_queries():
    def cases(address, server):
        rocks = server == "kvrocks"
        arity_error = (b"-", b"ERR Invalid number of arguments specified for command")
        ok = (b"+", b"OK")
        binary = b"key\x00\xff"
        keys = (b"*", [(b"$", binary), (b"$", b"other")])
        with Client(address) as client:
            for proto in (2, 3):
                assert client.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                client.sock.sendall(frame("COMMAND") + frame("COMMAND", "COUNT"))
                tag, table = client.reply()
                assert tag == b"*" and client.reply() == (b":", len(table))
                assert len({entry[1][0] for entry in table}) == len(table)
                if server != "kvslate":
                    assert len(table) == (332 if rocks else 241)
                info = client.command("COMMAND", "INFO", "GET", "unrecognized", "mSeT")
                assert info[0] == b"*"
                get, missing, mset = info[1]
                for entry, expected in ((get, [b"get", 2, 1, 1, 1]), (mset, [b"mset", -3, 1, -1, 2])):
                    assert entry[0] == b"*" and len(entry[1]) == (6 if rocks else 10)
                    name, arity, flags, first, last, step, *_ = entry[1]
                    assert [v for _, v in (name, arity, first, last, step)] == expected
                    assert flags[0] == (b"~" if server == "redis" and proto == 3 else b"*") and ((b"$" if rocks else b"+"),
                        b"readonly" if name[1] == b"get" else b"write") in flags[1]
                assert missing == (b"_" if proto == 3 and not rocks else b"$", None)
                all_info = client.command("COMMAND", "INFO")
                if rocks:
                    assert all_info == (b"-", b"ERR wrong number of arguments")
                else:
                    assert all_info[0] == tag
                    assert {entry[1][0] for entry in all_info[1]} == {entry[1][0] for entry in table}
                assert client.command("COMMAND", "GETKEYS", "mset", binary, "v", "other", "v") == keys
                assert client.command("COMMAND", "GETKEYS", "mset", binary, "v", "other") == (
                    (b"-", b"ERR Invalid syntax found in this command arguments: wrong number of arguments")
                    if rocks else keys
                )
                assert client.command("COMMAND", "GETKEYS", "get") == arity_error
                assert client.command("COMMAND", "GETKEYS", "invalid") == (b"-", b"ERR Invalid command specified")
                assert client.command("COMMAND", "GETKEYS", "echo", "v") == (b"-", b"ERR The command has no key arguments")
                for sub in ("COUNT", "GETKEYS"):
                    error = b"ERR wrong number of arguments"
                    if not rocks:
                        error += f" for 'command|{sub.lower()}' command".encode()
                    args = ("extra",) if sub == "COUNT" else ()
                    assert client.command("COMMAND", sub, *args) == (b"-", error)
                assert client.command("WATCH", binary) == ok
                assert client.command("MULTI") == ok
                assert client.command("COMMAND", "GETKEYS", "MGET", binary, "other") == (b"+", b"QUEUED")
                assert client.command("COMMAND", "COUNT") == (b"+", b"QUEUED")
                assert client.command("EXEC") == (b"*", [keys, (b":", len(table))])
            if server == "kvslate":
                # The outer COMMAND and GETKEYS consume two argument slots.
                assert client.command("COMMAND", "GETKEYS", "MGET", *([binary] * 1021)) == (
                    b"*", [(b"$", binary)] * 1021
                )

    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            cases(address, server)
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        cases(address, "kvslate")
    print("connection: all four COMMAND forms checked against both pins")


def client_namespaces():
    ok = (b"+", b"OK")
    denied = (b"-", b"NOPERM Kvslate operator capability required")
    password = "client-test-default"
    operator_password = "client-test-operator"

    def text(reply, protocol):
        tag, body = reply
        assert tag == (b"=" if protocol == 3 else b"$"), reply
        return body.removeprefix(b"txt:") if protocol == 3 else body

    def fields(reply, protocol):
        return [dict(field.split(b"=", 1) for field in row.split())
                for row in text(reply, protocol).splitlines()]

    def cases(address, protocol, local=None):
        with ExitStack() as stack:
            operator, default, tenant, peer, other = [stack.enter_context(Client(address)) for _ in range(5)]
            def authenticate(client, label):
                token = {"operator": operator_password, "default": password}.get(label, label + "-token")
                args = ("operator", token) if local and label == "operator" else (token,)
                assert client.command("AUTH", *args) == ok

            if not local:
                assert operator.command("CONFIG", "SET", "requirepass", password) == ok
            authenticate(operator, "operator" if local else "default")
            for name in ("blue", "red"):
                assert operator.command("NAMESPACE", "ADD", name, name + "-token") == ok
            for c, label, name in [(default, "default", "default"), (tenant, "blue", "tenant"),
                                   (peer, "blue", "peer"), (other, "red", "other")]:
                authenticate(c, label)
                assert c.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
                assert c.command("CLIENT", "SETNAME", name) == ok
            operator.command("HELLO", protocol)
            assert operator.command("CLIENT", "SETNAME", "operator") == ok

            def names(c, *args):
                return {row[b"name"] for row in fields(c.command("CLIENT", "LIST", *args), protocol)}

            assert names(operator) >= {b"operator", b"default", b"tenant", b"peer", b"other"}
            assert names(tenant) == {b"tenant", b"peer"}
            assert names(default) == ({b"default"} if local else names(operator))
            [own] = fields(tenant.command("CLIENT", "INFO"), protocol)
            [foreign] = fields(other.command("CLIENT", "INFO"), protocol)
            assert own[b"name"] == b"tenant"
            if not local:
                assert tenant.command("CLIENT", "KILL", "ID", foreign[b"id"]) == (b":", 0)
                return
            assert names(tenant, "ID", own[b"id"], foreign[b"id"]) == {b"tenant"}
            assert names(tenant, "TYPE", "normal") == {b"tenant", b"peer"}
            assert names(tenant, "TYPE", "replica") == set()
            assert tenant.command("CLIENT", "KILL", "ID", foreign[b"id"]) == denied
            assert tenant.command("CLIENT", "NO-EVICT", "ON")[0] == b"-"

            info = text(tenant.command("INFO", "ALL"), protocol)
            assert b"# Server" in info and b"connected_clients:" not in info and b"total_commands" not in info
            assert b"rdb_last_save_time:" not in info and b"# Replication" not in info
            assert b"connected_clients:" in text(operator.command("INFO", "ALL"), protocol)
            for command in [("STATS",), ("SLOWLOG", "LEN"), ("SLOWLOG", "GET"), ("LATENCY", "HISTOGRAM"),
                            ("LATENCY", "LATEST"), ("LATENCY", "HISTORY", "command"), ("MONITOR",)]:
                assert tenant.command(*command) == denied, command

            peer.sock.sendall(frame("AUTH", "red-token") + frame("CLIENT", "INFO"))
            assert peer.reply() == ok and fields(peer.reply(), protocol)[0][b"name"] == b"peer"
            assert names(tenant) == {b"tenant"}
            assert names(other) == {b"other", b"peer"}
            assert peer.command("HELLO", protocol, "AUTH", "default", "blue-token")[0] != b"-"
            assert names(tenant) == {b"tenant", b"peer"}
            assert peer.command("RESET") == (b"+", b"RESET")
            assert peer.command("CLIENT", "LIST")[1].startswith(b"NOAUTH")
            assert names(tenant) == {b"tenant"}
            assert tenant.command("MULTI") == ok
            assert tenant.command("CLIENT", "LIST")[0] == b"-"
            assert tenant.command("EXEC")[1].startswith(b"EXECABORT")
            assert tenant.command("EVAL", "return redis.call('CLIENT','LIST')", 0)[0] == b"-"
            assert operator.command("NAMESPACE", "SET", "blue", "blue-new-token") == ok
            assert tenant.command("CLIENT", "LIST")[1].startswith(b"NOAUTH")
            assert tenant.command("AUTH", "blue-new-token") == ok
            assert names(tenant) == {b"tenant"}

    for protocol in (2, 3):
        with reference("kvrocks") as address:
            cases(address, protocol)
        with reference("redis") as address, Client(address) as first, Client(address) as second:
            first.command("HELLO", protocol)
            assert second.command("CLIENT", "SETNAME", "redis-peer") == ok
            assert any(row[b"name"] == b"redis-peer" for row in fields(first.command("CLIENT", "LIST"), protocol))
        with tempfile.TemporaryDirectory() as data, daemon(data, KVSLATE_PASSWORD=password,
                KVSLATE_OPERATOR_PASSWORD=operator_password) as (_, address):
            cases(address, protocol, local=True)
    print("connection: CLIENT namespace isolation and diagnostics passed")


def client_controls():
    ok = (b"+", b"OK")
    queued = (b"+", b"QUEUED")

    def fields(reply, expected=b"$"):
        tag, body = reply
        assert tag == expected, reply
        if tag == b"=":
            assert body[:4] == b"txt:"
            body = body[4:]
        return [dict(field.split(b"=", 1) for field in line.split()) for line in body.splitlines()]

    def cases(address, server):
        local, rocks = server == "kvslate", server == "kvrocks"
        with Client(address) as operator, Client(address) as client, Client(address) as peer:
            if local:
                assert peer.command("CLIENT", "PAUSE", 1000) == (b"-", b"NOPERM Kvslate operator capability required")
                assert peer.command("CLIENT", "KILL", "SKIPME", "no") == (b"-", b"NOPERM Kvslate operator capability required")
                assert operator.command("AUTH", "operator", "fixture-operator") == ok
            for proto in (2, 3):
                assert client.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                assert client.command("CLIENT", "SETNAME", "wire-client") == ok
                assert client.command("CLIENT", "SETINFO", "LIB-NAME", "test-lib") == ok
                assert client.command("CLIENT", "SETINFO", "LIB-VER", "1.0") == ok
                [entry] = fields(client.command("CLIENT", "INFO"), b"=" if proto == 3 else b"$")
                assert entry[b"name"] == b"wire-client" and entry[b"lib-name"] == b"test-lib"
                assert entry[b"lib-ver"] == b"1.0"
                assert int(entry[b"age"]) >= 0 and int(entry[b"id"]) > 0
                if not rocks:
                    assert entry[b"resp"] == str(proto).encode()
                rows = fields(operator.command("CLIENT", "LIST"))
                assert entry[b"id"] in {row[b"id"] for row in rows}
                if rocks:
                    assert operator.command("CLIENT", "LIST", "ID", entry[b"id"])[0] == b"-"
                    assert operator.command("CLIENT", "LIST", "TYPE", "replica")[0] == b"-"
                else:
                    [selected] = fields(operator.command("CLIENT", "LIST", "ID", entry[b"id"]))
                    assert selected[b"name"] == b"wire-client"
                    assert fields(operator.command("CLIENT", "LIST", "TYPE", "replica")) == []

                client.sock.sendall(
                    frame("CLIENT", "REPLY", "SKIP") + frame("ECHO", "skipped")
                    + frame("CLIENT", "REPLY", "OFF") + frame("ECHO", "off")
                    + frame("CLIENT", "REPLY", "ON") + frame("ECHO", b"end\x00\xff")
                )
                assert client.reply() == ok
                assert client.reply() == (b"$", b"end\x00\xff")
                assert client.command("CLIENT", "REPLY", "bogus") == (b"-", b"ERR syntax error")

            assert operator.command("CLIENT", "PAUSE", 1500, "WRITE") == ok
            assert peer.command("GET", "paused-write") == (b"$", None)
            client.sock.sendall(frame("SET", "paused-write", b"\x00\xff"))
            assert not select.select([client.sock], [], [], 0.03)[0]
            assert operator.command("CLIENT", "UNPAUSE") == ok
            assert client.reply() == ok
            assert peer.command("GET", "paused-write") == (b"$", b"\x00\xff")
            assert operator.command("CLIENT", "PAUSE", 250, "ALL") == ok
            client.sock.sendall(frame("PING"))
            assert not select.select([client.sock], [], [], 0.03)[0]
            assert client.reply() == (b"+", b"PONG")
            negative = b"ERR value is not an integer or out of range" if rocks else b"ERR timeout is negative"
            assert operator.command("CLIENT", "PAUSE", -1) == (b"-", negative)
            assert client.command("PING") == (b"+", b"PONG")
            if local:
                assert client.command("WATCH", "paused-write") == ok
                assert client.command("MULTI") == ok
                assert client.command("SET", "forbidden", "v") == queued
                assert client.command("CLIENT", "INFO") == (
                    b"-", b"ERR command is unavailable inside Kvslate MULTI"
                )
                assert client.command("EXEC")[1].startswith(b"EXECABORT")
                assert peer.command("GET", "forbidden") == (b"$", None)
                assert client.command("CLIENT", "SETNAME", "x" * 4096) == ok
                assert client.command("CLIENT", "SETNAME", "y" * 4097)[0] == b"-"
                assert client.command("CLIENT", "GETNAME") == (b"$", b"x" * 4096)
                assert client.command("RESET") == (b"+", b"RESET")
                [reset] = fields(client.command("CLIENT", "INFO"))
                assert reset[b"lib-name"] == reset[b"lib-ver"] == reset[b"name"] == b""

            if local:
                with Client(address) as abandoned:
                    [before] = fields(abandoned.command("CLIENT", "INFO"))
                    assert operator.command("CLIENT", "PAUSE", 3000, "ALL") == ok
                    abandoned.sock.sendall(frame("SET", "paused-disconnect", "v"))
                deadline = time.monotonic() + 1
                while fields(operator.command("CLIENT", "LIST", "ID", before[b"id"])):
                    assert time.monotonic() < deadline, "paused connection remained after disconnect"
                    time.sleep(0.01)
                with Client(address) as rescuer:
                    assert rescuer.command("AUTH", "operator", "fixture-operator") == ok
                    assert rescuer.command("CLIENT", "UNPAUSE") == ok
                assert peer.command("GET", "paused-disconnect") == (b"$", None)

            [operator_entry] = fields(operator.command("CLIENT", "INFO"))
            skip = ("SKIPME", "yes") if rocks else ()
            assert operator.command("CLIENT", "KILL", "ID", operator_entry[b"id"], *skip) == (b":", 0)
            assert operator.command("CLIENT", "KILL", "ID", entry[b"id"]) == (b":", 1)
            assert client.reader.read(1) == b""
            [peer_entry] = fields(peer.command("CLIENT", "INFO"))
            assert operator.command("CLIENT", "KILL", peer_entry[b"addr"]) == ok
            assert peer.reader.read(1) == b""
            assert operator.command("CLIENT", "KILL", "ID", operator_entry[b"id"], "SKIPME", "no") == (b":", 1)
            assert operator.reader.read(1) == b""

    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            cases(address, server)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_OPERATOR_PASSWORD="fixture-operator") as (proc, address):
            cases(address, "kvslate")
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address), Client(address) as reopened:
            assert reopened.command("GET", "forbidden") == (b"$", None)
            assert reopened.command("GET", "paused-write") == (b"$", b"\x00\xff")
            assert reopened.command("CLIENT", "GETNAME") == (b"$", None)
    print("connection: CLIENT controls checked against both pins with cancellation and SIGKILL")


def info_sections():
    def text(reply, proto):
        tag, value = reply
        assert tag == (b"=" if proto == 3 else b"$"), reply
        if proto == 3:
            assert value.startswith(b"txt:")
            return value[4:]
        return value

    def fields(body):
        return dict(line.split(b":", 1) for line in body.splitlines() if b":" in line)

    def cases(address, local=False):
        with Client(address) as c, Client(address) as peer:
            assert peer.command("PING") == (b"+", b"PONG")
            for proto in (2, 3):
                assert c.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                combined = text(c.command("INFO", "server", "CLIENTS", "clientS"), proto)
                assert combined.count(b"# Server\r\n") == combined.count(b"# Clients\r\n") == 1
                assert b"# Stats\r\n" not in combined
                data = fields(combined)
                assert int(data[b"connected_clients"]) >= 2
                assert int(data[b"uptime_in_seconds"]) >= 0
                assert abs(int(data[b"server_time_usec"]) / 1_000_000 - time.time()) < 5
                if local:
                    assert int(data[b"tcp_port"]) == address[1] and int(data[b"maxclients"]) == 128
                initial = fields(text(c.command("INFO", "STATS"), proto))
                c.sock.sendall(frame("PING") + frame("ECHO", b"\x00\xff") + frame("INFO", "stats"))
                assert [c.reply(), c.reply()] == [(b"+", b"PONG"), (b"$", b"\x00\xff")]
                current = fields(text(c.reply(), proto))
                assert int(current[b"total_commands_processed"]) >= int(initial[b"total_commands_processed"]) + 3
                for key in (b"total_net_input_bytes", b"total_net_output_bytes"):
                    assert int(current[key]) > int(initial[key])
                assert text(c.command("INFO", b"none\0\xff"), proto) == b""
                default = text(c.command("INFO"), proto)
                assert all(section in default for section in (b"# Server", b"# Clients", b"# Stats"))
            if local:
                assert c.command("WATCH", "discard-info") == (b"+", b"OK")
                assert c.command("MULTI") == (b"+", b"OK")
                assert c.command("SET", "discard-info", "v") == (b"+", b"QUEUED")
                assert c.command("INFO", "stats")[0] == b"-"
                assert c.command("EXEC")[1].startswith(b"EXECABORT")
                assert c.command("GET", "discard-info") == (b"_", None)

    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            cases(address)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address):
            cases(address, True)
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address), Client(address) as client:
            stats = fields(text(client.command("INFO", "stats"), 2))
            assert stats[b"total_connections_received"] == stats[b"total_commands_processed"] == b"1"
            assert client.command("GET", "discard-info") == (b"$", None)
    print("connection: INFO typed sections and counter deltas checked against both pins")


def diagnostics():
    ok = (b"+", b"OK")
    token = b"\x00\xffdiagnostic-secret"
    key = b"diag\x00"
    absent = "absent-key"

    def mapping(reply, proto):
        tag, entries = reply
        assert tag == (b"*" if proto == 2 else b"%")
        return dict(zip(entries[::2], entries[1::2])) if proto == 2 else dict(entries)

    def probes(address, server):
        local, rocks = server == "kvslate", server == "kvrocks"
        with Client(address) as client, Client(address) as observer:
            if local:
                for args in [("MONITOR",), ("SLOWLOG", "RESET"), ("LATENCY", "RESET")]:
                    assert client.command(*args) == (b"-", b"NOPERM Kvslate operator capability required")
                assert observer.command("AUTH", "operator", "diag-operator") == ok
            else:
                assert observer.command("CONFIG", "SET", "slowlog-log-slower-than", 0) == ok
            for proto in (2, 3):
                assert client.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                assert observer.command("SLOWLOG", "RESET") == ok
                client.sock.sendall(frame("SET", key, token) + frame("MEMORY", "USAGE", key))
                assert client.reply() == ok
                tag, used = client.reply()
                assert tag == b":" and used > len(token)
                assert client.command("MEMORY", "USAGE", absent) == (b"$" if proto == 2 else b"_", None)
                if local:
                    assert client.command("MEMORY", "USAGE", key, "SAMPLES", 0) == (b":", used)
                    assert client.command("MEMORY", "USAGE", key, "SAMPLES", 1)[0] == b"-"
                elif rocks:
                    assert client.command("MEMORY", "USAGE", key, "SAMPLES", 0) == (b"-", b"ERR wrong number of arguments")
                else:
                    assert client.command("MEMORY", "USAGE", key, "SAMPLES", 0) == (b":", used)
                encoding = client.command("OBJECT", "ENCODING", key)
                if rocks:
                    assert encoding == (b"-", b"ERR object subcommand must be dump")
                else:
                    assert encoding == (b"$", b"inline" if local else b"embstr")
                dump = client.command("OBJECT", "DUMP", key)
                if rocks or local:
                    assert dump[0] == b"*"
                    pairs = dict(zip(dump[1][::2], dump[1][1::2]))
                    assert pairs[(b"$", b"type")] == (b"$", b"string")
                    assert client.command("OBJECT", "DUMP", absent) == (b"*", [])
                    if local:
                        assert pairs[(b"$", b"size")] == (b"$", str(len(token)).encode())
                else:
                    assert dump[0] == b"-"
                stats_tag, stats = client.command("STATS")
                if server == "redis":
                    assert stats_tag == b"-" and stats.startswith(b"ERR unknown command")
                else:
                    assert stats_tag == b"$"
                    measured = json.loads(stats)
                    if local:
                        assert measured["kvslate.total_commands_processed"] > 0
                    else:
                        assert any(name.startswith("rocksdb.") for name in measured)
                histogram = mapping(client.command("LATENCY", "HISTOGRAM", "set"), proto)
                if rocks:
                    assert histogram == {}
                else:
                    counters = mapping(histogram[(b"$", b"set")], proto)
                    assert counters[(b"$", b"calls")][1] >= 1
                    buckets = mapping(counters[(b"$", b"histogram_usec")], proto)
                    assert max(value[1] for value in buckets.values()) == counters[(b"$", b"calls")][1]
                for args in [("LATEST",), ("HISTORY", "command")]:
                    samples = client.command("LATENCY", *args)
                    assert samples == ((b"-", b"ERR Unknown LATENCY subcommand or wrong number of arguments")
                                       if rocks else (b"*", []))
                assert observer.command("LATENCY", "RESET", "command") == (b":", 0)
                assert client.command("SLOWLOG", "LEN")[1] > 0
                slowlog = client.command("SLOWLOG", "GET", -1)
                assert slowlog[0] == b"*"
                entries = [entry for _, entry in slowlog[1] if entry[3][1][0][1].lower() == b"set"]
                assert len(entries) == 1
                assert [field[0] for field in entries[0]] == [b":", b":", b":", b"*", b"$", b"$"]
                assert entries[0][3][1] == ([(b"$", b"set")] if local else [(b"$", b"SET"), (b"$", key), (b"$", token)])
                if not rocks:
                    assert client.command("SLOWLOG", "GET", 0) == (b"*", [])
                    assert client.command("SLOWLOG", "GET", -2) == (b"-", b"ERR count should be greater than or equal to -1")
                else:
                    assert client.command("SLOWLOG", "GET", 0)[1]

            if local:
                assert observer.command("CONFIG", "SET", "slowlog-log-slower-than", 0) == ok
                assert observer.command("SLOWLOG", "RESET") == ok
                pipeline_key = "diag-pipeline"
                client.sock.sendall(
                    frame("SET", pipeline_key, 1) + frame("GET", pipeline_key) + frame("INCR", pipeline_key)
                )
                assert [client.reply() for _ in range(3)] == [ok, (b"$", b"1"), (b":", 2)]
                tag, entries = observer.command("SLOWLOG", "GET", 3)
                assert tag == b"*"
                assert [entry[3][1][0][1] for _, entry in entries] == [b"incr", b"get", b"set"]
                assert observer.command("CONFIG", "SET", "slowlog-log-slower-than", 10_000) == ok
            assert observer.command("MONITOR") == ok
            if local:
                assert client.command("AUTH", "operator", "diag-operator") == ok
                assert client.command("CLIENT", "SETNAME", "private-client-name") == ok
            assert client.command("SET", key, token) == ok
            monitor = observer.reply()
            assert monitor[0] == b"+" and b'"set"' in monitor[1].lower()
            if local:
                assert monitor[1].endswith(b'"set"') and b"diagnostic-secret" not in monitor[1]
                assert observer.command("RESET") == (b"+", b"RESET")
                assert client.command("SET", key, token) == ok
                assert not select.select([observer.sock], [], [], 0.03)[0]
                assert client.command("COMMAND", "GETKEYS", "MEMORY", "USAGE", key) == (b"*", [(b"$", key)])
                assert client.command("COMMAND", "GETKEYS", "OBJECT", "DUMP", key) == (b"*", [(b"$", key)])
                assert client.command("WATCH", key) == ok
                assert client.command("MULTI") == ok
                assert client.command("MEMORY", "USAGE", key) == (b"+", b"QUEUED")
                assert client.command("OBJECT", "ENCODING", key) == (b"+", b"QUEUED")
                assert client.command("EXEC") == (b"*", [(b":", used), (b"$", b"inline")])
                payload = b"\0" * (480 * 1024)
                for i in range(4):
                    assert client.command("HSET", "diag-limit", i, payload) == (b":", 1)
                assert client.command("MEMORY", "USAGE", "diag-limit")[0] == b":"
                assert client.command("HSET", "diag-limit", "fifth", payload) == (b":", 1)
                assert client.command("MEMORY", "USAGE", "diag-limit") == (
                    b"-", b"ERR Kvslate MEMORY USAGE exceeds its measurement limit"
                )
                assert client.command("HGET", "diag-limit", "fifth") == (b"$", payload)
                for start in range(0, 4096, 256):
                    fields = [item for index in range(start, start + 256) for item in (index, "v")]
                    assert client.command("HSET", "diag-rows", *fields) == (b":", 256)
                assert client.command("MEMORY", "USAGE", "diag-rows")[0] == b":"
                assert client.command("HSET", "diag-rows", 4096, "v") == (b":", 1)
                assert client.command("MEMORY", "USAGE", "diag-rows")[0] == b"-"
                assert client.command("HLEN", "diag-rows") == (b":", 4097)

    for server in ("redis", "kvrocks"):
        with reference(server) as addr:
            probes(addr, server)
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_OPERATOR_PASSWORD="diag-operator", KVSLATE_FLUSH_MS="60") as (proc, address):
            probes(address, "kvslate")
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address), Client(address) as client:
            assert client.command("SLOWLOG", "LEN") == (b":", 0)
            assert client.command("GET", key) == (b"$", token)
            assert client.command("MEMORY", "USAGE", key)[0] == b":"
            assert client.command("LATENCY", "HISTOGRAM", "set") == (b"*", [])
    print("connection: diagnostics checked against both pins, including redaction, limits and SIGKILL")


def configuration():
    from pathlib import Path

    ok = (b"+", b"OK")
    threshold = "slowlog-log-slower-than"
    capacity = "slowlog-max-len"
    latency = "latency-monitor-threshold"

    def config_map(reply, proto):
        tag, entries = reply
        assert tag == (b"%" if proto == 3 else b"*"), reply
        pairs = entries if proto == 3 else zip(entries[::2], entries[1::2])
        return {key.decode(): value.decode() for ((_, key), (_, value)) in pairs}

    def values(client, proto, *patterns):
        return config_map(client.command("CONFIG", "GET", *patterns), proto)

    for server in ("redis", "kvrocks"):
        with reference(server) as address, Client(address) as client:
            for proto in (2, 3):
                assert client.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                assert client.command("CONFIG", "SET", threshold, 1) == ok
                assert values(client, proto, threshold) == {threshold: "1"}
                assert values(client, proto, "rocksdb.does-not-exist") == {}
                both = client.command("CONFIG", "GET", threshold, capacity)
                if server == "redis":
                    assert set(config_map(both, proto)) == {threshold, capacity}
                else:
                    assert both == (b"-", b"ERR wrong number of arguments")
            assert client.command("CONFIG", "REWRITE") == (
                ok if server == "kvrocks" else (b"-", b"ERR The server is running without a config file")
            )
    with tempfile.TemporaryDirectory() as data:
        path = Path(data) / "operators.conf"
        env = dict(KVSLATE_OPERATOR_PASSWORD="config-operator", KVSLATE_CONFIG_FILE=str(path), KVSLATE_FLUSH_MS="60")
        with daemon(data, **env) as (proc, address), Client(address) as client, Client(address) as default:
            for args in [("GET", "*"), ("SET", capacity, 0), ("REWRITE",)]:
                assert default.command("CONFIG", *args) == (b"-", b"NOPERM Kvslate operator capability required")
            assert client.command("AUTH", "operator", "config-operator") == ok
            assert values(client, 2, "SLOWLOG-*") == {capacity: "128", threshold: "10000"}
            assert client.command("HELLO", 3, "AUTH", "operator", "config-operator")[0] == b"%"
            assert values(client, 3, "*", threshold, "requirepass") == {capacity: "128", threshold: "10000", latency: "0"}
            assert client.command("CONFIG", "GET", "rocksdb.does-not-exist") == (
                b"-", b"ERR Kvslate does not expose backend fields through CONFIG"
            )
            assert client.command("CONFIG", "GET", "x" * 128)[0] == b"-"
            for name, value in [(latency, -1), (threshold, b"nan\0"), (capacity, 1025), ("rocksdb.does-not-exist", 1)]:
                assert client.command("CONFIG", "SET", capacity, 0, name, value)[0] == b"-"
                assert values(client, 3, capacity) == {capacity: "128"}
            assert client.command("CONFIG", "SET", capacity, 2, threshold, 0, latency, 1) == ok
            assert client.command("SET", "config-reopen", b"\x00\xff") == ok
            assert client.command("SET", "config-reopen", b"\x00\xffv") == ok
            assert client.command("LATENCY", "HISTORY", "command")[1]
            assert client.command("LATENCY", "LATEST")[1][0][1][0] == (b"$", b"command")
            assert client.command("LATENCY", "RESET", "command") == (b":", 1)
            assert client.command("LATENCY", "HISTORY", "command") == (b"*", [])
            assert client.command("SLOWLOG", "LEN") == (b":", 2)
            assert client.command("WATCH", "config-reopen") == ok
            assert client.command("MULTI") == ok
            assert client.command("SET", "config-aborted", "v") == (b"+", b"QUEUED")
            assert client.command("CONFIG", "SET", capacity, 0)[0] == b"-"
            assert client.command("EXEC")[1].startswith(b"EXECABORT")
            assert client.command("GET", "config-aborted") == (b"_", None)
            assert values(client, 3, capacity) == {capacity: "2"}
            client.sock.sendall(frame("CONFIG", "REWRITE") + frame("CONFIG", "GET", "*"))
            assert client.reply() == ok
            assert config_map(client.reply(), 3) == {capacity: "2", threshold: "0", latency: "1"}
            assert set(path.read_text().splitlines()) == {f"{capacity} 2", f"{threshold} 0", f"{latency} 1"}
            assert path.stat().st_mode & 0o777 == 0o600
            assert client.command("CONFIG", "SET", capacity, 5) == ok
            proc.kill()
            proc.wait()
        with daemon(data, **env) as (_, address), Client(address) as client:
            assert client.command("AUTH", "operator", "config-operator") == ok
            assert values(client, 2, "*") == {capacity: "2", threshold: "0", latency: "1"}
            assert client.command("GET", "config-reopen") == (b"$", b"\x00\xffv")
            assert client.command("GET", "config-aborted") == (b"$", None)

    with tempfile.TemporaryDirectory() as data:
        for extra in ({}, {"KVSLATE_CONFIG_FILE": str(Path(data) / "missing-dir" / "settings")}):
            with daemon(data, KVSLATE_OPERATOR_PASSWORD="config-operator", **extra) as (_, address), Client(address) as client:
                assert client.command("AUTH", "operator", "config-operator") == ok
                reply = client.command("CONFIG", "REWRITE")
                assert reply[0] == b"-"
                assert reply[1].startswith(b"ERR Kvslate CONFIG REWRITE failed" if extra else b"ERR The server is running without a config file")
    print("connection: CONFIG authorization, atomic changes and SIGKILL persistence passed against both pins")


def review_commands():
    commands = [
        "APPLYBATCH", "BGSAVE", "COMPACT", "DEBUG", "DIGEST", "DISK", "FLUSHBACKUP",
        "FLUSHBLOCKCACHE", "FLUSHMEMTABLE", "KMETADATA", "KPROFILE", "LASTSAVE",
        "PERFLOG", "POLLUPDATES", "RDB", "SHUTDOWN", "SST", "_DB_NAME",
        "_FETCH_FILE", "_FETCH_META",
    ]
    for server in ("redis", "kvrocks"):
        with reference(server) as address, Client(address) as client:
            tag, metadata = client.command("COMMAND", "INFO", *commands)
            assert tag == b"*"
            found = [name for name, (kind, _) in zip(commands, metadata, strict=True) if kind == b"*"]
            assert found == (commands if server == "kvrocks" else ["BGSAVE", "DEBUG", "LASTSAVE", "SHUTDOWN"])
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address), Client(address) as client:
            unregistered = [name for name in commands if name not in ("BGSAVE", "LASTSAVE", "SHUTDOWN")]
            for proto in (2, 3):
                assert client.command("HELLO", proto)[0] == (b"*" if proto == 2 else b"%")
                client.sock.sendall(b"".join(frame(name.lower(), b"\r\n\0\xff") for name in unregistered))
                for name in unregistered:
                    tag, error = client.reply()
                    assert tag == b"-" and error.startswith(f"ERR {name} ".encode()), (name, tag, error)
                    assert b"\x00" not in error and b"\r" not in error and b"\n" not in error
                missing = (b"$" if proto == 2 else b"_", None)
                assert client.command("COMMAND", "INFO", *unregistered) == (b"*", [missing] * len(unregistered))
                assert client.command("PING") == (b"+", b"PONG")
            assert client.command("WATCH", "review-must-abort") == (b"+", b"OK")
            assert client.command("MULTI") == (b"+", b"OK")
            assert client.command("SET", "review-must-abort", "value") == (b"+", b"QUEUED")
            assert client.command("SHUTDOWN")[0] == b"-"
            assert client.command("EXEC")[1].startswith(b"EXECABORT")
            assert client.command("GET", "review-must-abort") == (b"_", None)
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address), Client(address) as reopened:
            assert reopened.command("GET", "review-must-abort") == (b"$", None)
    print("connection: 17 unregistered Review decisions checked over the wire")

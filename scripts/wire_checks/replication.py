"""TLS replication parity. Run --faults locally and --measure for latency."""

import argparse
import os
import random
import select
import socket
import socketserver
import statistics
import subprocess
import tempfile
import threading
import time
import uuid
from contextlib import ExitStack, contextmanager
from pathlib import Path

from tls_fixture import fixture

from .connection import standalone_command_queries
from .runner import ROOT, Client, DEFAULT_BINARY, admin, daemon, fixture_env, frame, published_container_address, reference

OK = (b"+", b"OK")
READONLY = (b"-", b"READONLY You can't write against a read only replica.")
PASSWORD = "fixture-default-password"
OPERATOR = "fixture-operator-password"
TENANT = "fixture-tenant-password"
ABSTTL = 2_100_000_000_000
LIBRARY = b"""#!lua name=replcheck
redis.register_function{function_name='replget', callback=function(k,a)
    return redis.call('GET', k[1]) end, flags={'no-writes'}}
redis.register_function('replincr', function(k,a) return redis.call('INCR', k[1]) end)
"""
SEED = [
    ("SET", b"string\0bytes", b"\xff\x00yes", "PXAT", ABSTTL),
    ("SETBIT", "bitmap", 91, 1),
    ("PFADD", "hll", "one", "two", "three"),
    ("HSET", "hash", "first", "a", "second", "b"),
    ("HPEXPIREAT", "hash", ABSTTL, "FIELDS", 1, "first"),
    ("RPUSH", "list", "one", b"\x00two", "three"),
    ("SADD", "set", "x", "y", "z"),
    ("ZADD", "zset", "-1.25", "a", 2, "b"),
    ("GEOADD", "geo", 2.3, -1.2, "place"),
    ("XADD", "stream", "5-0", "f", "before"),
    ("XGROUP", "CREATE", "stream", "g", 0),
    ("XREADGROUP", "GROUP", "g", "member", "STREAMS", "stream", ">"),
    ("JSON.SET", "json", "$", '{"a":[1,2],"b":true}'),
    ("BF.RESERVE", "bloom", 0.01, 100),
    ("BF.ADD", "bloom", "first"),
    ("SIADD", "integers", 11, 42, 62),
    ("TDIGEST.CREATE", "td"),
    ("TDIGEST.ADD", "td", 1, 5, 9),
    ("TS.CREATE", "series"),
    ("TS.CREATE", "rollup"),
    ("TS.CREATERULE", "series", "rollup", "AGGREGATION", "sum", 10),
    ("TS.ADD", "series", 1, 25),
    ("TS.ADD", "series", 15, 5),
    ("FUNCTION", "LOAD", LIBRARY),
    ("SET", "from-function", 10),
    ("FCALL", "replincr", 1, "from-function"),
    ("SET", "incremental", 0),
    ("NAMESPACE", "ADD", "tenant", TENANT),
]
QUERIES = [
    ("GET", b"string\0bytes"), ("PEXPIRETIME", b"string\0bytes"), ("GET", "bitmap"),
    ("PFCOUNT", "hll"), ("GET", "hll"), ("HGETALL", "hash"),
    ("HPEXPIRETIME", "hash", "FIELDS", 2, "first", "second"), ("LRANGE", "list", 0, -1),
    ("SMEMBERS", "set"), ("ZRANGE", "zset", 0, -1, "WITHSCORES"), ("GEOPOS", "geo", "place"),
    ("XRANGE", "stream", "-", "+"), ("XPENDING", "stream", "g", "-", "+", 10),
    ("JSON.GET", "json"), ("BF.INFO", "bloom"), ("BF.MEXISTS", "bloom", "first", "next"),
    ("SIRANGE", "integers", 0, 100),
    ("TDIGEST.QUANTILE", "td", 0, .5, 1), ("TS.RANGE", "series", "-", "+"),
    ("TS.RANGE", "rollup", "-", "+"), ("FUNCTION", "DUMP"),
    ("FCALL_RO", "replget", 1, "from-function"), ("GET", "incremental"),
]
WRITES = [
    ("SET", "x", 1), ("SETBIT", "x", 1, 1), ("PFADD", "x", "a"), ("HSET", "x", "a", "1"),
    ("HPEXPIRE", "hash", 5000, "FIELDS", 1, "first"), ("LPUSH", "x", 1), ("SADD", "x", "a"),
    ("ZADD", "x", 1, "a"), ("GEOADD", "x", 1, 1, "a"), ("DEL", "x"), ("EXPIRE", "x", 1),
    ("COPY", "list", "x"), ("MOVE", "list", 1), ("FLUSHDB",),
    ("NAMESPACE", "ADD", "second", "second-token"), ("XADD", "x", "*", "f", "v"),
    ("XGROUP", "SETID", "stream", "g", 0),
    ("XREADGROUP", "GROUP", "g", "member", "STREAMS", "stream", ">"),
    ("JSON.SET", "x", "$", "1"), ("BF.ADD", "bloom", "second"), ("SIADD", "integers", 5),
    ("TDIGEST.ADD", "td", 5), ("TS.ADD", "series", 50, 1), ("BLPOP", "list", 0),
    ("EVAL", "return redis.call('SET', KEYS[1], 1)", 1, "x"),
    ("EVALSHA", "2bad19be5c5fff12d71d72ac0a659332b17c7c2f", 0),
    ("FCALL", "replincr", 1, "from-function"), ("FUNCTION", "FLUSH"),
]


def until(check, timeout=20):
    deadline = time.monotonic() + timeout
    latest = None
    while time.monotonic() < deadline:
        latest = check()
        if latest:
            return latest
        time.sleep(.04)
    raise AssertionError(f"condition timed out ({latest!r})")


def good(client, *args):
    reply = client.command(*args)
    assert reply[0] != b"-", (args[:1], reply)
    return reply


def info(client, protocol=2):
    tag, payload = good(client, "INFO", "replication")
    assert tag == (b"$" if protocol == 2 else b"="), (tag, payload[:100])
    assert PASSWORD.encode() not in payload and OPERATOR.encode() not in payload
    return dict(line.split(b":", 1) for line in payload.splitlines() if b":" in line)


def node_settings(tls, ca):
    return dict(tls, KVSLATE_PASSWORD=PASSWORD, KVSLATE_OPERATOR_PASSWORD=OPERATOR,
                KVSLATE_CHANGE_CAPTURE="1", KVSLATE_REPLICATION="1",
                KVSLATE_REPLICATION_CA=str(ca), KVSLATE_FLUSH_MS="2")


def auth(client, password=OPERATOR):
    args = ("operator", password) if password == OPERATOR else (password,)
    assert client.command("AUTH", *args) == OK


def seed(client, address, trust):
    for args in SEED:
        good(client, *args)
    with Client(address, trust) as tenant:
        auth(tenant, TENANT)
        assert tenant.command("SET", "same", "tenant-data", "PXAT", ABSTTL) == OK
    assert client.command("SET", "same", "default-data") == OK
    assert client.command("SELECT", 2) == OK
    assert client.command("SET", "same", "database-two") == OK
    assert client.command("SELECT", 0) == OK


def snapshot(client, address, trust):
    values = {args: good(client, *args) for args in QUERIES}
    for args in (("SMEMBERS", "set"),):
        tag, members = values[args]
        values[args] = tag, sorted(members)
    query = ("XPENDING", "stream", "g", "-", "+", 10)
    tag, pending = values[query]
    values[query] = tag, [(entry, owner, count) for _, (entry, owner, _idle, count) in pending]
    tag, keys = good(client, "KEYS", "*")
    values["keys"] = tag, sorted(keys)
    values["count"] = good(client, "DBSIZE")
    assert values["count"] == (b":", len(keys))
    sampled = good(client, "RANDOMKEY")
    assert sampled in keys
    values["namespace_default"] = good(client, "GET", "same")
    with Client(address, trust) as tenant:
        auth(tenant, TENANT)
        values["namespace_tenant"] = good(tenant, "GET", "same"), good(tenant, "PEXPIRETIME", "same")
        values["namespace_count"] = good(tenant, "DBSIZE")
    assert client.command("SELECT", 2) == OK
    values["database_two"] = good(client, "GET", "same")
    values["database_two_count"] = good(client, "DBSIZE")
    assert client.command("SELECT", 0) == OK
    return values


def compare_data(source, source_addr, replica, replica_addr, trust):
    expected = snapshot(source, source_addr, trust)
    actual = snapshot(replica, replica_addr, trust)
    assert actual.keys() == expected.keys()
    for query in expected:
        assert actual[query] == expected[query], (query, actual[query], expected[query])


def wait_for(source, replica, count=1):
    assert source.command("WAIT", count, 4500) == (b":", count)
    def converged():
        src = info(source)
        dst = info(replica)
        return src[b"master_repl_offset"] == dst[b"slave_repl_offset"] and src[b"master_replid"] == dst[b"master_replid"]
    until(converged)


@contextmanager
def pinned_redis(root):
    # The daemon runs as the invoking UID and receives only fixture certificates.
    name = f"kvslate-repl-redis-{uuid.uuid4().hex[:12]}"
    image = (ROOT / "scripts/redis-image").read_text().strip()
    command = ["docker", "run", "-d", "--rm", "--name", name, "--user", f"{os.getuid()}:{os.getgid()}",
               "-p", "127.0.0.1::6379", "--mount", f"type=bind,source={root},target=/certs,readonly",
               "--entrypoint", "redis-server", image, "--save", "", "--appendonly", "no",
               "--port", "0", "--tls-port", "6379", "--tls-cert-file", "/certs/cert.pem",
               "--tls-key-file", "/certs/key.pem", "--tls-ca-cert-file", "/certs/ca.pem",
               "--tls-auth-clients", "no", "--tls-replication", "yes"]
    subprocess.check_call(command, stdout=subprocess.DEVNULL)
    try:
        yield published_container_address(name, 6379)
    finally:
        subprocess.run(["docker", "stop", name], stdout=subprocess.DEVNULL, check=True)


def primary_wire(actual, expected, protocol):
    assert actual.command("WAIT", 0, 100) == expected.command("WAIT", 0, 100) == (b":", 0)
    assert actual.command("WAIT", 1, 40) == expected.command("WAIT", 1, 40) == (b":", 0)
    for client, offset in ((actual, 0), (expected, 1)):
        assert client.command("ROLE") == (b"*", [(b"$", b"master"), (b":", offset), (b"*", [])])
        fields = info(client, protocol)
        assert fields[b"role"] == b"master" and fields[b"connected_slaves"] == b"0"
        assert fields[b"master_repl_offset"] == str(offset).encode()
        assert len(fields[b"master_replid"]) == 40


def standalone_wire(binary):
    zero = (b":", 0)
    pong = (b"+", b"PONG")
    queued = (b"+", b"QUEUED")
    disabled = (b"-", b"ERR This instance has cluster support disabled")
    aborted = (b"-", b"EXECABORT Transaction discarded because of previous errors.")
    invalid_arity = (b"-", b"ERR wrong number of arguments for 'cluster|info' command")
    vectors = [
        (("REPLICAOF", "nO", "ONE"), OK),
        (("SLAVEOF", "NO", "one"), OK),
        (("WAIT", 0, 0), zero),
        (("WAIT", 0, 30_000), zero),
        (("WAIT", -1, 30_000), zero),
        (("WAIT", 0, -1), (b"-", b"ERR timeout is negative")),
        (("WAIT", 0, "bad"), (b"-", b"ERR timeout is not an integer or out of range")),
        (("WAIT", 0, 2**63 - 1), (b"-", b"ERR timeout is out of range")),
        (("CLUSTER", "INFO"), disabled),
        (("CLUSTER", "HELP"), disabled),
        (("CLUSTER", "ADDSLOTS", 1), disabled),
        (("CLUSTER", "KEYSLOT", "key"), disabled),
        (("READONLY",), disabled),
        (("READWRITE",), disabled),
        (("ASKING",), disabled),
    ]

    def pipeline(client, commands):
        client.sock.sendall(b"".join(frame(*args) for args in commands))
        return [client.reply() for _ in commands]

    def cases(address, protocol, password, local):
        with Client(address) as c:
            if password:
                auth(c, password)
            elif local:
                assert c.command("ROLE") == (b"-", b"NOAUTH Authentication required.")
                auth(c, PASSWORD)
            assert c.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            standalone_command_queries(c, protocol, local)
            role = c.command("ROLE")
            replication = c.command("INFO", "replication")
            tag, payload = replication
            assert tag == (b"$" if protocol == 2 else b"=")
            assert payload.startswith(b"# Replication\r\n" if protocol == 2 else b"txt:# Replication\r\n")
            fields = dict(line.split(b":", 1) for line in payload.splitlines()[1:] if b":" in line)
            assert fields[b"role"] == b"master" and fields[b"connected_slaves"] == b"0"
            assert fields[b"master_failover_state"] == b"no-failover"
            offset = int(fields[b"master_repl_offset"])
            assert role == (b"*", [(b"$", b"master"), (b":", offset), (b"*", [])])
            assert fields[b"master_replid2"] == b"0" * 40
            assert fields[b"second_repl_offset"] == b"-1"
            for name in (b"active", b"first_byte_offset", b"histlen"):
                assert fields[b"repl_backlog_" + name] == b"0"
            if local:
                assert offset == 0 and fields[b"master_replid"] == b"0" * 40
                assert fields[b"repl_backlog_size"] == b"0"
            else:
                assert len(fields[b"master_replid"]) == 40
                assert int(fields[b"master_replid"], 16) > 0
                assert int(fields[b"repl_backlog_size"]) > 0
            assert b"# Replication\r\n" in c.command("INFO")[1]

            for args, reply in vectors:
                assert c.command(*args) == reply, args
            assert pipeline(c, [args for args, _ in vectors]) == [reply for _, reply in vectors]
            commands = [("ROLE",), ("INFO", "replication"), ("WAIT", 1, 0),
                        *(args for args, _ in vectors)]
            replies = [role, replication, zero, *(reply for _, reply in vectors)]
            assert pipeline(c, [("MULTI",), *commands, ("EXEC",)]) == [
                OK, *([queued] * len(commands)), (b"*", replies),
            ]
            assert pipeline(c, [("MULTI",), ("CLUSTER", "INFO", "extra"), ("EXEC",)]) == [
                OK, invalid_arity, aborted,
            ]
            assert pipeline(c, [("MULTI",), ("PSYNC", "?", -1), ("EXEC",)]) == [
                OK, (b"-", b"ERR Command not allowed inside a transaction"), aborted,
            ]
            started = time.monotonic()
            assert pipeline(c, [("WAIT", 1, 80), ("PING",)]) == [zero, pong]
            assert time.monotonic() - started >= 0.075
            client_id = c.command("CLIENT", "INFO")[1].split(b"id=", 1)[1].split()[0]
            c.sock.sendall(frame("WAIT", 1, 0) + frame("PING"))
            assert not select.select([c.sock], [], [], 0.12)[0]
            with Client(address) as operator:
                auth(operator)
                until(lambda: operator.command("CLIENT", "UNBLOCK", client_id) == (b":", 1))
            assert [c.reply(), c.reply()] == [zero, pong]

        with Client(address) as c:
            if password or local:
                auth(c, password or PASSWORD)
            c.command("HELLO", protocol)
            if local:
                for name in ("REPLICAOF", "SLAVEOF"):
                    assert c.command(name, "127.0.0.1", 1) == (
                        b"-", b"ERR Replication requires KVSLATE_REPLICATION=1",
                    )
                assert c.command("CLUSTERX", "VERSION") == (b"-", b"ERR CLUSTERX requires KVSLATE_CLUSTER=1")
                assert pipeline(c, [("REPLCONF", "listening-port", 12345), ("REPLCONF", "CAPA", "kvslate-v1"),
                                    ("PSYNC", "?", -1), ("PING",)]) == [
                    (b"-", b"ERR REPLCONF requires KVSLATE_REPLICATION=1"),
                    (b"-", b"ERR REPLCONF requires KVSLATE_REPLICATION=1"),
                    (b"-", b"ERR PSYNC requires KVSLATE_REPLICATION=1"), pong,
                ]
                assert c.command("ROLE") == role
            else:
                assert c.command("CLUSTERX", "VERSION")[1].startswith(b"ERR unknown command")
                assert c.command("WAITAOF", 1, 0, 0) == (
                    b"-", b"ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
                )
                assert c.command("WAITAOF", 0, 0, 0) == (b"*", [zero, zero])
                assert c.command("REPLCONF", "listening-port", 12345) == OK

    with tempfile.TemporaryDirectory() as data, reference() as redis:
        with daemon(data, binary=binary, KVSLATE_PASSWORD=PASSWORD, KVSLATE_OPERATOR_PASSWORD=OPERATOR,
                    KVSLATE_REPLICATION="0", KVSLATE_CLUSTER="0", KVSLATE_CHANGE_CAPTURE="0") as (_, address):
            with Client(redis) as c:
                assert c.command("ACL", "SETUSER", "operator", "on", f">{OPERATOR}", "~*", "+@all") == OK
            for protocol in (2, 3):
                for password in (None, OPERATOR):
                    cases(address, protocol, password, local=True)
                    cases(redis, protocol, password, local=False)
            with ExitStack() as stack:
                waiters = [stack.enter_context(Client(address)) for _ in range(33)]
                for c in waiters:
                    auth(c, PASSWORD)
                for c, args in zip(waiters, [("BLPOP", "empty", 0)] * 31 + [("WAIT", 1, 0)]):
                    c.sock.sendall(frame(*args))
                    assert not select.select([c.sock], [], [], 0.04)[0]
                assert waiters[-1].command("WAIT", 1, 80) == (b"-", b"TRYAGAIN Kvslate waiter limit")
            # Full sync creates a backlog. Run this after the fresh-primary INFO checks.
            with Client(redis) as c:
                c.sock.sendall(frame("PSYNC", "?", -1))
                assert c.reader.readline().startswith(b"+FULLRESYNC ")
    print("standalone replication, cluster and command discovery match pinned Redis wire contracts")


def check_binary(binary):
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        cert = root / "cert"
        cert.mkdir(mode=0o755)
        tls, trust, ca = fixture(cert)
        settings = node_settings(tls, ca)
        _, source_addr = stack.enter_context(daemon(root / "source", binary=binary, **settings))
        _, replica_addr = stack.enter_context(daemon(root / "replica", binary=binary, **settings))
        source = stack.enter_context(Client(source_addr, trust))
        replica = stack.enter_context(Client(replica_addr, trust))
        assert source.command("COMMAND", "DOCS", "missing") == (
            b"-", b"ERR unsupported COMMAND subcommand",
        )
        auth(source)
        auth(replica)
        ref_addr = stack.enter_context(pinned_redis(cert))

        def ready():
            try:
                with Client(ref_addr, trust) as redis:
                    return redis.command("PING") == (b"+", b"PONG")
            except (OSError, AssertionError):
                return False

        until(ready)
        redis = stack.enter_context(Client(ref_addr, trust))
        primary_wire(source, redis, 2)
        assert replica.command("REPLICAOF", *ref_addr) == (
            b"-", b"ERR upstream does not speak Kvslate replication v1")
        assert info(replica)[b"role"] == b"master"
        with Client(replica_addr, trust) as default:
            auth(default, PASSWORD)
            assert default.command("REPLICAOF", *source_addr)[1].startswith(b"NOPERM")
        with daemon(root / "wrong-auth", binary=binary, **(settings | {"KVSLATE_OPERATOR_PASSWORD": "wrong-operator"})) as (_, other):
            assert replica.command("REPLICAOF", *other) == (b"-", b"ERR upstream authentication failed")
        assert source.command("REPLCONF", "listening-port", ref_addr[1]) == redis.command(
            "REPLCONF", "listening-port", ref_addr[1]) == OK
        assert source.command("REPLCONF", "capa", "psync2") == redis.command(
            "REPLCONF", "capa", "psync2") == OK
        assert source.command("PSYNC", "?", -1) == (b"-", b"ERR PSYNC requires the Kvslate replication v1 protocol")

        assert redis.command("REPLICAOF", "127.0.0.1", 1) == OK
        seed(source, source_addr, trust)
        assert replica.command("SET", "before", "discarded") == OK
        good(replica, "NAMESPACE", "ADD", "old-identity", "stale-token")
        prior_tenant = stack.enter_context(Client(replica_addr, trust))
        auth(prior_tenant, "stale-token")
        assert replica.command("SLAVEOF", *source_addr) == OK
        wait_for(source, replica)
        assert prior_tenant.command("GET", "same")[1].startswith(b"NOAUTH")
        digest = good(replica, "TDIGEST.INFO", "td")
        good(replica, "TDIGEST.QUANTILE", "td", .5)
        assert good(replica, "TDIGEST.INFO", "td") == digest
        tag, commands = good(replica, "COMMAND", "INFO", "ROLE", "REPLICAOF", "SLAVEOF", "REPLCONF", "PSYNC", "WAIT")
        assert tag == b"*" and all(tag == b"*" for tag, _ in commands)
        compare_data(source, source_addr, replica, replica_addr, trust)
        wait_for(source, replica)
        assert replica.command("GET", "before") == (b"$", None)
        assert replica.command("REPLICAOF", "NO", "ONE")[1].startswith(b"ERR promotion refused")
        for args in WRITES:
            assert replica.command(*args) == READONLY, args
        assert replica.command("MULTI") == OK
        assert replica.command("EVAL", "return 1", 0) == READONLY
        assert replica.command("EXEC")[1].startswith(b"EXECABORT")
        assert replica.command("EVAL_RO", "return redis.call('GET', KEYS[1])", 1, "same") == (b"$", b"default-data")
        replica_wait = replica.command("WAIT", 1, 40)
        redis_wait = redis.command("WAIT", 1, 40)
        assert replica_wait == (b"-", b"ERR WAIT cannot be used with replica instances.")
        assert redis_wait[0] == replica_wait[0] and redis_wait[1].startswith(replica_wait[1])
        assert replica.command("SET", "parity", 1) == redis.command("SET", "parity", 1) == READONLY

        for protocol in (2, 3):
            if protocol == 3:
                assert replica.command("HELLO", 3)[0] == redis.command("HELLO", 3)[0] == b"%"
                assert source.command("HELLO", 3)[0] == b"%"
            for client in (replica, redis):
                tag, role = client.command("ROLE")
                assert tag == b"*" and [item[0] for item in role] == [b"$", b"$", b":", b"$", b":"]
                assert role[0] == (b"$", b"slave")
                fields = info(client, protocol)
                assert fields[b"role"] == b"slave" and fields[b"slave_read_only"] == b"1"
                assert fields[b"master_host"] == b"127.0.0.1" and fields[b"connected_slaves"] == b"0"
            tag, primary = source.command("ROLE")
            assert tag == b"*" and primary[0] == (b"$", b"master") and primary[1][0] == b":"
            assert primary[2][0] == b"*" and len(primary[2][1]) == 1, primary
            peer_tag, (ip, port, offset) = primary[2][1][0]
            assert peer_tag == b"*" and ip == (b"$", b"127.0.0.1")
            assert port == (b"$", str(replica_addr[1]).encode())
            assert offset[0] == b"$" and 0 < int(offset[1]) <= primary[1][1]
            assert source.command("WAIT", 0, 40) == (b":", 1)
        assert source.command("HELLO", 2)[0] == replica.command("HELLO", 2)[0] == b"*"
        with Client(replica_addr, trust) as subscriber:
            auth(subscriber)
            assert subscriber.command("SUBSCRIBE", "repl-publish")[1][0] == (b"$", b"subscribe")
            assert source.command("PUBLISH", "repl-publish", "upstream") == (b":", 0)
            assert replica.command("PUBLISH", "repl-publish", "local") == (b":", 1)
            assert subscriber.reply()[1][-1] == (b"$", b"local")

        for index in range(24):
            assert source.command("INCR", "incremental") == (b":", index + 1)
            good(source, "HSET", "hash", f"runtime-{index}", f"\0{index}")
            good(source, "ZADD", "zset", -index, f"member-{index}")
            good(source, "RPUSH", "list", index)
            good(source, "SADD", "set", index)
            good(source, "BF.ADD", "bloom", "next")
            good(source, "SIADD", "integers", index)
            good(source, "TDIGEST.ADD", "td", index)
            good(source, "TS.ADD", "series", 30 + index, index)
        assert source.command("MULTI") == OK
        assert source.command("EVAL", "return redis.call('INCR', KEYS[1])", 1, "incremental") == (b"+", b"QUEUED")
        assert source.command("XACK", "stream", "g", "5-0") == (b"+", b"QUEUED")
        assert source.command("EXEC") == (b"*", [(b":", 25), (b":", 1)])
        wait_for(source, replica)
        compare_data(source, source_addr, replica, replica_addr, trust)
        print("Replication: two-node TLS sync, logical data, read-only, PSYNC rejection and Redis 7.2.17 typed checks passed")


class Gate(socketserver.ThreadingTCPServer):
    """Close both directions of every path when a test partitions a link."""

    daemon_threads = True

    def __init__(self, backend):
        self.backend = backend
        self.lock = threading.Lock()
        self.paths = set()
        self.blocked = False
        self.bytes_left = None
        super().__init__(("127.0.0.1", 0), Forward)

    def __enter__(self):
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.cut()
        self.shutdown()
        self.server_close()
        self.thread.join()

    def cut(self):
        with self.lock:
            self.blocked = True
            for sock in self.paths:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def resume(self):
        with self.lock:
            self.bytes_left = None
            self.blocked = False


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        gate = self.server
        down = self.request
        try:
            with socket.create_connection(gate.backend, timeout=1) as up:
                with gate.lock:
                    if gate.blocked:
                        return
                    gate.paths.update((up, down))
                try:
                    peers = {up.fileno(): up, down.fileno(): down}
                    poller = select.poll()
                    for fd in peers:
                        poller.register(fd, select.POLLIN)
                    while True:
                        for fd, _ in poller.poll():
                            reader = peers[fd]
                            data = reader.recv(65536)
                            if not data:
                                return
                            if reader is up:
                                with gate.lock:
                                    if gate.bytes_left is not None:
                                        gate.bytes_left -= len(data)
                                        cut = gate.bytes_left <= 0
                                    else:
                                        cut = False
                                if cut:
                                    gate.cut()
                                    return
                            (up if reader is down else down).sendall(data)
                finally:
                    with gate.lock:
                        gate.paths.difference_update((up, down))
        except OSError:
            pass


def fixed_port(address):
    return dict(KVSLATE_LISTEN=f"{address[0]}:{address[1]}")


def kill(proc):
    proc.kill()
    assert proc.wait(timeout=15) == -9


def fault_check(binary):
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        tls, trust, ca = fixture(root)
        settings = node_settings(tls, ca)
        source_lifetime = stack.enter_context(ExitStack())
        source_proc, source_addr = source_lifetime.enter_context(daemon(root / "source", binary=binary, **settings))
        source = source_lifetime.enter_context(Client(source_addr, trust))
        auth(source)
        a_link = stack.enter_context(Gate(source_addr))
        b_link = stack.enter_context(Gate(source_addr))
        a_lifetime = stack.enter_context(ExitStack())
        a_proc, a_addr = a_lifetime.enter_context(daemon(root / "a", binary=binary, **settings))
        a = a_lifetime.enter_context(Client(a_addr, trust))
        b_lifetime = stack.enter_context(ExitStack())
        _, b_addr = b_lifetime.enter_context(daemon(root / "b", binary=binary, **settings))
        b = b_lifetime.enter_context(Client(b_addr, trust))
        auth(a)
        auth(b)
        seed(source, source_addr, trust)
        rng = random.Random(73318)
        for index in range(12):
            good(source, "SET", f"large:{index}", rng.randbytes(180_000))
        assert source.command("SET", "quiesced", "seeded") == OK

        # Cut the first snapshot after the TLS handshake and part of its payload.
        a_link.bytes_left = 880_000
        assert a.command("REPLICAOF", *a_link.server_address) == OK
        until(lambda: a_link.blocked)
        assert a.command("GET", "quiesced")[1].startswith(b"LOADING")
        assert a.command("REPLICAOF", "NO", "ONE")[1].startswith(b"ERR promotion refused")
        kill(a_proc)
        a_lifetime.close()
        a_proc, a_addr = a_lifetime.enter_context(daemon(root / "a", binary=binary, **settings))
        a = a_lifetime.enter_context(Client(a_addr, trust))
        auth(a)
        assert a.command("GET", "quiesced")[1].startswith(b"LOADING")
        a_link.resume()
        wait_for(source, a)
        assert a.command("GET", "quiesced") == (b"$", b"seeded")

        assert b.command("REPLICAOF", *b_link.server_address) == OK
        wait_for(source, b, 2)
        assert source.command("WAIT", 0, 40) == (b":", 2)
        stream = info(source)[b"master_replid"]
        assert info(a)[b"kvslate_full_syncs"] == info(b)[b"kvslate_full_syncs"] == b"1"

        # A fully synchronized replica that loses its process resumes at its persisted cursor.
        kill(a_proc)
        a_lifetime.close()
        assert source.command("SET", "replica-kill", "durable") == OK
        assert source.command("WAIT", 2, 110) == (b":", 1)
        a_proc, a_addr = a_lifetime.enter_context(daemon(root / "a", binary=binary, **settings))
        a = a_lifetime.enter_context(Client(a_addr, trust))
        auth(a)
        wait_for(source, a, 2)
        assert info(a)[b"kvslate_full_syncs"] == b"0"
        assert int(info(a)[b"kvslate_partial_syncs"]) >= 1
        assert a.command("GET", "replica-kill") == (b"$", b"durable")

        assert source.command("SET", "primary-kill", "durable") == OK
        kill(source_proc)
        source_lifetime.close()
        until(lambda: info(a)[b"master_link_status"] == b"down")
        assert a.command("REPLICAOF", "NO", "ONE")[1].startswith(b"ERR promotion refused")
        source_proc, _ = source_lifetime.enter_context(daemon(
            root / "source", binary=binary, **(settings | fixed_port(source_addr))))
        source = source_lifetime.enter_context(Client(source_addr, trust))
        auth(source)
        assert info(source)[b"master_replid"] == stream
        assert source.command("GET", "primary-kill") == (b"$", b"durable")
        assert source.command("SET", "after-primary-kill", "continued") == OK
        wait_for(source, a, 2)
        assert a.command("GET", "primary-kill") == b.command("GET", "primary-kill") == (b"$", b"durable")

        # Receiver clocks hide expired data even when the source deletes cannot arrive.
        deadline = time.time_ns() // 1_000_000 + 3000
        good(source, "SET", "expiry", "live", "PXAT", deadline)
        good(source, "HSET", "hash-expiry", "field", "live", "kept", "value")
        good(source, "HPEXPIREAT", "hash-expiry", deadline, "FIELDS", 1, "field")
        wait_for(source, a, 2)
        a_link.cut()
        b_link.cut()
        until(lambda: info(source)[b"connected_slaves"] == b"0")
        old_a = info(a)[b"slave_repl_offset"]
        assert source.command("SET", "partitioned", "not blocked") == OK
        assert source.command("WAIT", 0, 40) == (b":", 0)
        assert source.command("WAIT", 1, 120) == (b":", 0)
        assert info(a)[b"slave_repl_offset"] == old_a
        until(lambda: a.command("GET", "expiry") == (b"$", None))
        assert a.command("HGET", "hash-expiry", "field") == (b"$", None)
        assert a.command("HGET", "hash-expiry", "kept") == (b"$", b"value")
        assert info(a)[b"slave_repl_offset"] == old_a

        # Stay partitioned through the hard 4,096-record limit. Acknowledged writes
        # keep advancing, so both receivers must use a fresh checkpoint.
        for base in range(0, 4100, 100):
            source.sock.sendall(b"".join(frame("SET", "trim-counter", i) for i in range(base, base + 100)))
            replies = [source.reply() for _ in range(100)]
            assert all(reply == OK for reply in replies), replies
        assert int(info(source)[b"master_repl_offset"]) - int(old_a) > 4096
        a_link.resume()
        b_link.resume()
        wait_for(source, b, 2)
        assert info(a)[b"kvslate_full_syncs"] == b"1" and info(b)[b"kvslate_full_syncs"] == b"2"
        for client, address in ((a, a_addr), (b, b_addr)):
            assert client.command("GET", "trim-counter") == (b"$", b"4099")
            compare_data(source, source_addr, client, address, trust)

        # Withdraw the application route. Keep the direct operator path to
        # verify rejection by the fenced writer itself.
        app_route = stack.enter_context(Gate(source_addr))
        app = stack.enter_context(Client(app_route.server_address, trust))
        auth(app, PASSWORD)
        assert app.command("GET", "quiesced") == (b"$", b"seeded")
        app_route.cut()
        assert app.reader.read(1) == b""
        a_id = info(a)[b"kvslate_node_id"]
        assert source.command("SET", "sealed-history", "complete") == OK
        assert source.command("REPLCONF", "KVSLATE-FENCE", a_id) == OK
        until(lambda: info(a)[b"kvslate_promotion_ready"] == b"1")
        assert b.command("REPLICAOF", "NO", "ONE")[1].startswith(b"ERR promotion refused")
        assert source.command("SET", "stale", 1)[1].startswith(b"READONLY")
        cut = info(source)[b"kvslate_fence_offset"]
        assert info(a)[b"slave_repl_offset"] == cut
        source_lifetime.close()
        disabled = subprocess.run([binary], timeout=20, capture_output=True,
                                  env=fixture_env(root / "source", settings | {"KVSLATE_REPLICATION": "0"}))
        assert disabled.returncode != 0 and b"requires KVSLATE_REPLICATION=1" in disabled.stderr
        checkpoint = admin(root / "source", settings, "checkpoint", binary=binary)
        restored = subprocess.run([binary, "restore", checkpoint, "fence-copy"], timeout=25,
                                  env=fixture_env(root / "source", settings), capture_output=True)
        assert restored.returncode != 0 and b"fenced writer checkpoint is unsupported" in restored.stderr

        # Promotion proof survives losing the candidate process.
        kill(a_proc)
        a_lifetime.close()
        _, a_addr = a_lifetime.enter_context(daemon(root / "a", binary=binary, **settings))
        a = a_lifetime.enter_context(Client(a_addr, trust))
        auth(a)
        assert a.command("SLAVEOF", "NO", "ONE") == OK
        assert a.command("GET", "sealed-history") == (b"$", b"complete")
        assert a.command("SET", "after-promotion", "new-primary") == OK
        assert info(a)[b"master_replid"] != stream
        source_proc, _ = source_lifetime.enter_context(daemon(
            root / "source", binary=binary, **(settings | fixed_port(source_addr))))
        source = source_lifetime.enter_context(Client(source_addr, trust))
        auth(source)
        assert info(source)[b"kvslate_fenced"] == b"1"
        assert source.command("SET", "stale-after-restart", 1)[1].startswith(b"READONLY")
        assert source.command("GET", "after-promotion") == (b"$", None)
        assert b.command("REPLICAOF", *a_addr) == OK
        wait_for(a, b)
        assert b.command("GET", "after-promotion") == (b"$", b"new-primary")
        print("Replication faults: interrupted full sync, two SIGKILL recoveries, three-node WAIT, expiry under partition, retention gap and fenced promotion passed")


def measure(binary):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        tls, trust, ca = fixture(root)
        settings = node_settings(tls, ca)
        results = {mode: [] for mode in ("off", "capture", "replication")}
        for trial in range(3):
            for mode in results:
                env = settings if mode == "replication" else settings | {
                    "KVSLATE_REPLICATION": "0", "KVSLATE_CHANGE_CAPTURE": "1" if mode == "capture" else "0",
                }
                with ExitStack() as stack:
                    _, address = stack.enter_context(daemon(root / f"{mode}-{trial}", binary=binary, **env))
                    source = stack.enter_context(Client(address, trust))
                    auth(source)
                    if mode == "replication":
                        _, rep_addr = stack.enter_context(daemon(root / f"follower-{trial}", binary=binary, **env))
                        replica = stack.enter_context(Client(rep_addr, trust))
                        auth(replica)
                        assert replica.command("REPLICAOF", *address) == OK
                        until(lambda: info(source)[b"connected_slaves"] == b"1")
                    latencies, lag = [], []
                    for i in range(160):
                        start = time.perf_counter_ns()
                        assert source.command("SET", f"measure:{i % 32}", b"x" * 32) == OK
                        published = time.perf_counter_ns()
                        if i >= 20:
                            latencies.append((published - start) / 1e6)
                        if mode == "replication" and i % 5 == 0:
                            assert source.command("WAIT", 1, 4000) == (b":", 1)
                            if i >= 20:
                                lag.append((time.perf_counter_ns() - published) / 1e6)
                    samples = latencies, lag
                    results[mode].append([
                        (statistics.median(values), statistics.quantiles(values, n=100)[94])
                        for values in samples if values
                    ])
        for mode, trials in results.items():
            summary = [tuple(round(statistics.median(column), 3) for column in zip(*sample))
                       for sample in zip(*trials)]
            print(f"{mode}: median trial p50/p95 ms for durable SET and optional durable replica ACK: {summary}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=DEFAULT_BINARY)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--faults", action="store_true")
    mode.add_argument("--measure", action="store_true")
    args = parser.parse_args()
    if args.measure:
        measure(args.binary)
    elif args.faults:
        fault_check(args.binary)
    else:
        standalone_wire(args.binary)
        check_binary(args.binary)


if __name__ == "__main__":
    main()

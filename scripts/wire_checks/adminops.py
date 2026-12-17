"""Operator lifecycle, typed Redis parity, and durable shutdown checks."""

from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import uuid

from tls_fixture import fixture

from .cluster_move import ClusterFixture, RETRY, slot_of, status
from .failover import Deployment
from .replication import OK, OPERATOR, PASSWORD, auth, node_settings, until, wait_for
from .runner import ROOT, Client, admin, daemon, frame, published_container_address


SETTINGS = {"KVSLATE_OPERATOR_PASSWORD": OPERATOR}
STARTED = (b"+", b"Background saving started")
SCHEDULED = (b"+", b"Background saving scheduled")
QUEUED = (b"+", b"QUEUED")
BUSY = (b"-", b"ERR Background save already in progress")
UNSUPPORTED = (b"-", b"ERR Kvslate checkpoints require a standalone writable primary")
ABORTED = (b"-", b"EXECABORT Transaction discarded because of previous errors.")


@contextmanager
def pinned_redis(*options):
    name = f"kvslate-adminops-redis-{uuid.uuid4().hex[:12]}"
    image = (ROOT / "scripts/redis-image").read_text().strip()
    subprocess.run([
        "docker", "run", "-d", "--name", name, "-p", "127.0.0.1::6379",
        image, "redis-server", "--save", "", "--appendonly", "no", *options,
    ], check=True, stdout=subprocess.DEVNULL)
    try:
        address = published_container_address(name, 6379)

        def ready():
            try:
                with Client(address) as client:
                    return client.command("PING") == (b"+", b"PONG")
            except (OSError, AssertionError):
                return False

        until(ready)
        yield address
        assert subprocess.check_output(["docker", "wait", name], text=True, timeout=10).strip() == "0"
    finally:
        subprocess.run(["docker", "rm", "-f", name], check=True, stdout=subprocess.DEVNULL)


def persistence(client, protocol=2):
    tag, body = client.command("INFO", "persistence")
    assert tag == (b"$" if protocol == 2 else b"="), (tag, body)
    if protocol == 3:
        assert body.startswith(b"txt:")
        body = body[4:]
    assert body.startswith(b"# Persistence\r\n"), body
    return dict(line.split(b":", 1) for line in body.splitlines() if b":" in line)


def idle(client, protocol=2, after=-1):
    def done():
        fields = persistence(client, protocol)
        if (fields[b"rdb_bgsave_in_progress"] == b"0"
                and int(fields[b"rdb_last_save_time"]) > after):
            return fields
        return None
    fields = until(done, timeout=8)
    assert fields[b"rdb_last_bgsave_status"] == b"ok", fields
    return int(fields[b"rdb_last_save_time"])


def pipeline(client, commands):
    client.sock.sendall(b"".join(frame(*command) for command in commands))
    return [client.reply() for _ in commands]


def eof(client):
    try:
        assert client.reader.readline() == b""
    except ConnectionResetError:
        pass


def stop(client, *options):
    client.sock.sendall(frame("SHUTDOWN", *options))
    eof(client)


def typed_parity(protocol):
    with tempfile.TemporaryDirectory() as data, pinned_redis() as redis:
        with daemon(data, **SETTINGS) as (proc, address), Client(address) as actual, Client(redis) as ref:
            auth(actual)
            assert ref.command("ACL", "SETUSER", "operator", "on", f">{OPERATOR}", "~*", "+@all") == OK
            auth(ref)
            assert ref.command("ACL", "SETUSER", "default", "-shutdown", "-lastsave", "-bgsave") == OK
            for client in (actual, ref):
                assert client.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
                tag, metadata = client.command("COMMAND", "INFO", "shutdown", "bgsave", "lastsave")
                assert tag == b"*" and [entry[1][0] for entry in metadata] == [
                    (b"$", b"shutdown"), (b"$", b"bgsave"), (b"$", b"lastsave"),
                ]
                persistence(client, protocol)
            with Client(address) as default, Client(redis) as redis_default:
                for command in ("SHUTDOWN", "BGSAVE", "LASTSAVE"):
                    for client in (default, redis_default):
                        tag, error = client.command(command)
                        assert tag == b"-" and error.startswith(b"NOPERM "), (tag, error)
                assert pipeline(default, [("MULTI",), ("SET", "denied-exec", 1), ("LASTSAVE",), ("EXEC",)]) == [
                    OK, QUEUED, (b"-", b"NOPERM Kvslate operator capability required"), ABORTED,
                ]
            for args in (
                ("SHUTDOWN", "ABORT"), ("SHUTDOWN", "BAD"),
                ("SHUTDOWN", "SAVE", "NOSAVE"), ("SHUTDOWN", "NOW", "ABORT"),
                ("BGSAVE", "BAD"), ("LASTSAVE", "BAD"),
            ):
                assert actual.command(*args) == ref.command(*args), args
            assert actual.command("LASTSAVE") == (b":", 0)
            redis_time = ref.command("LASTSAVE")
            assert redis_time[0] == b":"
            commands = [("MULTI",), ("SET", "tx", 1), ("SHUTDOWN", "BAD"), ("EXEC",)]
            assert pipeline(actual, commands) == pipeline(ref, commands) == [
                OK, QUEUED, (b"-", b"ERR Command not allowed inside a transaction"), ABORTED,
            ]
            null = (b"$" if protocol == 2 else b"_", None)
            assert actual.command("GET", "tx") == ref.command("GET", "tx") == null
            time.sleep(max(0, redis_time[1] + 1.02 - time.time()))
            commands = [("MULTI",), ("SET", "tx", 2), ("BGSAVE", "BAD"), ("BGSAVE", "SCHEDULE"), ("EXEC",)]
            assert pipeline(actual, commands) == pipeline(ref, commands) == [
                OK, QUEUED, QUEUED, QUEUED, (b"*", [OK, (b"-", b"ERR syntax error"), SCHEDULED]),
            ]
            for client in (actual, ref):
                saved = idle(client, protocol, after=redis_time[1])
                assert client.command("LASTSAVE") == (b":", saved)
                assert abs(saved - time.time()) < 15
                result = pipeline(client, [("MULTI",), ("LASTSAVE",), ("EXEC",)])
                assert result == [OK, QUEUED, (b"*", [(b":", saved)])]
            for args in (("BGSAVE",), ("BGSAVE", "SCHEDULE")):
                for client in (actual, ref):
                    replies = pipeline(client, [("PING",), args, ("PING",)])
                    assert replies == [(b"+", b"PONG"), STARTED, (b"+", b"PONG")], (args, replies)
                    idle(client, protocol)
            last_before = actual.command("LASTSAVE")[1]
            time.sleep(max(0, last_before + 1.02 - time.time()))
            for client in (actual, ref):
                assert client.command("SET", "before-stop", "durable") == OK
                client.sock.sendall(frame("SHUTDOWN", "SAVE", "NOW", "FORCE") + frame("SET", "after-stop", "denied"))
                eof(client)
            assert proc.wait(timeout=12) == 0
        with daemon(data, **SETTINGS) as (_, address), Client(address) as reopened:
            auth(reopened)
            assert reopened.command("LASTSAVE")[1] > last_before
            assert reopened.command("GET", "tx") == (b"$", b"2")
            assert reopened.command("GET", "before-stop") == (b"$", b"durable")
            assert reopened.command("GET", "after-stop") == (b"$", None)


def checkpoint_order():
    with tempfile.TemporaryDirectory() as data:
        log = Path(data) / "checkpoint.log"
        with log.open("wb") as stderr, daemon(
            data, stderr=stderr, RUST_LOG="kvslate::admin=info", **SETTINGS,
        ) as (proc, address), Client(address) as client:
            auth(client)
            assert pipeline(client, [
                ("MULTI",), ("SET", "in-checkpoint", 1), ("BGSAVE",), ("EXEC",),
                ("SET", "after-checkpoint", 2),
            ]) == [OK, QUEUED, QUEUED, (b"*", [OK, SCHEDULED]), OK]
            idle(client, after=0)
            stop(client)
            assert proc.wait(timeout=12) == 0
        records = re.sub(r"\x1b\[[0-9;]*m", "", log.read_text())
        ids = re.findall(r"background checkpoint completed.*?id=([0-9a-f-]+)", records)
        assert len(ids) == 1, records
        assert admin(data, SETTINGS, "restore", ids[0], "restored") == "restored 2 rows"
        # The copied rows are the key and the key count of its database.
        with daemon(data, KVSLATE_LOCAL_PREFIX="restored") as (_, address), Client(address) as client:
            assert client.command("GET", "in-checkpoint") == (b"$", b"1")
            assert client.command("GET", "after-checkpoint") == (b"$", None)
            assert client.command("DBSIZE") == (b":", 1)


def interrupted_checkpoint():
    # Random payload forces real table writes. Stop as soon as INFO reports
    # work in progress, then distinguish an interrupted checkpoint on reopen.
    for _ in range(4):
        with tempfile.TemporaryDirectory() as data:
            settings = SETTINGS | {"KVSLATE_FLUSH_MS": "120"}
            with daemon(data, **settings) as (proc, address), Client(address) as client:
                auth(client)
                assert client.command("BGSAVE") == STARTED
                baseline = idle(client)
                time.sleep(max(0, baseline + 1.02 - time.time()))
                value = os.urandom(700_000)
                keys = [f"saved:{i}" for i in range(12)]
                for key in keys:
                    assert client.command("SET", key, value) == OK
                started, second, info = pipeline(
                    client, [("BGSAVE",), ("BGSAVE", "SCHEDULE"), ("INFO", "persistence")],
                )
                assert started == STARTED and second == BUSY, (started, second)
                if b"rdb_bgsave_in_progress:1" not in info[1]:
                    continue
                proc.kill()
                assert proc.wait(timeout=5) < 0
            with daemon(data, **settings) as (_, address), Client(address) as client:
                auth(client)
                saved = idle(client)
                for key in keys:
                    assert client.command("GET", key) == (b"$", value), key
                if saved == baseline:
                    return
    raise AssertionError("did not interrupt a checkpoint before its manifest commit")


def drain_connections():
    with tempfile.TemporaryDirectory() as data:
        settings = SETTINGS | {"KVSLATE_FLUSH_MS": "250", "KVSLATE_POINT_READ_SLOTS": "1"}
        with daemon(data, **settings) as (proc, address), ExitStack() as stack:
            operator, writer, waiter, sub2, sub3 = [
                stack.enter_context(Client(address)) for _ in range(5)
            ]
            auth(operator)
            assert writer.command("SET", "acknowledged", "value") == OK
            assert sub2.command("SUBSCRIBE", "channel")[0] == b"*"
            assert sub3.command("HELLO", 3)[0] == b"%"
            assert sub3.command("SUBSCRIBE", "channel")[0] == b">"
            waiter.sock.sendall(frame("BLPOP", "parked", 0))
            writer.sock.sendall(frame("SET", "concurrent", "value"))
            until(lambda: b"cmd=blpop" in operator.command("CLIENT", "LIST")[1])
            stop(operator, "NOSAVE", "NOW", "FORCE")
            eof(waiter)
            eof(sub2)
            eof(sub3)
            wire = writer.reader.readline()
            assert wire in (b"+OK\r\n", b""), wire
            assert proc.wait(timeout=12) == 0
        with daemon(data, **settings) as (_, address), Client(address) as client:
            auth(client)
            assert client.command("LASTSAVE") == (b":", 0)
            assert client.command("GET", "acknowledged") == (b"$", b"value")
            stored = client.command("GET", "concurrent")
            if wire:
                assert stored == (b"$", b"value")
            else:
                assert stored in ((b"$", b"value"), (b"$", None))


def replica():
    for protocol in (2, 3):
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            root = Path(temp)
            tls, trust, ca = fixture(root)
            settings = node_settings(tls, ca)
            _, source_addr = stack.enter_context(daemon(root / "primary", **settings))
            proc, replica_addr = stack.enter_context(daemon(root / "replica", **settings))
            source = stack.enter_context(Client(source_addr, trust))
            follower = stack.enter_context(Client(replica_addr, trust))
            auth(source)
            auth(follower)
            assert source.command("SET", "before", 1) == OK
            assert follower.command("REPLICAOF", *source_addr) == OK
            wait_for(source, follower)
            assert follower.command("HELLO", protocol)[0] == (b"*" if protocol == 2 else b"%")
            with pinned_redis("--replicaof", "127.0.0.1", "1") as address, Client(address) as ref:
                ref.command("HELLO", protocol)
                assert follower.command("LASTSAVE")[0] == ref.command("LASTSAVE")[0] == b":"
                assert follower.command("BGSAVE") == UNSUPPORTED
                assert follower.command("SHUTDOWN", "SAVE") == UNSUPPORTED
                assert ref.command("BGSAVE") == STARTED
                idle(ref, protocol)
                stop(ref, "NOSAVE", "NOW")
                stop(follower, "NOSAVE", "NOW")
            assert proc.wait(timeout=12) == 0
            assert source.command("SET", "after", 2) == OK
            _, recovered = stack.enter_context(daemon(root / "replica", **settings))
            with Client(recovered, trust) as client:
                auth(client)
                wait_for(source, client)
                assert client.command("GET", "before") == (b"$", b"1")
                assert client.command("GET", "after") == (b"$", b"2")


def cluster_move():
    with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
        cluster = ClusterFixture(stack, Path(temp), partitions=False)
        source, target = cluster.clients[:2]
        key = next(f"admin:{n}" for n in range(100) if slot_of(source, f"admin:{n}") < 5461)
        slot = slot_of(source, key)
        assert source.command("SET", key, 42) == OK
        assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1]) == OK
        transfer = status(source, slot)
        assert transfer[0] == b"sealed"
        assert source.command("INCR", key) == RETRY
        with pinned_redis("--cluster-enabled", "yes") as redis, Client(redis) as ref:
            assert source.command("LASTSAVE")[0] == ref.command("LASTSAVE")[0] == b":"
            assert source.command("BGSAVE", "SCHEDULE") == UNSUPPORTED
            assert ref.command("BGSAVE", "SCHEDULE") == STARTED
            idle(ref)
            stop(ref, "NOSAVE")
        stop(source, "NOSAVE")
        assert cluster.procs[0].wait(timeout=12) == 0
        cluster.lifetimes[0].close()
        cluster.start(0)
        assert status(cluster.clients[0], slot) == transfer
        assert cluster.clients[0].command("INCR", key) == RETRY
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0]) == OK
        assert target.command("GET", key) == (b"$", b"42")


def planned_stop(warm):
    with ExitStack() as stack:
        dep = Deployment(stack, warm=warm, operator=True)
        controller = dep.run()
        dep.completed(0)
        serving = 0
        if warm:
            with dep.client(dep.addresses[2], operator=True) as replica, dep.client() as source:
                assert replica.command("REPLICAOF", *dep.addresses[0]) == OK
                wait_for(source, replica)
            dep.call("switchover")
            dep.completed(2)
            serving = 2
        with dep.client(operator=True) as client:
            assert client.command("SET", "before-planned-stop", "durable") == OK
            stop(client, "NOSAVE")
        def stopped_state():
            state = dep.read()
            if state.get("planned_stop") == "stopped" and state["route"]["acknowledged"]:
                return state
            return None
        stopped = until(stopped_state)
        assert stopped["active"]["target"] == serving
        assert stopped["route"]["target"] is None and stopped["pending"] is None
        time.sleep(0.5)
        current = dep.read()
        assert current["last_failover"] == stopped["last_failover"] and current["pending"] is None
        assert controller.poll() is None
        assert not dep.responds(dep.stable)
        assert not dep.responds(dep.addresses[serving])
        if warm:
            assert dep.replica.wait(timeout=5) == 0
            with dep.client(dep.addresses[0], operator=True) as former:
                stop(former, "NOSAVE")
            until(lambda: not dep.responds(dep.addresses[0]))
        else:
            controller.kill()
            controller.wait(timeout=5)
            controller = dep.run()
            until(lambda: dep.read()["lease"]["holder"] != current["lease"]["holder"])
            assert controller.poll() is None and dep.read()["planned_stop"] == "stopped"
            assert not dep.responds(dep.stable)
        dep.call("switchover")
        assert dep.completed(0 if warm else 1)["cause"] == "planned"
        with dep.client() as client:
            assert client.command("GET", "before-planned-stop") == (b"$", b"durable")


def main():
    for protocol in (2, 3):
        typed_parity(protocol)
    checkpoint_order()
    interrupted_checkpoint()
    drain_connections()
    replica()
    cluster_move()
    planned_stop(False)
    planned_stop(True)
    print("admin: RESP2/RESP3 Redis parity, durable drain, SIGKILL, replicas, slot move and planned stops passed")


if __name__ == "__main__":
    main()

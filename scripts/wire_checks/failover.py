"""Failover qualification with continuous acknowledged-write histories."""

import argparse
from binascii import crc_hqx
import itertools
import statistics
from contextlib import ExitStack, suppress
import ctypes
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from uuid import uuid4

from tls_fixture import fixture
from .cluster import moved
from .replication import Gate, OK, OPERATOR, PASSWORD, auth, info, node_settings, until
from .runner import Client, DEFAULT_BINARY, fixture_env, published_container_address

SUPERVISOR = DEFAULT_BINARY.with_name("kvslate-supervisor")


def address():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()


def endpoint(addr):
    return f"{addr[0]}:{addr[1]}"


def server_pid(client):
    data = client.command("INFO", "server")[1]
    return int(next(line.split(b":")[1] for line in data.splitlines() if line.startswith(b"process_id:")))


class Deployment:
    def __init__(self, stack, warm=False, direct=False, slow_flush=False, operator=False, shard=False):
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="kvslate-failover-")))
        self.stack = stack
        self.store = self.root / "store"
        self.store.mkdir()
        self.stable, *self.addresses = [address() for _ in range(4 if warm else 3)]
        assert len({self.stable, *self.addresses}) == (4 if warm else 3)
        self.cfg = self.root / "failover.json"
        self.state = self.store / "_kvslate_failover" / "fixture" / "state.json"
        self.trust = None
        self.settings = {"KVSLATE_FLUSH_MS": "2"}
        self.children = []
        self.pids = set()
        stack.callback(self.clean_writers)
        primary_host = {"kind": "local", "binary": str(DEFAULT_BINARY),
                        "environment_file": str(self.root / "primary.json")}
        backup_host = primary_host | {"environment_file": str(self.root / "backup.json")}
        config = {
            "deployment": "fixture", "store": {"kind": "local", "directory": str(self.store)},
            "stable": endpoint(self.stable), "primary": 0, "prefix": "primary",
            "probe_interval_ms": 80, "probe_timeout_ms": 400, "failures": 3, "cooldown_ms": 500,
            "lease_ms": 2000, "handoff_timeout_ms": 15000,
            "targets": [{"address": endpoint(addr), "host": host} for addr, host in zip(
                self.addresses, [primary_host, backup_host, {"kind": "warm"}])],
        }
        if operator:
            self.settings["KVSLATE_OPERATOR_PASSWORD"] = OPERATOR
        if shard:
            self.settings["KVSLATE_CLUSTER"] = "1"
        if direct:
            self.gate = stack.enter_context(Gate(self.addresses[0]))
            config["targets"][0]["probe_address"] = endpoint(self.gate.server_address)
        if warm:
            tls, self.trust, ca = fixture(self.root)
            self.settings = node_settings(tls, ca)
            password = self.root / "password"
            operator = self.root / "operator"
            password.write_text(PASSWORD)
            operator.write_text(OPERATOR)
            config.update(tls_ca=str(ca), password_file=str(password), operator_password_file=str(operator))
            for target in config["targets"]:
                target["tls_name"] = "localhost"
            self.replica = self.spawn([DEFAULT_BINARY], env=fixture_env(
                self.store, self.settings | {
                    "KVSLATE_LISTEN": endpoint(self.addresses[2]), "KVSLATE_LOCAL_PREFIX": "replica",
                }))
            until(lambda: self.responds(self.addresses[2]))
            with self.client(self.addresses[2]) as replica:
                node = info(replica)[b"kvslate_node_id"].decode()
            config["warm"] = {"target": 2, "prefix": "replica", "node": node}
        (self.root / "primary.json").write_text(json.dumps(
            self.settings | ({"KVSLATE_FLUSH_MS": "250"} if slow_flush else {})
        ))
        (self.root / "backup.json").write_text(json.dumps(self.settings))
        self.cfg.write_text(json.dumps(config))
        if not shard:
            self.call("init")
            self.proxy = self.spawn([SUPERVISOR, "route", self.cfg])
        self.config = config

    def clean_writers(self):
        for pid in self.pids:
            with suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)

    def spawn(self, command, **kwargs):
        proc = subprocess.Popen(command, stdout=subprocess.DEVNULL, **kwargs)
        self.children.append(proc)

        def cleanup():
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)

        self.stack.callback(cleanup)
        return proc

    def call(self, command, check=True):
        return subprocess.run([SUPERVISOR, command, self.cfg], capture_output=True, check=check, timeout=15)

    def read(self):
        state = json.loads(self.state.read_text())
        if pending := state["pending"]:
            if launch := pending["launch"]:
                self.pids.add(launch["pid"])
        return state

    def run(self):
        return self.spawn([SUPERVISOR, "run", self.cfg])

    def completed(self, target):
        def check():
            state = self.read()
            if state["pending"] and state["pending"]["paused"]:
                raise AssertionError(state["pending"])
            if state["pending"] is None and state["active"] and state["active"]["target"] == target:
                return state["last_failover"]
        return until(check, timeout=25)

    def client(self, addr=None, *, operator=False):
        client = Client(addr or self.stable, self.trust)
        client.sock.settimeout(1)
        try:
            if operator:
                auth(client)
            elif self.trust:
                auth(client, PASSWORD)
        except BaseException:
            client.__exit__()
            raise
        return client

    def responds(self, addr):
        try:
            with self.client(addr) as client:
                return client.command("PING") == (b"+", b"PONG")
        except (OSError, AssertionError):
            return False

    def pid(self, addr=None):
        with self.client(addr) as client:
            pid = server_pid(client)
        self.pids.add(pid)
        return pid


class Workload:
    def __init__(self, dep):
        self.dep = dep
        self.acks = []
        self.errors = []
        self.stop = threading.Event()
        self.prefix = f"writes:{time.monotonic_ns()}:"

    def __enter__(self):
        self.thread = threading.Thread(target=self.run)
        self.thread.start()
        until(lambda: len(self.acks) >= 3)
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(timeout=10)
        assert not self.thread.is_alive()
        assert not self.errors, self.errors

    def run(self):
        number = 0
        while not self.stop.is_set():
            try:
                with self.dep.client() as client:
                    pid = server_pid(client)
                    while not self.stop.is_set():
                        key = f"{self.prefix}{number}"
                        value = f"\0{number}"
                        number += 1
                        reply = client.command("SET", key, value)
                        if reply != OK:
                            self.errors.append(reply)
                            return
                        self.acks.append((time.monotonic(), pid, key, value.encode()))
                        self.stop.wait(.015)
            except (OSError, AssertionError):
                self.stop.wait(.015)

    def check(self, old, new):
        until(lambda: sum(pid == new for _, pid, _, _ in self.acks) >= 3)
        history = list(self.acks)
        assert {pid for _, pid, _, _ in history} == {old, new}, history
        first = next(i for i, (_, pid, _, _) in enumerate(history) if pid == new)
        assert all(pid == new for _, pid, _, _ in history[first:])
        with self.dep.client() as client:
            for _, _, key, value in history:
                assert client.command("GET", key) == (b"$", value), key
        return {
            "acked": len(history),
            "client_outage_ms": round(1000 * (history[first][0] - history[first - 1][0])),
        }


def measure(summary, complete, fault_ms):
    return summary | {
        "mode": complete["mode"],
        "detection_ms": complete["detected_ms"] - fault_ms,
        "withdrawal_to_first_durable_ms": complete["first_write_ms"] - complete["withdrawal_ms"],
        "handoff_ms": complete["duration_ms"],
    }


def assert_closed(client):
    try:
        assert client.sock.recv(1) == b""
    except (ConnectionResetError, BrokenPipeError):
        pass


def cold(case, cut=None):
    with ExitStack() as stack:
        dep = Deployment(stack)
        first = dep.run()
        contender = dep.run() if case == "lease" else None
        dep.completed(0)
        old = dep.pid()
        with dep.client() as prior, dep.client(dep.addresses[0]) as isolated, Workload(dep) as load:
            raised = int(time.time() * 1000)
            if case == "hung":
                os.kill(old, signal.SIGSTOP)
            else:
                os.kill(old, signal.SIGKILL)
                dep.pids.discard(old)
            if cut:
                target_step = until(lambda: (
                    (op := dep.read()["pending"]) and op["step"] == cut and op
                ), timeout=10)
                first.kill()
                assert first.wait(timeout=5) == -signal.SIGKILL
                dep.run()
                assert target_step["mode"] == "restart"
            complete = dep.completed(1)
            new = dep.pid()
            assert new != old
            assert complete["mode"] == "restart" and complete["cause"] == "durable_probe_failed"
            assert_closed(prior)
            if case == "hung":
                os.kill(old, signal.SIGCONT)
                try:
                    reply = isolated.command("SET", "stale-write", "bad")
                except (OSError, AssertionError):
                    pass
                else:
                    assert reply != OK, reply
            summary = measure(load.check(old, new), complete, raised)
            if contender:
                assert contender.poll() is None
                assert dep.read()["route"]["generation"] == 3
            return summary


def detector(case):
    with ExitStack() as stack:
        dep = Deployment(stack, direct=True, slow_flush=case == "slow")
        dep.run()
        dep.completed(0)
        old = dep.pid()
        with Workload(dep) as load:
            before = len(load.acks)
            if case == "partition":
                dep.gate.cut()
            else:
                os.kill(old, signal.SIGSTOP)
                try:
                    time.sleep(.5)
                finally:
                    os.kill(old, signal.SIGCONT)
            until(lambda: len(load.acks) >= before + 8)
            assert dep.read()["active"]["target"] == 0
            assert dep.read()["route"]["generation"] == 1
            assert dep.read()["pending"] is None
            assert {pid for _, pid, _, _ in load.acks} == {old}
            with dep.client() as client:
                for _, _, key, value in list(load.acks):
                    assert client.command("GET", key) == (b"$", value)
            return {"acked": len(load.acks), "generation": 1}


def exchange_paths(first, second):
    libc = ctypes.CDLL(None, use_errno=True)
    first, second = os.fsencode(first), os.fsencode(second)
    if sys.platform == "darwin":
        result = libc.renamex_np(first, second, 2)  # RENAME_SWAP
    else:
        result = libc.renameat2(-100, first, -100, second, 2)  # AT_FDCWD, RENAME_EXCHANGE
    if result != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), first)


def storage_loss():
    with ExitStack() as stack:
        dep = Deployment(stack)
        dep.run()
        dep.completed(0)
        old = dep.pid()
        wal = dep.store / "primary" / "wal"
        assert wal.is_dir(), list(wal.parent.iterdir())
        saved = wal.with_name("wal-isolated")
        saved.touch(exist_ok=False)
        with dep.client() as prior, dep.client(dep.addresses[0]) as isolated, Workload(dep) as load:
            raised = int(time.time() * 1000)
            # The local object store creates missing parent directories on writes.
            exchange_paths(wal, saved)
            try:
                isolated.sock.settimeout(.2)
                try:
                    reply = isolated.command("SET", "no-wal", "test")
                except (OSError, AssertionError):
                    pass
                else:
                    assert reply != OK
                deadline = time.monotonic() + 12
                while not dep.read()["pending"]:
                    assert time.monotonic() < deadline, "writer storage loss escaped detection"
                    time.sleep(.005)
            finally:
                exchange_paths(wal, saved)
            complete = dep.completed(1)
            new = dep.pid()
            assert_closed(prior)
            return measure(load.check(old, new), complete, raised)



def warm_case(full_sync=False, cut=None):
    with ExitStack() as stack:
        dep = Deployment(stack, warm=True)
        first = dep.run()
        dep.completed(0)
        old = dep.pid()
        link = stack.enter_context(Gate(dep.addresses[0]))
        if full_sync:
            with dep.client() as client:
                for index in range(32):
                    assert client.command("SET", f"full-sync:{index}", os.urandom(128 * 1024)) == OK
            # Keep the recipient in full sync long enough to request a handoff.
            with link.lock:
                link.bytes_left = 8192
        with dep.client(dep.addresses[2], operator=True) as replica:
            assert replica.command("REPLICAOF", *link.server_address) == OK
        with dep.client() as prior, dep.client(dep.addresses[0]) as isolated, Workload(dep) as load:
            def replica_status():
                with dep.client(dep.addresses[2]) as client:
                    fields = info(client)
                    if full_sync:
                        return fields[b"role"] == b"slave" and fields[b"slave_repl_offset"] == b"-1"
                    role = client.command("ROLE")
                    return (fields[b"master_link_status"] == b"up" and fields[b"role"] == b"slave"
                            and role[1][0] == (b"$", b"slave"))

            until(replica_status)
            raised = int(time.time() * 1000)
            dep.call("switchover")
            if cut:
                until(lambda: (op := dep.read()["pending"]) and op["step"] == cut, timeout=10)
                first.kill()
                assert first.wait(timeout=5) == -signal.SIGKILL
                dep.run()
            complete = dep.completed(1 if full_sync else 2)
            new = dep.pid()
            assert complete["mode"] == ("restart" if full_sync else "promote"), complete
            assert_closed(prior)
            if not full_sync:
                assert info(isolated)[b"kvslate_fenced"] == b"1"
                assert isolated.command("SET", "stale-write", "bad")[0] == b"-"
                with dep.client() as client:
                    assert client.command("ROLE")[1][0] == (b"$", b"master")
                    fields = info(client)
                    assert fields[b"role"] == b"master" and fields[b"kvslate_fenced"] == b"0"
            assert OPERATOR not in dep.state.read_text() and PASSWORD not in dep.state.read_text()
            return measure(load.check(old, new), complete, raised)


class ShardDeployment(Deployment):
    def __init__(self, stack, *, direct=False, tls=False):
        from .cluster import NODE_IDS, topology

        super().__init__(stack, operator=True, shard=True, direct=direct)
        self.peers = [address(), address()]
        assert len(set(self.addresses + self.peers)) == 4
        self.ids = NODE_IDS
        self.replica_addr = address() if tls else None
        self.s3 = {}
        self.config.update(deployment="shard", prefix="shard", cluster=True)
        self.config.pop("stable")
        self.state = self.store / "_kvslate_failover" / "shard" / "state.json"
        desc = topology(self.ids, [self.addresses[0], *self.peers],
                        ((0, 8191), (8192, 12287), (12288, 16383)))
        if tls:
            self.replica_id = "d" * 40
            host, port = self.replica_addr
            desc += f"\n{self.replica_id} {host} {port} slave {self.ids[0]}"
            tls_vars, self.trust, self.ca = fixture(self.root)
            self.settings = node_settings(tls_vars, self.ca) | {"KVSLATE_CLUSTER": "1"}
            password = self.root / "password"
            password.write_text(PASSWORD)
            self.config.update(tls_ca=str(self.ca), password_file=str(password))
            for target in self.config["targets"]:
                target["tls_name"] = "localhost"
        self.config["shard"] = {"id": self.ids[0], "topology": desc, "version": 1}
        self.write_config()

    def write_config(self):
        for name in ("primary", "backup"):
            (self.root / f"{name}.json").write_text(json.dumps(self.settings | self.s3))
        self.cfg.write_text(json.dumps(self.config))

    def cli_env(self):
        if not self.s3:
            return os.environ
        return {key: value for key, value in os.environ.items() if not key.startswith("AWS_")} | self.s3

    def call(self, command, check=True):
        return subprocess.run([SUPERVISOR, command, self.cfg], env=self.cli_env(),
                              capture_output=True, check=check, timeout=15)

    def run(self):
        return self.spawn([SUPERVISOR, "run", self.cfg], env=self.cli_env())

    def read(self):
        if not self.s3:
            return super().read()
        state = json.loads(self.call("status").stdout)
        if (pending := state["pending"]) and (launch := pending["launch"]):
            self.pids.add(launch["pid"])
        return state

    def node_env(self, address, prefix, local_id=None):
        settings = self.settings | {
            "KVSLATE_LISTEN": endpoint(address), "KVSLATE_LOCAL_PREFIX": prefix,
        }
        if local_id:
            settings.update(KVSLATE_CLUSTER_FAILOVER_CONFIG=str(self.cfg), KVSLATE_CLUSTER_NODE_ID=local_id)
        # Peer databases stay on local disk. Only the supervised shard uses
        # the object store under test.
        if self.s3 and prefix == self.config.get("prefix"):
            settings.update(KVSLATE_S3_BUCKET=self.config["store"]["bucket"], KVSLATE_S3_PREFIX=prefix)
        return fixture_env(self.store, settings, child_env=self.cli_env())

    def start_peer(self, index):
        addr = self.peers[index]
        peer = self.spawn([DEFAULT_BINARY], env=self.node_env(addr, f"peer-{index}", self.ids[index + 1]))
        until(lambda: self.responds(addr))
        return peer

    def assert_restart_denied(self, old, ticket):
        environment = self.node_env(old, self.config["prefix"]) | {
            "KVSLATE_FAILOVER_CONFIG": str(self.cfg), "KVSLATE_FAILOVER_TARGET": str(self.addresses.index(old)),
        }
        for args, error in [
            (["managed-launch", ticket], b"no launch intent"),
            ([], b"authorized managed launch"),
        ]:
            result = subprocess.run([DEFAULT_BINARY, *args], env=environment, capture_output=True, timeout=5)
            assert result.returncode and error in result.stderr, result.stderr
            assert not self.responds(old)


class ShardTraffic:
    def __init__(self, dep, seed, expected, peer):
        self.dep = dep
        self.seed = seed
        self.expected = expected
        self.peer = peer
        self.slot = crc_hqx(seed.split("{")[1].split("}")[0].encode(), 0) % 16384
        self.stop = threading.Event()
        self.failures = []
        self.threads = []
        self.acks = {}
        self.reads = []
        self.samples = [[], []]

    def __enter__(self):
        for command in (self.write, self.read, lambda: self.healthy(0), lambda: self.healthy(1)):
            thread = threading.Thread(target=self.guarded, args=(command,))
            thread.start()
            self.threads.append(thread)
        try:
            until(lambda: len(self.acks) >= 5 and len(self.reads) >= 5
                  and all(len(series) >= 8 for series in self.samples) or self.failures)
            assert not self.failures, self.failures
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_):
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=3)
            assert not thread.is_alive()
        assert not self.failures, self.failures

    def guarded(self, run):
        try:
            run()
        except Exception as error:
            self.failures.append(error)
            self.stop.set()

    def routed(self, command):
        with self.dep.client(self.peer) as peer:
            route = peer.command("GET", command[1])
        choices = [addr for addr in self.dep.addresses if route == moved(self.slot, addr)]
        assert len(choices) == 1, route
        owner = choices[0]
        try:
            with self.dep.client(owner) as client:
                return owner, client.command(*command)
        except (OSError, AssertionError):
            return owner, None

    def write(self):
        for number in itertools.count():
            if self.stop.is_set():
                return
            key, value = f"{self.seed}:write:{number}", f"\0{number}".encode()
            owner, reply = self.routed(("SET", key, value))
            if reply == OK:
                self.acks[key] = (time.monotonic(), owner, value)
            elif reply is not None:
                assert reply[0] == b"-", reply
            self.stop.wait(.015)

    def read(self):
        while not self.stop.is_set():
            owner, reply = self.routed(("GET", self.seed))
            if reply and reply[0] != b"-":
                assert reply == (b"$", self.expected), reply
                self.reads.append((time.monotonic(), owner))
            self.stop.wait(.015)

    def healthy(self, index):
        addr = self.dep.peers[index]
        tags = ("d", "a")
        tag = tags[index]
        slot = crc_hqx(tag.encode(), 0) % 16384
        assert (8192 + 4096 * index) <= slot < (12288 + 4096 * index), slot
        key = f"{{{tag}}}shard-failover"
        with self.dep.client(addr) as client:
            while not self.stop.is_set():
                start = time.monotonic()
                assert client.command("SET", key, "available") == OK
                wrote = time.monotonic()
                assert client.command("GET", key) == (b"$", b"available")
                done = time.monotonic()
                self.samples[index].append((start, wrote - start, done - wrote))
                self.stop.wait(.015)

    def recovery(self, fault, replacement):
        def first(rows):
            return next((stamp for stamp, owner in rows if stamp >= fault and owner == replacement), None)

        write = until(lambda: first([(stamp, addr) for stamp, addr, _ in self.acks.copy().values()]))
        read = until(lambda: first(self.reads))
        assert all(owner == replacement for stamp, owner in self.reads if stamp > read + .05)
        return {
            "fault_to_new_ack_ms": round((write - fault) * 1000, 1),
            "fault_to_new_read_ms": round((read - fault) * 1000, 1),
            "write_ack_gap_ms": round((write - max(
                stamp for stamp, addr, _ in self.acks.copy().values() if stamp < write and addr != replacement
            )) * 1000, 1),
            "read_reply_gap_ms": round((read - max(
                stamp for stamp, addr in self.reads if stamp < read and addr != replacement
            )) * 1000, 1),
        }, max(write, read)

    def verify(self, owner, samples):
        with self.dep.client(owner) as client:
            for key, (_, _, value) in self.acks.items():
                assert client.command("GET", key) == (b"$", value), key
        for index, series in enumerate(self.samples):
            start, end = samples
            before = [row for row in series if row[0] < start]
            during = [row for row in series if start <= row[0] <= end]
            assert len(before) >= 8 and len(during) >= 4, (len(before), len(during))
            yield {
                "peer": index,
                "before": shard_latency(before),
                "during": shard_latency(during),
            }


def shard_latency(rows):
    def summarize(index):
        ordered = sorted(row[index] * 1000 for row in rows)
        return [round(statistics.median(ordered), 3), round(ordered[int(.95 * (len(ordered) - 1))], 3)]
    return {"samples": len(rows), "write_p50_p95_ms": summarize(1), "read_p50_p95_ms": summarize(2)}


SHARD_PYTHON_CLIENT = """
import sys
from pathlib import Path
import time
from redis.cluster import RedisCluster

port, directory, key = sys.argv[1:]
ready = Path(directory) / 'client-ready'
resume = Path(directory) / 'client-resume'
with RedisCluster(host='127.0.0.1', port=int(port), reinitialize_steps=0,
                  socket_timeout=1, socket_connect_timeout=1) as client:
    assert client.get(key) == b'before'
    slot = client.keyslot(key)
    client.nodes_manager.slots_cache[slot] = [client.get_node(host='127.0.0.1', port=int(port))]
    ready.touch()
    until = time.monotonic() + 35
    while not resume.exists() and time.monotonic() < until:
        time.sleep(.02)
    assert resume.exists()
    assert client.get(key) == b'before'
    assert str(client.get_node_from_key(key).port) == resume.read_text()
"""


def start_shard_client(dep, peer, key):
    proc = dep.spawn([
        "uv", "run", "--no-project", "--with", "redis==6.4.0", "python", "-c", SHARD_PYTHON_CLIENT,
        str(peer[1]), str(dep.root), key,
    ], start_new_session=True)

    def clean_group():
        if proc.poll() is None:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)

    dep.stack.callback(clean_group)
    until(lambda: (dep.root / "client-ready").exists() or proc.poll() is not None)
    assert proc.poll() is None
    return proc


def assert_shard_map(dep, key, slot, owner):
    version = dep.read()["cluster_publication"]["version"]
    for listener in dep.peers + [owner]:
        with dep.client(listener) as client:
            until(lambda: client.command("CLUSTERX", "VERSION") == (b"$", str(version).encode()))
            if listener != owner:
                assert client.command("GET", key) == moved(slot, owner)
            ranges = client.command("CLUSTER", "SLOTS")[1]
            assert ranges[0][1][2][1][1] == (b":", owner[1])
    return version


def assert_fixed_profile(dep, slot):
    failure = (b"-", b"ERR shard failover uses a fixed topology and does not support slot transfers")
    for i, addr in enumerate([dep.addresses[0], *dep.peers]):
        other = dep.ids[1 if i == 0 else 0]
        with dep.client(addr, operator=True) as client:
            assert client.command("CLUSTERX", "MIGRATE", slot, other) == failure
            assert client.command("CLUSTERX", "IMPORT", slot, other, "LIVE", "STEP") == failure
            assert client.command("CLUSTERX", "SETNODES", dep.config["shard"]["topology"], 500) == failure
    competing = dep.root / "competing-shard.json"
    config = dep.config | {
        "deployment": "competing", "prefix": "competing", "shard": dep.config["shard"] | {"id": dep.ids[1]},
        "targets": [dep.config["targets"][0] | {"address": endpoint(dep.peers[0])}, dep.config["targets"][1]],
    }
    competing.write_text(json.dumps(config))
    result = subprocess.run([SUPERVISOR, "init", competing], env=dep.cli_env(), capture_output=True, timeout=10)
    assert result.returncode and b"bound to a different failover configuration" in result.stderr, result.stderr


def shard_failover(*, cut=None, partition=False, hung=False, planned=False, twice=False, clients=False,
                   tls=False, baseline=None, object_store=False):
    with ExitStack() as stack:
        dep = ShardDeployment(stack, direct=partition, tls=tls or object_store)
        if object_store:
            rustfs(dep)
        key = "{b}seed"
        if baseline:
            seed_existing_shard(dep, baseline, key)
        initialized = dep.call("init", check=False)
        assert initialized.returncode == 0, initialized.stderr
        peers = [dep.start_peer(i) for i in range(len(dep.peers))]
        supervisor = dep.run()
        dep.completed(0)
        if partition:
            contender = dep.run()
        old, new = dep.addresses
        version_before = assert_shard_map(dep, key, crc_hqx(b"b", 0) % 16384, old)
        with dep.client(old) as writer:
            if baseline:
                assert writer.command("GET", key) == (b"$", b"before")
            else:
                assert writer.command("SET", key, "before") == OK
        client = start_shard_client(dep, dep.peers[0], key) if clients else None
        replica = start_shard_replica(dep, old, key) if tls else None
        with ShardTraffic(dep, key, b"before", dep.peers[0]) as traffic:
            assert_fixed_profile(dep, traffic.slot)
            previous = dep.read()["active"]
            original_pid = dep.pid(old)
            old_connection = stack.enter_context(dep.client(old))
            time.sleep(1.25)
            fault = time.monotonic()
            if partition:
                dep.gate.cut()
                # Only the probe link is cut. The original writer still accepts direct traffic.
                assert old_connection.command("SET", "{b}partition", "accepted") == OK
            elif hung:
                os.kill(original_pid, signal.SIGSTOP)
            elif planned:
                dep.call("switchover")
            else:
                os.kill(original_pid, signal.SIGKILL)
                dep.pids.discard(original_pid)
            if cut:
                until(lambda: (op := dep.read()["pending"]) and op["step"] == cut, timeout=10)
                supervisor.kill()
                assert supervisor.wait(timeout=5) == -signal.SIGKILL
                supervisor = dep.run()
            completion = dep.completed(1)
            assert completion["mode"] == "restart"
            assert completion["cause"] == ("planned" if planned else "durable_probe_failed")
            summary, recovered = traffic.recovery(fault, new)
            version = assert_shard_map(dep, key, traffic.slot, new)
            assert version > version_before
            if hung:
                os.kill(original_pid, signal.SIGCONT)
                try:
                    reply = old_connection.command("GET", key)
                except (OSError, AssertionError):
                    pass
                else:
                    raise AssertionError(reply)
            else:
                assert_closed(old_connection)
            until(lambda: not dep.responds(old))
            dep.assert_restart_denied(old, previous["ticket"])
            if partition:
                assert contender.poll() is None
                with dep.client(new) as writer:
                    assert writer.command("GET", "{b}partition") == (b"$", b"accepted")
            if client:
                (dep.root / "client-resume").write_text(str(new[1]))
                assert client.wait(timeout=15) == 0
                output = subprocess.check_output(
                    ["redis-cli", "-c", "-h", dep.peers[0][0], "-p", str(dep.peers[0][1]), "GET", key],
                    timeout=5,
                )
                assert output == b"before\n", output
            if replica:
                verify_shard_replica(dep, replica, new, key, traffic.slot)
            if twice:
                pid = dep.pid(new)
                fault2 = time.monotonic()
                os.kill(pid, signal.SIGKILL)
                dep.pids.discard(pid)
                dep.completed(0)
                summary["second"], _ = traffic.recovery(fault2, old)
                assert assert_shard_map(dep, key, traffic.slot, old) > version
                new = old
        summary["healthy"] = list(traffic.verify(new, (fault, recovered)))
        summary["acked"] = len(traffic.acks)
        peers[0].kill()
        peers[0].wait(timeout=5)
        if baseline and baseline != DEFAULT_BINARY:
            old_peer = subprocess.run(
                [baseline], env=dep.node_env(dep.peers[0], "peer-0"),
                capture_output=True, timeout=10,
            )
            assert old_peer.returncode and b"Error: Format" in old_peer.stderr, old_peer.stderr
        dep.start_peer(0)
        assert_shard_map(dep, key, traffic.slot, new)
        assert supervisor.poll() is None
        return summary


def seed_existing_shard(dep, binary, key):
    writer = dep.spawn([binary], env=dep.node_env(dep.addresses[0], dep.config["prefix"]))
    until(lambda: dep.responds(dep.addresses[0]))
    with dep.client(dep.addresses[0], operator=True) as client:
        assert client.command("CLUSTERX", "SETNODEID", dep.ids[0]) == OK
        config = dep.config["shard"]
        assert client.command("CLUSTERX", "SETNODES", config["topology"], config["version"]) == OK
        assert client.command("SET", key, "before") == OK
    writer.kill()
    writer.wait(timeout=5)


def start_shard_replica(dep, original, key):
    replica = dep.spawn([DEFAULT_BINARY], env=dep.node_env(dep.replica_addr, "replica", dep.replica_id))
    until(lambda: dep.responds(dep.replica_addr))
    with dep.client(dep.replica_addr, operator=True) as client:
        assert client.command("REPLICAOF", *original) == OK
        assert client.command("READONLY") == OK
        until(lambda: client.command("GET", key) == (b"$", b"before"))
    return replica


def verify_shard_replica(dep, replica, owner, key, slot):
    def follows(client):
        fields = info(client)
        return fields if (fields[b"master_port"] == str(owner[1]).encode()
                          and fields[b"master_link_status"] == b"up") else None

    counter = key + ":after-recovery"
    with dep.client(dep.replica_addr, operator=True) as client, dep.client(owner) as writer:
        assert client.command("READONLY") == OK
        current = until(lambda: follows(client), timeout=7)
        assert current[b"kvslate_full_syncs"] == b"1", current
        assert int(current[b"kvslate_partial_syncs"]) >= 1, current
        for number in range(1, 4):
            assert writer.command("INCR", counter) == (b":", number)
        assert writer.command("WAIT", 1, 4000) == (b":", 1)
        assert client.command("GET", key) == (b"$", b"before")
        assert client.command("GET", counter) == (b"$", b"3")
        assert client.command("SET", counter, "invalid") == moved(slot, owner)
    replica.kill()
    replica.wait(timeout=5)
    dep.spawn([DEFAULT_BINARY], env=dep.node_env(dep.replica_addr, "replica", dep.replica_id))
    until(lambda: dep.responds(dep.replica_addr))
    with dep.client(dep.replica_addr) as client, dep.client(owner) as writer:
        assert client.command("READONLY") == OK
        restarted = until(lambda: follows(client), timeout=7)
        assert restarted[b"kvslate_full_syncs"] == b"0", restarted
        assert writer.command("INCR", counter) == (b":", 4)
        assert writer.command("WAIT", 1, 4000) == (b":", 1)
        assert client.command("GET", counter) == (b"$", b"4")


def shard_journal_loss():
    with ExitStack() as stack:
        dep = ShardDeployment(stack)
        dep.call("init")
        dep.start_peer(0)
        supervisor = dep.run()
        dep.completed(0)
        old = dep.addresses[0]
        before = dep.read()["cluster_publication"]
        with dep.client(old) as writer, dep.client(dep.peers[0]) as peer:
            assert writer.command("SET", "{b}before-loss", "durable") == OK
            os.kill(supervisor.pid, signal.SIGSTOP)
            saved = dep.state.with_suffix(".hidden")
            dep.state.rename(saved)
            try:
                # The TCP session must close even when the old DB remains open.
                assert_closed(writer)
                assert peer.command("SET", "{d}during-loss", "available") == OK
                assert peer.command("GET", "{d}during-loss") == (b"$", b"available")
            finally:
                saved.rename(dep.state)
                os.kill(supervisor.pid, signal.SIGCONT)
        until(lambda: dep.responds(old))
        assert dep.read()["cluster_publication"] == before
        with dep.client(old) as writer:
            assert writer.command("GET", "{b}before-loss") == (b"$", b"durable")


def rustfs(dep):
    name = f"kvslate-shard-{uuid4().hex[:12]}"
    access, secret = uuid4().hex, uuid4().hex
    cert_dir = dep.root / "rustfs-tls"
    cert_dir.mkdir(mode=0o755)
    for source, filename in (("cert.pem", "rustfs_cert.pem"), ("key.pem", "rustfs_key.pem")):
        path = cert_dir / filename
        path.write_bytes((dep.root / source).read_bytes())
        path.chmod(0o644)
    subprocess.run([
        "docker", "run", "--detach", "--rm", "--name", name, "-p", "127.0.0.1::9000",
        "--mount", f"type=bind,source={cert_dir},target=/tls,readonly",
        "-e", f"RUSTFS_ACCESS_KEY={access}", "-e", f"RUSTFS_SECRET_KEY={secret}",
        "-e", "RUSTFS_TLS_PATH=/tls", "-e", "RUSTFS_CONSOLE_ENABLE=false",
        "rustfs/rustfs@sha256:8cc9801755448b71a786705ce76692c77e14936cccd87cf2fc31842e58f4d1ff",
    ], check=True, capture_output=True, timeout=50)
    dep.stack.callback(subprocess.run, ["docker", "stop", name], stdout=subprocess.DEVNULL, timeout=30)
    url = f"https://{endpoint(published_container_address(name, 9000))}"
    bucket, region = "kvslate-shard-fixture", "us-east-1"

    def ready():
        result = subprocess.run([
            "curl", "--fail", "--silent", "--noproxy", "*", "--max-time", "2", "--cacert", dep.ca,
            "--aws-sigv4", f"aws:amz:{region}:s3", "--user", f"{access}:{secret}",
            "-X", "PUT", f"{url}/{bucket}",
        ], capture_output=True, timeout=3)
        return result.returncode == 0

    until(ready, timeout=25)
    dep.s3 = {
        "AWS_ENDPOINT_URL": url, "AWS_ACCESS_KEY_ID": access, "AWS_SECRET_ACCESS_KEY": secret,
        "AWS_REGION": region, "AWS_ALLOW_INVALID_CERTIFICATES": "true",
        "NO_PROXY": "127.0.0.1,localhost",
    }
    dep.config["store"] = {"kind": "s3", "bucket": bucket, "region": region}
    dep.write_config()
    return name


def shard_transfer_refusal():
    from .cluster_live import cursor, prepare
    from .cluster_move import ClusterFixture, status

    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="kvslate-shard-transfer-")))
        cluster = ClusterFixture(stack, root, partitions=True)
        source, target, observer = cluster.clients[:3]
        key = "{b}transfer"
        slot = crc_hqx(b"b", 0) % 16384
        cfg = root / "candidate.json"
        password = root / "password"
        password.write_text(PASSWORD)

        def refuse(source_phase, target_phase):
            for i, (client, phase) in enumerate(zip((source, target), (source_phase, target_phase), strict=True)):
                assert status(client, slot)[0] == phase
                config = {
                    "cluster": True, "deployment": f"test-{i}", "prefix": f"node-{i}/kvslate",
                    "shard": {"id": cluster.ids[i], "topology": cluster.description(), "version": 1},
                    "store": {"kind": "local", "directory": str(root)}, "primary": 0,
                    "probe_interval_ms": 80, "probe_timeout_ms": 400, "failures": 3,
                    "cooldown_ms": 500, "lease_ms": 2000, "handoff_timeout_ms": 15000,
                    "tls_ca": str(root / "ca.pem"), "password_file": str(password),
                    "targets": [{"address": endpoint(addr), "tls_name": "localhost",
                                 "host": {"kind": "local", "binary": str(DEFAULT_BINARY),
                                          "environment_file": str(root / "unused")}}
                                for addr in (cluster.addresses[i], address())],
                }
                cfg.write_text(json.dumps(config))
                result = subprocess.run([SUPERVISOR, "init", cfg], capture_output=True, timeout=10)
                assert result.returncode and b"refuses a prefix with slot transfer state" in result.stderr, result.stderr

        assert source.command("SET", key, "before") == OK
        for offset in range(5):
            assert source.command("SET", f"{key}:{offset}", b"x" * (900 * 1024)) == OK
        assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
        _, token, _ = status(source, slot)
        until(lambda: target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "STEP") == (
            b"+", b"CONTINUE") and status(target, slot)[0] == b"receiving")
        refuse(b"copying", b"receiving")
        prepare(target, slot, cluster.ids[0])
        assert source.command("SET", key, "caught up") == OK
        prepare(target, slot, cluster.ids[0])
        refuse(b"copying", b"catching-up")
        tag, tail = source.command("CLUSTERX", "SLOTLIVEFENCE", slot, token, cursor(target, slot))
        assert tag == b"$" and tail not in (b"restart", None)
        cluster.gates[1].cut()
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE")[0] == b"-"
        refuse(b"sealed", b"prepared")
        cluster.gates[1].resume()
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == OK
        cluster.publish([slot], 2)
        assert observer.command("GET", key) == moved(slot, cluster.addresses[1])
        assert target.command("GET", key) == (b"$", b"caught up")
        for offset in range(5):
            assert target.command("GET", f"{key}:{offset}") == (b"$", b"x" * (900 * 1024))
        return {"refused": ["copy-source", "copy-target", "catchup-source", "catchup-target",
                            "cutover-source", "cutover-target"], "completed_transfer": True}


class MultiShard(ShardDeployment):
    KEYS = ("{b}", "{d}", "{a}")

    def __init__(self, stack, object_store=False, replica=False):
        from .cluster import topology

        super().__init__(stack, tls=object_store or replica)
        self.targets = [[address(), address()] for _ in self.ids]
        assert len({addr for pair in self.targets for addr in pair}) == 6
        desc = topology(self.ids, [pair[0] for pair in self.targets],
                        ((0, 8191), (8192, 12287), (12288, 16383)))
        if replica:
            host, port = self.replica_addr
            desc += f"\n{self.replica_id} {host} {port} slave {self.ids[0]}"
        writers = {
            node: {"prefix": f"shard-{i}", "primary": 0,
                   "targets": [target | {"address": endpoint(addr)}
                               for target, addr in zip(self.config["targets"], self.targets[i], strict=True)]}
            for i, node in enumerate(self.ids)
        }
        for key in ("shard", "primary", "prefix", "targets"):
            del self.config[key]
        self.config["cluster_shards"] = {"topology": desc, "version": 1, "writers": writers}
        if not object_store:
            separate_store = self.root / "shard-store"
            separate_store.mkdir()
            writers[self.ids[2]]["store"] = {"kind": "local", "directory": str(separate_store)}
        if object_store:
            rustfs(self)
        else:
            self.write_config()

    def run_shard(self, index):
        return self.spawn([SUPERVISOR, "run", self.cfg, self.ids[index]], env=self.cli_env())

    def group(self):
        state = json.loads(self.call("status").stdout if self.s3 else self.state.read_text())
        for shard in state["shards"].values():
            if (op := shard["pending"]) and (launch := op["launch"]):
                self.pids.add(launch["pid"])
        return state

    def complete_shard(self, index, target):
        def check():
            shard = self.group()["shards"][self.ids[index]]
            if op := shard["pending"]:
                assert not op["paused"], op
                return False
            return shard["active"] and shard["active"]["target"] == target
        until(check, timeout=20)

    def assert_views(self, current, version):
        assert self.group()["topology_version"] == version
        for index, own in enumerate(current):
            with self.client(own) as client:
                until(lambda: client.command("CLUSTERX", "VERSION") == (b"$", str(version).encode()))
                ranges = client.command("CLUSTER", "SLOTS")[1]
                assert [entry[1][2][1][1] for entry in ranges] == [(b":", addr[1]) for addr in current]
                for i, key in enumerate(self.KEYS):
                    if i != index:
                        slot = crc_hqx(key[1:-1].encode(), 0) % 16384
                        assert client.command("GET", key) == moved(slot, current[i])


class MultiWriteLoad:
    def __init__(self, dep, index):
        self.dep = dep
        self.index = index
        self.acks = []
        self.errors = []
        self.disconnects = []
        self.stop = threading.Event()

    def __enter__(self):
        self.thread = threading.Thread(target=self.writer)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(timeout=8)
        assert not self.thread.is_alive()
        assert not self.errors, self.errors

    def resolve(self):
        for peers in self.dep.targets:
            for addr in peers:
                try:
                    with self.dep.client(addr) as connection:
                        tag, ranges = connection.command("CLUSTER", "SLOTS")
                        assert tag == b"*", (tag, ranges)
                        endpoint_fields = ranges[self.index][1][2][1]
                        return endpoint_fields[0][1].decode(), endpoint_fields[1][1]
                except (OSError, AssertionError):
                    continue
        return None

    def writer(self):
        owner = self.dep.targets[self.index][0]
        serial = itertools.count()
        while not self.stop.is_set():
            try:
                with self.dep.client(owner) as client:
                    while not self.stop.is_set():
                        number = next(serial)
                        key = f"{self.dep.KEYS[self.index]}multi:{number}"
                        value = f"\0{number}".encode()
                        started = time.monotonic()
                        response = client.command("SET", key, value)
                        if response != OK:
                            self.errors.append(response)
                            return
                        self.acks.append((started, time.monotonic(), owner, key, value))
                        self.stop.wait(.015)
            except (OSError, AssertionError):
                self.disconnects.append(time.monotonic())
                self.stop.wait(.015)
                owner = self.resolve() or owner

    def recovery(self, killed_at, successor):
        stamp = until(lambda: next((done for _, done, addr, _, _ in self.acks
                                   if addr == successor and done >= killed_at), None))
        return round((stamp - killed_at) * 1000, 1), stamp

    def verify(self, current):
        with self.dep.client(current) as client:
            for _, _, _, key, value in self.acks:
                assert client.command("GET", key) == (b"$", value), key
        return len(self.acks)

    def latency(self, start, end):
        assert not any(start <= fault < end for fault in self.disconnects), self.disconnects
        samples = [1000 * (done - sent) for sent, done, *_ in self.acks if start <= sent < end]
        assert len(samples) >= 5, samples
        ordered = sorted(samples)
        return {"samples": len(samples), "p50_ms": round(statistics.median(samples), 3),
                "p95_ms": round(ordered[int(.95 * (len(ordered) - 1))], 3)}


def multi_shard_failover(case="simultaneous", object_store=False, replica=False):
    with ExitStack() as stack:
        cluster = MultiShard(stack, object_store=object_store, replica=replica)
        result = cluster.call("init", check=False)
        assert result.returncode == 0, result.stderr
        controllers = [cluster.run_shard(i) for i in range(3)]
        for i in range(3):
            cluster.complete_shard(i, 0)
        current = [pair[0] for pair in cluster.targets]
        version = cluster.group()["topology_version"]
        assert version == 4
        cluster.assert_views(current, version)
        follower = None
        seed = "{b}replica-recovery"
        if replica:
            with cluster.client(current[0]) as primary:
                assert primary.command("SET", seed, "before") == OK
            follower = start_shard_replica(cluster, current[0], seed)

        def kill(index):
            pid = cluster.pid(current[index])
            started = time.monotonic()
            os.kill(pid, signal.SIGKILL)
            cluster.pids.discard(pid)
            return started

        def recovered(index, started):
            cluster.complete_shard(index, 1)
            current[index] = cluster.targets[index][1]
            return loads[index].recovery(started, current[index])

        with ExitStack() as traffic:
            loads = [traffic.enter_context(MultiWriteLoad(cluster, i)) for i in range(3)]
            until(lambda: all(len(load.acks) >= 65 for load in loads))
            windows = []
            if case == "simultaneous":
                pids = [cluster.pid(current[i]) for i in (0, 1)]
                start = time.monotonic()
                for pid in pids:
                    os.kill(pid, signal.SIGKILL)
                    cluster.pids.discard(pid)
                recovered_at = [recovered(i, start) for i in (0, 1)]
            elif case == "sequential":
                recovered_at = []
                for i in range(3):
                    fault = kill(i)
                    result = recovered(i, fault)
                    recovered_at.append(result)
                    windows.append((fault, result[1], [j for j in range(3) if j != i]))
                    time.sleep(1.05)
            else:
                start = kill(0)
                until(lambda: (op := cluster.group()["shards"][cluster.ids[0]]["pending"])
                      and op["step"] == "withdraw")
                controllers[0].kill()
                assert controllers[0].wait(timeout=5) == -signal.SIGKILL
                second = recovered(1, kill(1))
                group = cluster.group()
                assert group["shards"][cluster.ids[0]]["pending"]["step"] == "withdraw"
                assert group["topology_version"] == version + 1
                cluster.run_shard(0)
                recovered_at = [recovered(0, start), second]
            if case != "sequential":
                windows.append((start, max(stamp for _, stamp in recovered_at), [2]))
            latency = [{cluster.ids[j][0]: {
                "before": loads[j].latency(fault - min(1, done - fault), fault),
                "during": loads[j].latency(fault, done),
            } for j in healthy} for fault, done, healthy in windows]
            cluster.assert_views(current, version + len(recovered_at))
            if follower:
                verify_shard_replica(cluster, follower, current[0], seed, crc_hqx(b"b", 0) % 16384)
        return {"write_recovery_ms": [duration for duration, _ in recovered_at],
                "verified_acks": [load.verify(current[i]) for i, load in enumerate(loads)],
                "healthy_write_latency_before_during": latency}


def supervised_transfer(live=True):
    with ExitStack() as stack:
        dep = MultiShard(stack, replica=True)
        dep.call("init")
        for i in range(3):
            dep.run_shard(i)
        for i in range(3):
            dep.complete_shard(i, 0)
        source, target, observer = [stack.enter_context(dep.client(pair[0], operator=True)) for pair in dep.targets]
        version = dep.group()["topology_version"]
        probe_tag = next(i for i in range(131072) if crc_hqx(str(i).encode(), 0) % 16384 < 8192)
        key = f"{{{probe_tag}}}group-transfer"
        slot = crc_hqx(str(probe_tag).encode(), 0) % 16384
        assert source.command("SET", key, "value") == OK
        mode = ["LIVE"] if live else []
        def migrate():
            migrating = source.command("CLUSTERX", "MIGRATE", slot, dep.ids[1], *mode)
            assert migrating == OK, migrating

        def prepare_part():
            if live:
                from .cluster_live import prepare

                prepare(target, slot, dep.ids[0])
            else:
                assert target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], "PREPARE") == OK

        migrate()
        prepare_part()
        assert target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], *mode, "ABORT") == OK
        cleared = dep.group()
        assert not cleared.get("slot_transfer") and cleared["topology_version"] == version
        assert source.command("GET", key) == (b"$", b"value")
        assert target.command("GET", key) == moved(slot, dep.targets[0][0])
        migrate()
        if not live:
            paused = subprocess.run([SUPERVISOR, "switchover", dep.cfg, dep.ids[0]], capture_output=True, timeout=5)
            assert paused.returncode != 0 and b"slot transfer" in paused.stderr, paused.stderr
        prepare_part()
        reply = target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], *mode)
        assert reply == OK, reply
        until(lambda: dep.group()["topology_version"] == version + 1)
        for client in (source, target, observer):
            until(lambda: client.command("CLUSTERX", "VERSION") == (b"$", str(version + 1).encode()))
            ranges = client.command("CLUSTER", "SLOTS")[1]
            entry = next(row for _, row in ranges if row[0][1] <= slot <= row[1][1])
            assert entry[2][1][1] == (b":", dep.targets[1][0][1])
        assert source.command("GET", key) == moved(slot, dep.targets[1][0])
        assert observer.command("GET", key) == moved(slot, dep.targets[1][0])
        assert target.command("GET", key) == (b"$", b"value")
        assert target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], *mode) == OK
        time.sleep(.7)
        after = dep.group()
        assert after["topology_version"] == version + 1
        assert all(shard["pending"] is None for shard in after["shards"].values()), after
        source_pid = dep.pid(dep.targets[0][0])
        os.kill(source_pid, signal.SIGKILL)
        dep.pids.discard(source_pid)
        dep.complete_shard(0, 1)
        with dep.client(dep.targets[0][1]) as replacement:
            assert replacement.command("GET", key) == moved(slot, dep.targets[1][0])
        assert target.command("GET", key) == (b"$", b"value")


def failover_during_live_transfer(phase, failed, *, object_store=False):
    from .cluster_live import cursor, prepare
    from .cluster_move import status

    with ExitStack() as stack:
        dep = MultiShard(stack, replica=True, object_store=object_store)
        dep.call("init")
        for i in range(3):
            dep.run_shard(i)
        for i in range(3):
            dep.complete_shard(i, 0)
        source, target, observer = [stack.enter_context(dep.client(pair[0], operator=True)) for pair in dep.targets]
        key = "{b}resumed-copy"
        slot = crc_hqx(b"b", 0) % 16384
        values = {key: b"before"}
        for offset in range(5):
            values[f"{key}:{offset}"] = bytes([offset]) * (900 * 1024)
        for name, value in values.items():
            assert source.command("SET", name, value) == OK
        assert source.command("CLUSTERX", "MIGRATE", slot, dep.ids[1], "LIVE") == OK
        _, token, _ = status(source, slot)

        def receiving():
            reply = target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], "LIVE", "STEP")
            if reply != (b"+", b"CONTINUE"):
                return False
            kind, fields = target.command("CLUSTERX", "MIGRATION", slot)
            return kind == b"*" and fields[0][1] == b"receiving"

        until(receiving)
        if phase != "copy":
            prepare(target, slot, dep.ids[0])
            before = cursor(target, slot)
            values[key] = b"before the crash"
            assert source.command("SET", key, values[key]) == OK
            deleted = f"{key}:0"
            assert source.command("DEL", deleted) == (b":", 1)
            del values[deleted]
            values[f"{key}:new"] = b"added in catch-up"
            assert source.command("SET", f"{key}:new", values[f"{key}:new"]) == OK
            prepare(target, slot, dep.ids[0])
            assert cursor(target, slot) > before
            assert status(target, slot)[0] == b"catching-up"
        if phase in ("fence", "cutover"):
            def prepare_cutover():
                reply = target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], "LIVE", "STEP")
                assert reply == (b"+", b"CONTINUE"), reply
                return status(target, slot)[0] == b"prepared"

            until(prepare_cutover)
            if phase == "cutover":
                assert source.command("CLUSTERX", "SLOTRELEASE", slot, token) == OK
                assert status(source, slot)[0] == b"released"
            else:
                assert status(source, slot)[0] == b"sealed"
        before_target = status(target, slot)
        before_source = status(source, slot)
        before_progress = (source, target)[failed].command("CLUSTERX", "MIGRATION", slot, "PROGRESS")
        started = time.monotonic()
        pid = dep.pid(dep.targets[failed][0])
        os.kill(pid, signal.SIGKILL)
        dep.pids.discard(pid)
        assert observer.command("SET", "{a}other-shard", "available") == OK
        dep.complete_shard(failed, 1)
        new = stack.enter_context(dep.client(dep.targets[failed][1], operator=True))
        if failed == 0:
            source = new
            assert status(source, slot) == before_source
        else:
            target = new
            assert status(target, slot) == before_target
        assert new.command("CLUSTERX", "MIGRATION", slot, "PROGRESS") == before_progress
        target_addr = dep.targets[1][1 if failed == 1 else 0]
        if phase in ("copy", "catch-up"):
            values[key] = b"after the crash"
            assert source.command("SET", key, values[key]) == OK
        elif phase == "fence":
            assert source.command("SET", key, "fenced") == (
                b"-", b"TRYAGAIN Cluster slot is undergoing a live transfer",
            )
            assert target.command("GET", key)[0] == b"-"
        else:
            assert source.command("GET", key) == moved(slot, target_addr)
            assert target.command("GET", key)[0] == b"-"
        result = target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], "LIVE")
        assert result == OK, result
        until(lambda: observer.command("GET", key) == moved(slot, target_addr))
        for name, value in values.items():
            assert target.command("GET", name) == (b"$", value), name
        assert source.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", 0)
        assert target.command("CLUSTER", "COUNTKEYSINSLOT", slot) == (b":", len(values))
        assert target.command("CLUSTERX", "IMPORT", slot, dep.ids[0], "LIVE") == OK
        assert dep.group()["topology_version"] == 6
        return {"phase": phase, "failed": "source" if failed == 0 else "target",
                "fault_to_completed_transfer_ms": round((time.monotonic() - started)*1000, 1),
                "compared_keys": len(values)}


def supervised_transfer_waits_for_handoff():
    with ExitStack() as stack:
        dep = MultiShard(stack, replica=True)
        dep.call("init")
        controllers = [dep.run_shard(i) for i in range(3)]
        for i in range(3):
            dep.complete_shard(i, 0)
        pid = dep.pid(dep.targets[0][0])
        os.kill(pid, signal.SIGKILL)
        dep.pids.discard(pid)
        until(lambda: (op := dep.group()["shards"][dep.ids[0]]["pending"])
              and op["step"] == "withdraw")
        controllers[0].kill()
        assert controllers[0].wait(timeout=5) == -signal.SIGKILL
        with dep.client(dep.targets[1][0], operator=True) as source:
            slot = crc_hqx(b"d", 0) % 16384
            assert source.command("CLUSTERX", "MIGRATE", slot, dep.ids[2], "LIVE") == (
                b"-", b"TRYAGAIN slot transfer waits for all primary handoffs to finish",
            )
        assert not dep.group().get("slot_transfer")
        dep.run_shard(0)
        dep.complete_shard(0, 1)


def retire_supervised_cluster(object_store=False):
    with ExitStack() as stack:
        dep = MultiShard(stack, replica=True, object_store=object_store)
        dep.call("init")
        for i in range(3):
            dep.run_shard(i)
        for i in range(3):
            dep.complete_shard(i, 0)
        current = [pair[0] for pair in dep.targets]
        source, target, observer = [stack.enter_context(dep.client(addr, operator=True)) for addr in current]
        key = "{b}detach-transfer"
        slot = crc_hqx(b"b", 0) % 16384
        assert source.command("SET", key, "moved") == OK
        assert observer.command("SET", "{a}detach-untouched", "kept") == OK
        probe = "{2}checkpoint-replica"
        assert source.command("SET", probe, "before") == OK
        replica = start_shard_replica(dep, current[0], probe)
        assert source.command("CLUSTERX", "MIGRATE", slot, dep.ids[1]) == OK
        busy = dep.call("retire", check=False)
        assert busy.returncode and b"finish all handoffs and slot transfers" in busy.stderr, busy.stderr
        assert target.command("CLUSTERX", "IMPORT", slot, dep.ids[0]) == OK
        assert target.command("GET", key) == (b"$", b"moved")
        pid = dep.pid(current[0])
        os.kill(pid, signal.SIGKILL)
        dep.pids.discard(pid)
        dep.complete_shard(0, 1)
        current[0] = dep.targets[0][1]
        version = dep.group()["topology_version"]
        assert version == 6

        with dep.client(current[0], operator=True) as writer:
            reply = writer.command("BGSAVE")
            assert reply == (b"+", b"Background saving started"), reply

            def saved():
                kind, fields = writer.command("INFO", "persistence")
                return (kind == b"$" and b"rdb_bgsave_in_progress:0" in fields
                        and b"rdb_last_bgsave_status:ok" in fields)

            until(saved)
            assert writer.command("LASTSAVE")[1] > 0
            assert writer.command("MULTI") == OK
            assert writer.command("BGSAVE") == (b"+", b"QUEUED")
            assert writer.command("EXEC") == (b"*", [(b"+", b"Background saving scheduled")])
            until(saved)
            assert writer.command("SHUTDOWN", "SAVE") == (
                b"-", b"ERR Kvslate checkpoints require a standalone writable primary",
            )
        with dep.client(dep.replica_addr, operator=True) as follower:
            assert follower.command("BGSAVE") == (
                b"-", b"ERR Kvslate checkpoints require a standalone writable primary",
            )

        def invoke(command, i=None, *, check=True):
            args = [SUPERVISOR, command, dep.cfg]
            if i is not None:
                args.append(dep.ids[i])
            return subprocess.run(args, env=dep.cli_env(), capture_output=True, check=check, timeout=15)

        retired = invoke("retire", check=False)
        assert retired.returncode == 0, retired.stderr
        assert dep.group()["retired"] is True
        for addr in current:
            until(lambda: not dep.responds(addr))
        replica.kill()
        replica.wait(timeout=5)

        denied = invoke("release-detached", 0, check=False)
        assert denied.returncode and b"prepared" in denied.stderr, denied.stderr
        for i in range(3):
            invoke("prepare-detach", i)
        invoke("prepare-detach", 0)

        def normal_env(i):
            writer = dep.config["cluster_shards"]["writers"][dep.ids[i]]
            store = writer.get("store", dep.config["store"])
            settings = dep.settings | {"KVSLATE_LISTEN": endpoint(current[i])}
            directory = dep.store
            if store["kind"] == "s3":
                settings.update(KVSLATE_S3_BUCKET=store["bucket"], KVSLATE_S3_PREFIX=writer["prefix"])
            else:
                directory = Path(store["directory"])
                settings["KVSLATE_LOCAL_PREFIX"] = writer["prefix"]
            return fixture_env(directory, settings, child_env=dep.cli_env())

        guarded = subprocess.run([DEFAULT_BINARY], env=normal_env(0), capture_output=True, timeout=5)
        assert guarded.returncode and b"authorized managed launch" in guarded.stderr, guarded.stderr
        for i in range(3):
            invoke("release-detached", i)
        invoke("release-detached", 0)
        for i, addr in enumerate(current):
            dep.spawn([DEFAULT_BINARY], env=normal_env(i))
            until(lambda: dep.responds(addr))

        with dep.client(current[0], operator=True) as writer, dep.client(current[1]) as destination, \
                dep.client(current[2]) as peer:
            assert writer.command("CLUSTERX", "VERSION") == (b"$", b"6")
            assert writer.command("GET", key) == moved(slot, current[1])
            assert destination.command("GET", key) == (b"$", b"moved")
            assert peer.command("GET", "{a}detach-untouched") == (b"$", b"kept")
            assert writer.command("CLUSTERX", "SETSLOT", slot, "NODE", dep.ids[1], version + 1) == OK
        restarted = invoke("run", 0, check=False)
        assert restarted.returncode and b"retired" in restarted.stderr, restarted.stderr


def refuse_cluster():
    with ExitStack() as stack:
        dep = Deployment(stack)
        config = dep.config | {"cluster": True}
        dep.cfg.write_text(json.dumps(config))
        result = dep.call("run", check=False)
        assert result.returncode and b"requires an explicit fixed cluster topology" in result.stderr

        endpoint_address = address()
        daemon = dep.spawn([DEFAULT_BINARY], env=fixture_env(dep.store, {
            "KVSLATE_LISTEN": endpoint(endpoint_address), "KVSLATE_LOCAL_PREFIX": "shard",
            "KVSLATE_CLUSTER": "1",
        }))
        until(lambda: dep.responds(endpoint_address))
        daemon.kill()
        daemon.wait(timeout=5)
        dep.cfg.write_text(json.dumps(dep.config | {"prefix": "shard", "deployment": "wrong"}))
        result = dep.call("init", check=False)
        assert result.returncode and b"does not support cluster shards" in result.stderr, result.stderr


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--faults", action="store_true")
    parser.add_argument("--case")
    parser.add_argument("--baseline-binary", type=Path)
    args = parser.parse_args()
    cases = {
        "kill": lambda: cold("kill"),
        "cluster-refusal": refuse_cluster,
        "shard-kill": lambda: shard_failover(clients=True),
        "multi-shard": multi_shard_failover,
        "shard-replica": lambda: shard_failover(tls=True),
        "supervised-live-transfer": supervised_transfer,
    }
    if args.faults or args.case:
        cases |= {
            "hung": lambda: cold("hung"),
            "lease": lambda: cold("lease"),
            "partition": lambda: detector("partition"),
            "slow": lambda: detector("slow"),
            "storage-loss": storage_loss,
            "promotion": warm_case,
            "full-sync": lambda: warm_case(full_sync=True),
            "shard-partition": lambda: shard_failover(partition=True),
            "shard-hung": lambda: shard_failover(hung=True),
            "shard-planned": lambda: shard_failover(planned=True),
            "shard-journal-loss": shard_journal_loss,
            "shard-twice": lambda: shard_failover(twice=True),
            "shard-rustfs": lambda: shard_failover(object_store=True, partition=True),
            "multi-sequential": lambda: multi_shard_failover("sequential"),
            "multi-controller-loss": lambda: multi_shard_failover("controller-loss"),
            "multi-rustfs": lambda: multi_shard_failover(object_store=True),
            "multi-replica": lambda: multi_shard_failover(replica=True),
            "supervised-transfer-wait": supervised_transfer_waits_for_handoff,
            "retire-supervised-cluster": retire_supervised_cluster,
            "retire-supervised-rustfs": lambda: retire_supervised_cluster(object_store=True),
            "supervised-offline-transfer": lambda: supervised_transfer(live=False),
            "transfer-rustfs-copy-source": lambda: failover_during_live_transfer("copy", 0, object_store=True),
            "transfer-rustfs-cutover-target": lambda: failover_during_live_transfer("cutover", 1, object_store=True),
            "shard-transfer-refusal": shard_transfer_refusal,
            "shard-existing": lambda: shard_failover(baseline=args.baseline_binary or DEFAULT_BINARY),
        }
        for phase in ("copy", "catch-up", "fence", "cutover"):
            for index, role in enumerate(("source", "target")):
                cases[f"transfer-{phase}-{role}"] = lambda phase=phase, index=index: failover_during_live_transfer(phase, index)
        for step in ("fence_storage", "withdraw", "open_listener", "verify", "publish", "confirm"):
            cases[f"shard-restart-{step}"] = lambda step=step: shard_failover(cut=step)
            cases[f"restart-{step}"] = lambda step=step: cold("kill", cut=step)
        for step in ("seal_source", "await_proof", "promote"):
            cases[f"promotion-{step}"] = lambda step=step: warm_case(cut=step)
    else:
        cases["storage-loss"] = storage_loss
    if args.case:
        cases = {args.case: cases[args.case]}
    for name, run in cases.items():
        print(json.dumps({"case": name, "result": run()}), flush=True)


if __name__ == "__main__":
    main()

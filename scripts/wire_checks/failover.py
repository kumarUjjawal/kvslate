"""Standalone failover qualification with a continuous acknowledged-write history."""

import argparse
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

from tls_fixture import fixture
from .replication import Gate, OK, OPERATOR, PASSWORD, auth, info, node_settings, until
from .runner import Client, DEFAULT_BINARY, fixture_env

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
    def __init__(self, stack, warm=False, direct=False, slow_flush=False, operator=False):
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


def refuse_cluster():
    with ExitStack() as stack:
        dep = Deployment(stack)
        config = dep.config | {"cluster": True}
        dep.cfg.write_text(json.dumps(config))
        result = dep.call("run", check=False)
        assert result.returncode and b"does not support cluster shards" in result.stderr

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
    args = parser.parse_args()
    cases = {"kill": lambda: cold("kill"), "cluster-refusal": refuse_cluster}
    if args.faults or args.case:
        cases |= {
            "hung": lambda: cold("hung"),
            "lease": lambda: cold("lease"),
            "partition": lambda: detector("partition"),
            "slow": lambda: detector("slow"),
            "storage-loss": storage_loss,
            "promotion": warm_case,
            "full-sync": lambda: warm_case(full_sync=True),
        }
        for step in ("fence_storage", "withdraw", "open_listener", "verify", "publish", "confirm"):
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

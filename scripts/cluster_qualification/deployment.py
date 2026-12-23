"""Run-scoped RustFS processes and private SSH/systemd deployments."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import ssl
import subprocess
from types import SimpleNamespace
from uuid import uuid4

from tls_fixture import fixture
from wire_checks.cluster import topology
from wire_checks.failover import address, endpoint, rustfs
from wire_checks.replication import Gate, OK, info, until
from wire_checks.runner import Client


RANGES = [(0, 8191), (8192, 12287), (12288, 16383)]
ROOT = Path(__file__).resolve().parents[2]
ENTRY = ROOT / "scripts/qualification_cluster.py"
LAUNCH = Path(__file__).with_name("launch.py")
NETWORK_ERRORS = (OSError, EOFError, AssertionError)
SETTINGS = {"KVSLATE_CLUSTER": "1", "KVSLATE_CHANGE_CAPTURE": "1", "KVSLATE_REPLICATION": "1",
            "RUST_LOG": "kvslated=debug,kvslate=warn,slatedb=warn"}


def topology_ids(seed):
    return tuple(f"{i}{hashlib.sha256(f'{seed}/{i}'.encode()).hexdigest()[:39]}" for i in range(1, 7))


def authority_key(ids):
    digest = hashlib.sha256("".join(sorted(ids[:3])).encode()).hexdigest()
    return f"_kvslate_failover/_clusters/{digest}"


def topology_seed(config, label):
    if config.get("mode") == "remote" and not config.get("rustfs_env_file"):
        tag = config.get("run_tag")
        if not tag:
            raise ValueError("cloud layout requires run_tag")
        return f"{tag}/{config.get('authority_epoch', 'initial')}/{label}"
    return uuid4().hex


def interrupted_wire(exc):
    return not isinstance(exc, AssertionError) or exc.args == (b"",)


def checked(actual, expected):
    if actual != expected:
        raise ValueError(f"expected {repr(expected)[:160]}, got {repr(actual)[:160]}")
    return actual


def write_private(path, data):
    fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as output:
        output.write(data)


def json_file(path, data):
    write_private(path, json.dumps(data).encode())


def invoke(args, *, env=None, input=None, timeout=120, check=True):
    result = subprocess.run(args, input=input, env=env, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f"{Path(args[0]).name} exited {result.returncode}: "
                           f"{result.stderr.decode(errors='replace')[-2000:]}")
    return result


def ssh(host, args, *, ssh_config=None, **kwargs):
    options = ["-F", str(ssh_config)] if ssh_config else []
    return invoke(["ssh", *options, "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "--", host,
                   shlex.join(map(str, args))], **kwargs)


def hook_command(config, action):
    hook = config.get("fault_hook")
    if not isinstance(hook, list) or not hook:
        raise ValueError("remote faults require fault_hook as an argv array")
    result = invoke(hook, input=json.dumps(action).encode(), timeout=300)
    return json.loads(result.stdout or b"{}")


def fault_actions(case):
    return {
        "D1": [("stop-instance", ["writer0"])],
        "D2": [("stop-instance", ["writer0", "writer1"])],
        "D3": [("block-s3", ["writer0"])],
        "D4": [("block-probe", ["writer0"])],
        "D5": [("stop-instance", ["control"]), ("restore", ["control"]),
               ("stop-instance", ["writer1"])],
        "D6": [("stop-instance", ["writer0"]), ("stop-instance", ["writer1"])],
    }[case]


class Connections:
    def __init__(self, nodes, ca, password_file, operator_file):
        self.nodes = [[tuple(endpoint) for endpoint in pair] for pair in nodes]
        self.ca = Path(ca)
        self.trust = ssl.create_default_context(cafile=self.ca)
        self.password = Path(password_file).read_text().strip()
        self.operator = Path(operator_file).read_text().strip()

    @contextmanager
    def client(self, addr, *, operator=False, timeout=5):
        with Client(addr, self.trust, server_hostname=addr[0]) as conn:
            conn.sock.settimeout(timeout)
            auth = ("operator", self.operator) if operator else (self.password,)
            checked(conn.command("AUTH", *auth), OK)
            yield conn


class Deployment(Connections):
    def __init__(self, root, config, scope, *, flush=None, cache=None, partitions=True):
        self.root = root
        self.root.mkdir(mode=0o700)
        self.stack = ExitStack()
        self.config = config
        self.remote = config.get("mode", "local") == "remote"
        tag = config.get("run_tag", "local")
        if not re.fullmatch(r"[a-z0-9-]{1,32}", tag):
            raise ValueError("run_tag must have 1 to 32 lowercase letters, digits or hyphens")
        self.name = f"qual-{tag}-{uuid4().hex}"[:64]
        self.scope = scope.rstrip("/")
        self.flush = flush if flush is not None else config.get("flush_ms", 100)
        self.probe_timeout_ms = config.get("probe_timeout_ms", max(1000, self.flush * 8))
        self.cache = cache if cache is not None else config.get("cache_mib", 0)
        self.source_cache = config.get("source_cache_mib", self.cache)
        self.partitions = partitions
        self.hosts = config.get("hosts", {})
        self.work = Path("/var/tmp") / self.name if self.remote else root
        self.binary = Path(config.get("binary", ROOT / "target/release/kvslated")).resolve(strict=True)
        self.supervisor = self.binary.with_name("kvslate-supervisor")
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "KVSLATE_"))}
        self.s3 = {}
        self.container = None
        if self.remote and (fixture_env := config.get("rustfs_env_file")):
            self.s3 = json.loads(Path(fixture_env).read_bytes())
            allowed = {"AWS_ENDPOINT_URL", "AWS_ALLOW_INVALID_CERTIFICATES", "AWS_ACCESS_KEY_ID",
                       "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "NO_PROXY"}
            if set(self.s3) - allowed or not self.s3.get("AWS_ENDPOINT_URL", "").startswith("https://"):
                raise ValueError("RustFS requires a private HTTPS endpoint and fixture credentials")
        self.commands = {}
        self.users = {}
        self.processes = {}
        ids = topology_ids(topology_seed(config, root.name))
        self.ids, self.replica_ids = ids[:3], ids[3:]
        self.authority = authority_key(ids)
        self.writer_hosts = [[f"writer{i}", "standby"] for i in range(3)]
        self.replica_hosts = ["standby"] * 3
        if self.remote:
            required = {"control", "standby", "writer0", "writer1", "writer2"}
            if set(self.hosts) != required or len({v["ssh"] for v in self.hosts.values()}) != 5:
                raise ValueError("remote mode requires five distinct SSH hosts")
            self.nodes = [[self.listener(host, i) for host in pair]
                          for i, pair in enumerate(self.writer_hosts)]
            self.replicas = [self.listener(host, i + 3) for i, host in enumerate(self.replica_hosts)]
        else:
            ports = [address() for _ in range(9)]
            if len(set(ports)) != 9:
                raise RuntimeError("failed to allocate distinct ports")
            self.nodes = [ports[i:i+2] for i in range(0, 6, 2)]
            self.replicas = ports[6:]

    def listener(self, host, offset):
        return self.hosts[host]["ip"], int(self.config.get("port_base", 17630)) + offset

    def write_config(self):
        json_file(self.root / "failover.json", self.failover)

    @property
    def cfg(self):
        return self.work / "failover.json"

    def boot(self):
        self.credentials()
        desc = topology(self.ids, [pair[0] for pair in self.nodes], RANGES)
        desc += "".join(f"\n{node} {host} {port} slave {primary}" for node, (host, port), primary in
                        zip(self.replica_ids, self.replicas, self.ids, strict=True))
        self.failover = {
            "deployment": self.name, "cluster": True, "tls_ca": str(self.work / "ca.pem"),
            "password_file": str(self.work / "password"),
            "operator_password_file": str(self.work / "operator"),
            "probe_interval_ms": 250 if self.remote else 120,
            "probe_timeout_ms": self.probe_timeout_ms, "failures": 3,
            "lease_ms": max(8000, self.probe_timeout_ms * 5), "cooldown_ms": 750,
            "handoff_timeout_ms": max(45000 if not self.remote else 120000, self.probe_timeout_ms * 7),
            "cluster_shards": {"topology": desc, "version": 1, "writers": {
                node: {"prefix": f"{self.scope}/{self.name}/shard-{i}", "primary": 0,
                       "targets": [self.target(i, j) for j in range(2)]}
                for i, node in enumerate(self.ids)}},
            "store": {"kind": "s3", "bucket": self.config["bucket"], "region": self.config["region"]}
            if self.remote else {},
        }
        if not self.remote:
            fixture_store = SimpleNamespace(root=self.root, stack=self.stack, ca=self.ca,
                                            config=self.failover, write_config=self.write_config)
            self.container = rustfs(fixture_store)
            self.s3 = fixture_store.s3
            for i in range(3):
                for j in range(2):
                    store_env = self.s3
                    if self.partitions:
                        gate = self.stack.enter_context(Gate(self.backend()))
                        self.store_gates[i, j] = gate
                        store_env = self.s3 | {"AWS_ENDPOINT_URL": f"https://{endpoint(gate.server_address)}"}
                    profile = {"MallocStackLogging": "lite"} if (
                        i == 1 and j == 0 and self.config.get("profile_mib")) else {}
                    json_file(self.root / f"writer-{i}-{j}.json", self.writer_settings(i) | store_env | profile | {
                        "QUAL_ROOT": str(self.root), "QUAL_BINARY": str(self.binary),
                        "QUAL_LOG": f"writer-{i}-{j}", "KVSLATE_PASSWORD": self.password,
                        "KVSLATE_OPERATOR_PASSWORD": self.operator,
                    })
            self.env |= self.s3
        self.write_config()
        if self.remote:
            self.install()
        self.call("init")
        for i in range(3):
            self.start_supervisor(i)
        self.wait_ready([0, 0, 0])
        for i in range(3):
            self.start_replica(i)
        self.views()
        return self

    def credentials(self):
        if self.remote:
            for dest, key in (("ca.pem", "tls_ca"), ("cert.pem", "tls_cert"), ("key.pem", "tls_key"),
                              ("password", "password_file"), ("operator", "operator_password_file")):
                write_private(self.root / dest, Path(self.config[key]).read_bytes())
        else:
            _, _, self.ca = fixture(self.root)
            for dest in ("password", "operator"):
                write_private(self.root / dest, uuid4().hex.encode())
            self.store_gates, self.probe_gates = {}, {}
            shutil.copyfile(LAUNCH, self.root / "launch.py")
            (self.root / "launch.py").chmod(0o700)
        super().__init__(self.nodes, self.root / "ca.pem", self.root / "password", self.root / "operator")
        self.settings = SETTINGS | {
            "KVSLATE_FLUSH_MS": str(self.flush), "KVSLATE_CACHE_MIB": str(self.cache),
            "KVSLATE_TLS_CERT": str(self.work / "cert.pem"), "KVSLATE_TLS_KEY": str(self.work / "key.pem"),
            "KVSLATE_REPLICATION_CA": str(self.work / "ca.pem"),
        }

    def writer_settings(self, index):
        cache = self.source_cache if index == 0 else self.cache
        return self.settings | {"KVSLATE_CACHE_MIB": str(cache)}

    def backend(self):
        from urllib.parse import urlsplit

        url = urlsplit(self.s3["AWS_ENDPOINT_URL"])
        return url.hostname, url.port

    def target(self, i, j):
        addr = self.nodes[i][j]
        host = self.writer_hosts[i][j]
        probe = addr
        if self.remote:
            adapter = {"kind": "systemd", "machine": self.hosts[host]["ssh"]}
        else:
            adapter = {"kind": "local", "binary": str(self.work / "launch.py"),
                       "environment_file": str(self.work / f"writer-{i}-{j}.json")}
            if self.partitions:
                gate = self.stack.enter_context(Gate(addr))
                self.probe_gates[i, j] = gate
                probe = gate.server_address
        return {"address": endpoint(addr), "probe_address": endpoint(probe),
                "tls_name": addr[0], "host": adapter}

    def install(self):
        distribution = {
            "kvslated": self.binary, "kvslate-supervisor": self.supervisor,
            "launch.py": LAUNCH, "failover.json": self.root / "failover.json",
        } | {name: self.root / name for name in ("ca.pem", "cert.pem", "key.pem", "password", "operator")}
        for host in self.hosts:
            self.run(host, ["mkdir", "-m", "700", self.work])
            self.stack.callback(self.remove_remote, host)
            for name, source in distribution.items():
                self.upload(host, self.work / name, source.read_bytes())
                if name in ("kvslated", "kvslate-supervisor", "launch.py"):
                    self.run(host, ["chmod", "700", self.work / name])
            self.upload(host, self.work / "writer-settings.json", json.dumps([
                self.writer_settings(i) for i in range(3)
            ]).encode())
            if self.s3:
                self.upload(host, self.work / "store-env.json", json.dumps(self.s3).encode())
            self.users[host] = self.run(host, ["id", "-un"]).stdout.decode().strip()
            if not re.fullmatch(r"[a-z_][a-z0-9_-]*", self.users[host]):
                raise ValueError("invalid account for systemd service")
            if host != "control":
                self.install_writer_template(host)
            else:
                peers = [item["ssh"] for role, item in self.hosts.items() if role != "control"]
                self.upload(host, self.work / "ssh-hosts.json", json.dumps(peers).encode())
                self.run(host, ["ln", "-s", "launch.py", self.work / "systemctl"])
        self.stack.callback(self.cleanup_remote_writers)

    def upload(self, host, destination, data):
        self.run(host, ["sh", "-c", 'umask 077; cat > "$1"', "upload", destination], input=data)

    def install_writer_template(self, host):
        user = self.users[host]
        endpoints = {str(i): [j for j, name in enumerate(pair) if name == host]
                     for i, pair in enumerate(self.writer_hosts)}
        allowed = {self.ids[int(i)]: targets for i, targets in endpoints.items() if targets}
        self.upload(host, self.work / "targets.json", json.dumps(allowed).encode())
        template = (
            "[Service]\nType=exec\n"
            f"User={user}\nUMask=0077\nWorkingDirectory={self.work}\n"
            f"ExecStart={self.work}/launch.py remote-writer %i\n"
            "Restart=no\nTimeoutStopSec=30s\nLimitNOFILE=8192\nLimitCORE=0\n"
        )
        name = self.work / "kvslated-failover@.service"
        self.upload(host, name, template.encode())
        # A hard link would cross /var/tmp and /etc on some hosts. A symlink also
        # gives teardown an ownership check. ln without -f refuses an old unit.
        unit = "/etc/systemd/system/kvslated-failover@.service"
        self.run(host, ["sudo", "-n", "ln", "-sT", name, unit])
        self.stack.callback(self.remove_template, host, name, unit)
        self.run(host, ["sudo", "-n", "systemctl", "daemon-reload"])

    def remove_template(self, host, name, unit):
        self.run(host, ["sh", "-ec", 'test "$(readlink "$1")" = "$2"; sudo -n rm -- "$1"',
                        "remove-template", unit, name])
        self.run(host, ["sudo", "-n", "systemctl", "daemon-reload"])

    def remove_remote(self, host):
        self.run(host, ["rm", "-rf", "--", self.work])

    def run(self, host, args, **kwargs):
        if self.remote:
            return ssh(self.hosts[host]["ssh"], args, ssh_config=self.config.get("ssh_config"), **kwargs)
        return invoke(args, env=self.env, **kwargs)

    def call(self, command, index=None, *, host="control", timeout=120):
        binary = self.work / "kvslate-supervisor" if self.remote else self.supervisor
        args = [binary, command, self.cfg]
        if index is not None:
            args.append(self.ids[index])
        return self.provider_command(host, args, timeout=timeout).stdout

    def provider_command(self, host, args, **kwargs):
        if self.remote:
            args = [self.work / "launch.py", "provider-command", *args]
        return self.run(host, args, **kwargs)

    def state(self):
        return json.loads(self.call("status", timeout=15))

    def active(self, state=None):
        state = self.state() if state is None else state
        return [state["shards"][node]["active"]["target"] for node in self.ids]

    def wait_ready(self, targets=None):
        targets = targets if targets is not None else [None] * len(self.ids)

        def ready():
            state = self.state()
            for node, target in zip(self.ids, targets, strict=True):
                shard = state["shards"][node]
                if shard["pending"] and shard["pending"]["paused"]:
                    raise RuntimeError(shard["pending"]["paused"])
                if shard["pending"] or not shard["active"]:
                    return False
                if target is not None and shard["active"]["target"] != target:
                    return False
            return state
        return until(ready, timeout=150 if self.remote else 65)

    def forever(self, name, host, command, env=None):
        self.commands[name] = host, command, env
        if self.remote:
            self.run(host, ["sudo", "-n", "systemd-run", "--quiet", "--collect",
                            f"--unit={self.name}-{name}", "--property=Restart=no",
                            "--property=TimeoutStopSec=20s", f"--property=WorkingDirectory={self.work}",
                            f"--uid={self.users[host]}", f"--setenv=PATH={self.work}:/usr/bin:/bin",
                            *command])
        else:
            with (self.root / f"{name}.log").open("ab") as log:
                proc = subprocess.Popen(command, env=env or self.env, start_new_session=True,
                                        stdin=subprocess.DEVNULL, stdout=log, stderr=log)
            self.processes[name] = proc
            self.stack.callback(self.stop_group, proc)
        if self.remote:
            self.stack.callback(self.stop_named, name)

    def stop_group(self, proc):
        if proc.poll() is None:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
        else:
            for launch in self.root.glob("writer-*.pid"):
                with suppress(ProcessLookupError, FileNotFoundError, ValueError):
                    pid = int(launch.read_text())
                    ticket = launch.stem.split("-", 3)[-1]
                    if os.getpgid(pid) == proc.pid:
                        command = invoke(["ps", "-p", str(pid), "-o", "command="], check=False).stdout
                        if command.decode().strip() == f"{self.binary} managed-launch {ticket}":
                            os.kill(pid, signal.SIGKILL)
        proc.wait(timeout=10)

    def stop_named(self, name, sig=signal.SIGKILL):
        if self.remote:
            host = self.commands[name][0]
            unit = f"{self.name}-{name}.service"
            active = self.run(host, ["systemctl", "is-active", unit], check=False)
            if active.stdout.strip() not in (b"inactive", b"unknown", b"failed"):
                self.run(host, ["sudo", "-n", "systemctl", "stop", unit])
        elif self.processes[name].poll() is None:
            self.processes[name].send_signal(sig)
            if sig == signal.SIGKILL:
                self.processes[name].wait(timeout=10)

    def start_supervisor(self, i):
        binary = self.work / "kvslate-supervisor" if self.remote else self.supervisor
        args = [binary, "run", self.cfg, self.ids[i]]
        if self.remote and self.s3:
            args[:0] = [self.work / "launch.py", "provider-command"]
        self.forever(f"supervisor-{i}", "control", args)

    def data_env(self, addr, prefix):
        return self.env | self.settings | {
            "KVSLATE_LISTEN": endpoint(addr), "KVSLATE_S3_BUCKET": self.failover["store"]["bucket"],
            "KVSLATE_S3_PREFIX": prefix, "KVSLATE_PASSWORD": self.password,
            "KVSLATE_OPERATOR_PASSWORD": self.operator, "AWS_REGION": self.failover["store"]["region"],
        }

    def prefix(self, i, replica=False):
        if replica:
            return f"{self.scope}/{self.name}/replica-{i}"
        return self.failover["cluster_shards"]["writers"][self.ids[i]]["prefix"]

    def start_data(self, name, host, env):
        if self.remote:
            self.upload(host, self.work / f"{name}.json", json.dumps({
                k: v for k, v in env.items() if k.startswith("KVSLATE_") or k == "AWS_REGION"
            }).encode())
            self.forever(name, host, [self.work / "launch.py", "data", name])
        else:
            self.forever(name, host, [self.binary], env)

    def start_replica(self, i, detached=False, active=None):
        addr = self.replicas[i]
        data = self.data_env(addr, self.prefix(i, replica=True) + ("-detached" if detached else ""))
        if not detached:
            data |= {"KVSLATE_CLUSTER_FAILOVER_CONFIG": str(self.cfg),
                     "KVSLATE_CLUSTER_NODE_ID": self.replica_ids[i]}
        name = f"replica-{i}" + ("-detached" if detached else "")
        self.start_data(name, self.replica_hosts[i], data)
        until(lambda: self.responds(addr), timeout=90)
        with self.client(addr, operator=True) as client:
            if detached:
                checked(client.command("CLUSTERX", "SETNODEID", self.replica_ids[i]), OK)
                checked(client.command("CLUSTERX", "SETNODES", detached["topology"], detached["version"]), OK)
            target = self.nodes[i][active[i] if active is not None else 0]
            checked(client.command("REPLICAOF", *target), OK)

    def responds(self, addr):
        try:
            with self.client(addr, timeout=1) as conn:
                return conn.command("PING") == (b"+", b"PONG")
        except NETWORK_ERRORS:
            return False

    def views(self, *, state=None, expected=None):
        version = self.state()["topology_version"] if state is None else state["topology_version"]
        active = self.active() if state is None else self.active(state)

        def view(addr):
            with self.client(addr, timeout=2) as conn:
                ver = conn.command("CLUSTERX", "VERSION")
                if ver != (b"$", str(version).encode()):
                    return False
                tag, rows = conn.command("CLUSTER", "SLOTS")
                if tag != b"*":
                    return False
                return [(parts[0][1], parts[1][1], parts[2][1][2][1].decode(),
                         parts[2][1][0][1].decode(), parts[2][1][1][1]) for _, parts in rows]

        addrs = [self.nodes[i][j] for i, j in enumerate(active)] + self.replicas
        with ThreadPoolExecutor(max_workers=len(addrs)) as pool:
            def converged():
                try:
                    views = list(pool.map(view, addrs))
                except NETWORK_ERRORS:
                    return False
                return views[0] if views[0] and all(val == views[0] for val in views) else False
            slots = until(converged, timeout=45)
        wanted = expected or [(a, b, self.ids[i], *self.nodes[i][active[i]]) for i, (a, b) in enumerate(RANGES)]
        if expected is not False:
            checked(slots, wanted)
        coverage = [slot for a, b, *_ in slots for slot in range(a, b + 1)]
        checked(coverage, list(range(16384)))
        return {"version": version, "slots": slots, "addresses": addrs}

    def replicas_follow(self, active):
        def check(i):
            try:
                with self.client(self.replicas[i], timeout=2) as conn:
                    fields = info(conn)
                    host, port = self.nodes[i][active[i]]
                    if (fields.get(b"master_host"), fields.get(b"master_port"), fields.get(b"master_link_status")) == (
                            host.encode(), str(port).encode(), b"up"):
                        return {k.decode(): fields[k].decode() for k in (
                            b"master_host", b"master_port", b"master_link_status",
                            b"kvslate_full_syncs", b"kvslate_partial_syncs")}
            except NETWORK_ERRORS:
                pass
            return False
        return [until(lambda: check(i), timeout=45) for i in range(3)]

    def cleanup_remote_writers(self):
        if not self.remote:
            return
        failures = []
        for host in self.hosts:
            if host == "control":
                continue
            try:
                tickets = self.run(host, ["find", self.work, "-maxdepth", "1", "-name", "ticket-*.log",
                                          "-printf", "%f\n"]).stdout.decode().splitlines()
                for log in tickets:
                    ticket = log.removeprefix("ticket-").removesuffix(".log")
                    if re.fullmatch(r"[0-9a-f-]{36}", ticket):
                        self.run(host, ["sudo", "-n", "systemctl", "stop",
                                        f"kvslated-failover@{ticket}.service"])
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                failures.append(str(exc))
        if failures:
            raise RuntimeError("writer cleanup failed: " + "; ".join(failures))

    def collect_remote_logs(self):
        errors = []
        for host in self.hosts:
            try:
                result = self.run(host, ["sh", "-c", 'cd "$1"; for f in ./*.log; do '
                                         'test -f "$f" || continue; printf "%s\n" "$f"; done',
                                         "logs", self.work], timeout=12)
                for name in result.stdout.decode().splitlines():
                    if re.fullmatch(r"\./[a-z0-9-]+\.log", name):
                        data = self.run(host, ["cat", self.work / name], timeout=30).stdout
                        write_private(self.root / f"{host}-{Path(name).name}", data)
                if host == "control":
                    journal = self.run(host, ["journalctl", "--no-pager", "-o", "short-iso", *[
                        item for i in range(3) for item in ("-u", f"{self.name}-supervisor-{i}.service")
                    ]], timeout=15, check=False)
                    write_private(self.root / "control-supervisors.log", journal.stdout)
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                errors.append(f"{host}: {exc}")
        if errors:
            write_private(self.root / "log-collection.log", ("\n".join(errors) + "\n").encode())

    def close(self):
        try:
            self.stack.close()
        finally:
            if self.container:
                until(self.rustfs_removed, timeout=35)

    def rustfs_removed(self):
        state = invoke(["docker", "container", "inspect", "--format", "{{.State.Status}}",
                        self.container], check=False, timeout=10)
        if state.returncode:
            if b"No such" in state.stderr:
                return True
            raise RuntimeError("could not confirm RustFS container teardown")
        if state.stdout.strip() == b"removing":
            return False
        removal = invoke(["docker", "container", "rm", "-f", self.container], check=False, timeout=15)
        if removal.returncode and not any(error in removal.stderr for error in (
                b"removal of container", b"No such container")):
            raise RuntimeError(f"could not remove RustFS: {removal.stderr.decode(errors='replace')}")
        return False

    def metadata(self):
        return {"deployment": self.name, "prefixes": [self.prefix(i, replica) for i in range(3)
                for replica in (False, True)], "journal": f"_kvslate_failover/{self.name}/", "authority_key": self.authority,
                "primary_ids": self.ids,
                "binary_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                  for p in (self.binary, self.supervisor)}, "mode": self.config.get("mode", "local"), "provider": "rustfs" if self.s3 else "s3",
                "flush_ms": self.flush, "cache_mib": self.cache, "source_cache_mib": self.source_cache,
                "probe_timeout_ms": self.probe_timeout_ms}

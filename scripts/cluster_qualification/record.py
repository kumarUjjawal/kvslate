"""Periodic process, store and workload samples. Each sample carries its own time."""

import ast
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time

from .deployment import invoke


def inventory(dep, item):
    i, replica = item
    prefix = dep.prefix(i, replica)
    if dep.remote:
        scope = f"KVSLATE_S3_BUCKET={dep.failover['store']['bucket']}"
        args = ["/usr/bin/env", scope, f"KVSLATE_S3_PREFIX={prefix}",
                f"AWS_REGION={dep.failover['store']['region']}", dep.work / "kvslated", "inventory"]
        result = dep.provider_command("standby", args, timeout=12)
    else:
        result = invoke([dep.binary, "inventory"], env=dep.data_env(dep.nodes[i][0], prefix), timeout=12)
    return prefix, json.loads(result.stdout)


METRIC = re.compile(
    r'Metric \{ name: "([^"]+)", labels: (\[[^\]]*\]), description: .*?, '
    r'value: (?:Counter|Gauge|UpDownCounter)\(([-+0-9.eE]+)\)'
)


def metric_sample(line):
    line = re.sub(r"\x1b\[[0-9;]*m", "", line)
    if "SlateDB metrics" not in line:
        return None
    names = ("cache.", "compactor.", "memtable", "wal.", "object_store.request_count")
    metrics = [{"name": name, "labels": dict(ast.literal_eval(labels)), "value": float(value)}
               for name, labels, value in METRIC.findall(line)
               if any(fragment in name for fragment in names)]
    return {"time": line.split(" ", 1)[0], "metrics": metrics}


def latest_metrics(path):
    if not path.is_file():
        return None
    with path.open("rb") as log:
        log.seek(max(0, path.stat().st_size - 192 * 1024))
        lines = log.read().splitlines()
    for raw in reversed(lines):
        if sample := metric_sample(raw.decode(errors="replace")):
            return sample
    return None


def count_files(pids):
    if sys.platform == "darwin" and (lsof := shutil.which("lsof")):
        result = invoke([lsof, "-b", "-a", "-p", ",".join(map(str, pids)), "-Fpf"],
                        check=False, timeout=3)
        counts = {}
        current = None
        for line in result.stdout.splitlines():
            if line[:1] == b"p":
                current = int(line[1:])
                counts[current] = 0
            elif current and line[:1] == b"f" and line[1:].isdigit():
                counts[current] += 1
        return counts
    counts = {}
    for pid in pids:
        with suppress(PermissionError, FileNotFoundError):
            counts[pid] = len(list(Path(f"/proc/{pid}/fd").iterdir()))
    return counts


def local_processes(dep):
    children = {os.getpid(): ("load", "python", None)}
    for name, proc in list(dep.processes.items()):
        if proc.poll() is None:
            identity = str(dep.supervisor if name.startswith("supervisor") else dep.binary)
            children[proc.pid] = name, identity, dep.root / f"{name}.log"
    for path in dep.root.glob("writer-*.pid"):
        with suppress(ValueError, FileNotFoundError):
            pid = int(path.read_text())
            ticket = path.stem.split("-", 3)[-1]
            children[pid] = path.stem, f"{dep.binary} managed-launch {ticket}", path.with_suffix(".log")
    result = invoke(["ps", "-p", ",".join(map(str, children)), "-o", "pid=,rss=,command="],
                    check=False, timeout=2)
    counts = count_files(children)
    rows = []
    for line in result.stdout.decode().splitlines():
        pid, rss, command = line.split(maxsplit=2)
        pid = int(pid)
        if pid not in children:
            continue
        name, identity, log = children[pid]
        if identity in command:
            rows.append({"name": name, "pid": pid, "rss_bytes": int(rss) * 1024,
                         "open_files": counts.get(pid), "slatedb_metrics": latest_metrics(log) if log else None})
    return rows


REMOTE_SAMPLE = """
for file in "$1"/*.pid; do
    test -f "$file" || continue
    read -r pid < "$file" || test -n "$pid"
    case "$pid" in ''|*[!0-9]*) continue;; esac
    command=$(tr '\\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null) || continue
    case "$command" in "$1"/kvslated*) ;; *) continue;; esac
    rss=$(ps -p "$pid" -o rss=) || continue
    fds=$(ls -1 "/proc/$pid/fd" 2>/dev/null | wc -l)
    name=${file##*/}
    if test -f "${file%.pid}.role"; then name=$(cat "${file%.pid}.role"); fi
    printf '%s\t%s\t%s\t%s\n' "$name" "$pid" "$rss" "$fds"
    tail -c 196608 "${file%.pid}.log" | grep 'SlateDB metrics' | tail -n 1
done
for index in 0 1 2; do
    unit="$2-supervisor-$index.service"
    pid=$(systemctl show "$unit" -p MainPID --value)
    test "${pid:-0}" -gt 0 || continue
    rss=$(ps -p "$pid" -o rss=) || continue
    fds=$(ls -1 "/proc/$pid/fd" 2>/dev/null | wc -l)
    printf 'supervisor-%s\t%s\t%s\t%s\n' "$index" "$pid" "$rss" "$fds"
done
"""


def remote_processes(dep, host):
    result = dep.run(host, ["sh", "-c", REMOTE_SAMPLE, "sample", dep.work, dep.name], timeout=6)
    rows = []
    for line in result.stdout.decode(errors="replace").splitlines():
        if "SlateDB metrics" in line and rows:
            rows[-1]["slatedb_metrics"] = metric_sample(line)
        elif line.count("\t") == 3:
            name, pid, rss, fds = line.split("\t")
            rows.append({"name": name.removesuffix(".pid"), "host": host, "pid": int(pid),
                         "rss_bytes": int(rss) * 1024, "open_files": int(fds), "slatedb_metrics": None})
    return rows


def sample_call(callback, *args):
    try:
        return callback(*args)
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
        return {"error": str(exc)}


def take_profile(output, pid):
    args = (("heap", "-sH", str(pid)), ("vmmap", "-summary", str(pid)),
            ("malloc_history", str(pid), "-callTree", "-chargeSystemLibraries", "-noContent"))
    for cmd in args:
        try:
            result = invoke(cmd, timeout=35, check=False)
            (output / f"{cmd[0]}-{pid}.txt").write_bytes(result.stdout + result.stderr)
        except (OSError, subprocess.TimeoutExpired) as exc:
            (output / f"{cmd[0]}-{pid}.txt").write_text(str(exc))


class Recorder:
    def __init__(self, dep, output, *, storage_interval=1, evidence=None, profile_mib=None):
        self.dep, self.output, self.evidence = dep, output, evidence
        self.storage_interval, self.profile_mib = storage_interval, profile_mib
        self.pool = ThreadPoolExecutor(max_workers=14)
        self.stop = threading.Event()
        self.progress = None
        self.peak = {}
        self.samples = 0
        self.inventory_complete = 0
        self.profile = None
        self.error = None
        self.host_jobs = {}
        self.host_samples = {}

    def __enter__(self):
        self.thread = threading.Thread(target=self.record, name="recorder")
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self.pool.shutdown()
        if self.error is not None:
            raise self.error

    def record(self):
        try:
            self.loop()
        except Exception as exc:
            self.error = exc

    def loop(self):
        started = time.monotonic()
        tick = started
        stores, previous = {}, {}
        inventory_items = [(i, replica) for i in range(3) for replica in (False, True)]
        with self.output.open("w", buffering=1) as output:
            while not self.stop.is_set():
                now = time.monotonic()
                processes = self.process_sample()
                for item in inventory_items:
                    if item in stores and stores[item].done():
                        previous[item] = stores.pop(item).result()
                    if item not in stores:
                        last = previous.get(item)
                        if last is None or now - last["started"] >= self.storage_interval:
                            stores[item] = self.pool.submit(self.inventory_sample, item)
                rows = [sample for sample in previous.values()]
                self.inventory_complete += (len(rows) == len(inventory_items)
                                            and all("bytes" in row for row in rows))
                self.samples += 1
                latency = self.evidence.summary(window=True) if self.evidence else None
                output.write(json.dumps({"time": time.time(), "elapsed_s": round(now - started, 3),
                                         "sample_duration_s": time.monotonic() - now,
                                         "processes": processes, "storage": rows, "client": latency,
                                         "migration": self.progress}) + "\n")
                tick += 1
                if time.monotonic() > tick + 1:
                    tick = time.monotonic()
                self.stop.wait(max(0, tick - time.monotonic()))

    def inventory_sample(self, item):
        started = time.monotonic()
        result = sample_call(inventory, self.dep, item)
        sample = {"item": item, "started": started, "time": time.time(),
                  "duration_s": time.monotonic() - started}
        if isinstance(result, dict):
            return sample | result
        prefix, sizes = result
        return sample | {"prefix": prefix, "bytes": sizes}

    def process_sample(self):
        dep = self.dep
        if dep.remote:
            rows = []
            for host in dep.hosts:
                if (job := self.host_jobs.get(host)) and job.done():
                    result = self.host_jobs.pop(host).result()
                    observations = result if isinstance(result, list) else [result]
                    self.host_samples[host] = [
                        {"observed_unix_s": time.time(), "host": host} | row for row in observations
                    ]
                if host not in self.host_jobs:
                    self.host_jobs[host] = self.pool.submit(sample_call, remote_processes, dep, host)
                rows.extend(self.host_samples.get(host, []))
        else:
            result = sample_call(local_processes, dep)
            rows = result if isinstance(result, list) else [result]
        for row in rows:
            if "name" not in row:
                continue
            name = row["name"]
            self.peak[name] = max(row["rss_bytes"], self.peak.get(name, 0))
            if (self.profile_mib and self.profile is None and name.startswith("writer-1-0")
                    and row["rss_bytes"] >= self.profile_mib * 1024**2 and sys.platform == "darwin"):
                self.profile = self.pool.submit(take_profile, self.output.parent, row["pid"])
        return rows

    def summary(self):
        return {"samples": self.samples, "complete_storage_samples": self.inventory_complete,
                "peak_rss_bytes": self.peak}

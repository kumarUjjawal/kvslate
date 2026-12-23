"""Stage workloads and the pass conditions for local and remote qualification."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import math
import os
import signal
import statistics
import time

from wire_checks.cluster import cross_slot_families, moved, slot_of
from wire_checks.failover import server_pid
from wire_checks.replication import OK, until

from .deployment import NETWORK_ERRORS, Deployment, checked, hook_command, interrupted_wire
from .record import Recorder, inventory
from .traffic import Evidence, FenceProbe, History, TAGS, Traffic, c_load, data_value, key, slot, tag_for


CONTINUE = (b"+", b"CONTINUE")
B_DATASETS = {
    "offline-small": (False, 4), "offline-1k": (False, 1024),
    "live-small": (True, 4), "live-1k": (True, 1024),
}


def serial(value):
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    if isinstance(value, (tuple, list)):
        return [serial(item) for item in value]
    return value


@contextmanager
def cluster(run, name, **settings):
    config = run.config
    if run.args.command == "B":
        config = config | {"probe_timeout_ms": config.get("transfer_probe_timeout_ms", 8000),
                           "source_cache_mib": config.get("seed_cache_mib", 64)}
    if run.args.command == "E":
        config = config | {"probe_timeout_ms": config.get("soak_probe_timeout_ms", 5000)}
    dep = Deployment(run.work / name, config, run.scope,
                     partitions=run.args.command in ("D", "start"), **settings)
    started = False
    failed = False
    try:
        dep.boot()
        started = True
        run.report.setdefault("deployments", []).append(dep.metadata() | {"case": name})
        run.save()
        yield dep
    except BaseException:
        failed = True
        if hasattr(dep, "failover"):
            if not started:
                run.report.setdefault("deployments", []).append(dep.metadata() | {"case": name})
            try:
                state = json.loads(dep.call("status", timeout=5))
                (run.output / f"{name}-journal-on-failure.json").write_text(json.dumps(state, indent=2))
            except Exception:
                pass
        raise
    finally:
        try:
            if dep.remote:
                dep.collect_remote_logs()
        finally:
            try:
                dep.close()
            except Exception as exc:
                run.report.setdefault("cleanup_errors", []).append(str(exc))
                if not failed:
                    raise
            finally:
                run.logs(dep.root, name)


def wire_checks(dep):
    for i, addr in enumerate(pair[0] for pair in dep.nodes):
        with dep.client(addr, operator=True) as conn:
            checked(conn.command("CLUSTER", "MYID"), (b"$", dep.ids[i].encode()))
            for j, tag in enumerate(TAGS):
                k = key(tag, "wire-key")
                checked(slot_of(conn, k), slot(tag))
                if i != j:
                    checked(conn.command("GET", k), moved(slot(tag), dep.nodes[j][0]))
            if i == 0:
                cross_slot_families(conn)
    return dep.views()


def seed_key(tag, index):
    return key(tag, f"seed-{index:08d}")


def seed_or_compare(dep, address, tag, rows, width, *, seed):
    started = time.monotonic()

    batch_size = min(256 if seed else 64, 1024 * 1024 // width)
    seed_rate = dep.config.get("seed_keys_per_second", 8000) if seed else None

    def worker(i):
        offset = i * batch_size
        reconnects = 0
        last_progress = time.monotonic()
        while offset < rows:
            try:
                with dep.client(address, timeout=60) as conn:
                    while offset < rows:
                        batch = [(seed_key(tag, n), data_value(n, width))
                                 for n in range(offset, min(offset + batch_size, rows))]
                        batch_started = time.monotonic()
                        if seed:
                            command = ("MSET", *(item for row in batch for item in row))
                            checked(conn.command(*command), OK)
                            if seed_rate:
                                interval = len(batch) * workers / seed_rate
                                time.sleep(max(0, batch_started + interval - time.monotonic()))
                        else:
                            expected = (b"*", [(b"$", value) for _, value in batch])
                            reply = conn.command("MGET", *(k for k, _ in batch))
                            if reply[0] == b"-" and reply[1].startswith(b"TRYAGAIN "):
                                raise TimeoutError(reply[1].decode(errors="replace"))
                            checked(reply, expected)
                        offset += batch_size * workers
                        last_progress = time.monotonic()
            except NETWORK_ERRORS as exc:
                if not interrupted_wire(exc) or time.monotonic() - last_progress > 90:
                    raise
                reconnects += 1
                time.sleep(.1)
        return reconnects

    workers = min(4, max(1, (rows + batch_size - 1) // batch_size))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        reconnects = sum(pool.map(worker, range(workers)))
    return {"seconds": round(time.monotonic() - started, 3), "reconnects": reconnects}


def start_move(dep, tag, live, targets):
    with dep.client(dep.nodes[0][targets[0]], operator=True, timeout=60) as src:
        checked(src.command("CLUSTERX", "MIGRATE", slot(tag), dep.ids[1], *(["LIVE"] if live else [])), OK)


def progress(conn, tag):
    reply = conn.command("CLUSTERX", "MIGRATION", slot(tag), "PROGRESS")
    if reply == (b"$", None):
        return None
    if reply[0] != b"*":
        raise ValueError(f"unable to observe slot progress: {reply!r}")
    return serial(reply[1])


def copy(dep, tag, live, targets, rec, *, stop_after_part=False):
    flags = ["LIVE"] if live else []
    next_progress = 0
    reconnects = 0
    started = time.monotonic()
    deadline = started + dep.config.get("transfer_timeout_s", 1800)
    address = dep.nodes[1][targets[1]]
    while time.monotonic() < deadline:
        try:
            with dep.client(address, operator=True, timeout=65) as dst:
                while time.monotonic() < deadline:
                    reply = dst.command("CLUSTERX", "IMPORT", slot(tag), dep.ids[0], *flags, "STEP")
                    if reply not in (CONTINUE, OK):
                        if reply[0] == b"-" and reply[1].startswith(b"TRYAGAIN"):
                            time.sleep(.03)
                            continue
                        raise ValueError(f"import step: {reply!r}")
                    if time.monotonic() >= next_progress or reply == OK or stop_after_part:
                        state = progress(dst, tag)
                        rec.progress = {"slot": slot(tag), "target": state, "reconnects": reconnects}
                        next_progress = time.monotonic() + 1
                        if stop_after_part and state and state[0][1] == "receiving" and int(state[1][1]) > 0:
                            return state
                    if reply == OK:
                        if stop_after_part:
                            raise ValueError("transfer completed before the requested fault phase")
                        return {"seconds": round(time.monotonic() - started, 3), "reconnects": reconnects}
        except NETWORK_ERRORS as exc:
            if not interrupted_wire(exc):
                raise
            reconnects += 1
            time.sleep(.1)
    raise TimeoutError(f"slot transfer did not finish after {reconnects} reconnects")


def count_at(dep, addr, tag):
    with dep.client(addr, timeout=30) as conn:
        kind, count = conn.command("CLUSTER", "COUNTKEYSINSLOT", slot(tag))
        checked(kind, b":")
        return count


def move_check(dep, tag, active, rows, width, log=None, anchor=False):
    src, dst = dep.nodes[0][active[0]], dep.nodes[1][active[1]]
    with dep.client(src) as client:
        checked(client.command("GET", seed_key(tag, 0)), moved(slot(tag), dst))
    checked(count_at(dep, src, tag), 0)
    history = log.verify(dep, {slot(tag)}) if log else {}
    expected = rows + history.get("present", 0) + int(anchor)
    checked(count_at(dep, dst, tag), expected)
    compared = seed_or_compare(dep, dst, tag, rows, width, seed=False)
    return {"source_count_after": 0, "target_count": expected, "compared_values": rows,
            "comparison_s": compared["seconds"], "comparison_reconnects": compared["reconnects"],
            "history": history}


def transfer(run, dep, tag, rows, width, live, rec):
    src, dst = dep.nodes[0][0], dep.nodes[1][0]
    seeded = seed_or_compare(dep, src, tag, rows, width, seed=True)
    source_count = count_at(dep, src, tag)
    checked(source_count, rows)
    source_comparison = seed_or_compare(dep, src, tag, rows, width, seed=False)
    rec.progress = {"slot": slot(tag), "phase": "starting", "live": live, "value_bytes": width}
    result = {"live": live, "slot": slot(tag), "rows": rows, "value_bytes": width,
              "seed_s": seeded["seconds"], "seed_reconnects": seeded["reconnects"],
              "source_count_before": source_count, "source_comparison": source_comparison}
    if live:
        path = run.output / f"{dep.root.name}-history.sqlite"
        log = History(path)
        traffic = Traffic(dep, log, (tag,))
        rec.evidence = traffic.evidence
        with traffic:
            until(lambda: traffic.evidence.events[0, "write"], timeout=30)
            start_move(dep, tag, True, [0, 0, 0])
            result["copy"] = copy(dep, tag, True, [0, 0, 0], rec)
            until(lambda: traffic.evidence.first(0, "write", dst, 0) is not None, timeout=40)
        events = traffic.evidence.events[0, "write"]
        last = max(t for t, addr, _ in events if addr == src)
        after = min(t for t, addr, _ in events if addr == dst)
        result["cutover_write_gap_ms"] = round((after-last) * 1000, 3)
        result["clients"] = traffic.evidence.summary()
        # Reopen the SQLite history as a separate reader after the load exits.
        result.update(move_check(dep, tag, [0, 0, 0], rows, width, History(path), anchor=True))
    else:
        start_move(dep, tag, False, [0, 0, 0])
        result["copy"] = copy(dep, tag, False, [0, 0, 0], rec)
        result.update(move_check(dep, tag, [0, 0, 0], rows, width))
    result["topology"] = dep.views(expected=False)
    owners = [entry for entry in result["topology"]["slots"] if entry[0] <= slot(tag) <= entry[1]]
    checked(owners, [(slot(tag), slot(tag), dep.ids[1], *dst)])
    return result


def stage_b(run):
    run.report.update(transfers=[], selected_workloads=run.args.workloads.split(","))
    for workload in run.report["selected_workloads"]:
        live, width = B_DATASETS[workload]
        rows = run.args.small_keys if width == 4 else run.args.value_keys
        with cluster(run, f"B-{workload}") as dep:
            if "wire_checks" not in run.report:
                run.report["wire_checks"] = wire_checks(dep)
            with Recorder(dep, run.output / f"B-{workload}-samples.jsonl", storage_interval=run.storage_interval,
                          profile_mib=run.config.get("profile_mib") if width == 1024 else None) as rec:
                tag = tag_for(0, 2001)
                report = transfer(run, dep, tag, rows, width, live, rec)
            report["recorder"] = rec.summary()
            run.report["transfers"].append(report)
            run.save()


def stage_c(run):
    shapes = [("set", clients, depth) for clients in (1, 16, 64) for depth in (1, 16)]
    shapes += [("get", clients, depth) for clients in (16, 64) for depth in (1, 16)]
    shapes += [("mixed", 16, 1)]
    matrix = [(flush, cache, rep, row) for flush, reps in ((100, 3), (50, 1))
              for cache in (0, 64) for rep in range(reps)
              for row in (shapes if cache == 0 else [shapes[-1]])]
    if run.args.quick:
        matrix = [(100, 0, 0, row) for row in shapes] + [(50, 64, 0, shapes[-1])]
    cloud = run.config.get("mode") == "remote" and not run.config.get("rustfs_env_file")
    hook = run.config.get("request_hook")
    if cloud and not hook:
        raise ValueError("cloud stage C requires a provider request-metrics hook")
    run.report.update(trials=[], quick=run.args.quick,
                      provider_status="pending" if cloud else "local-requests-unbilled")
    if cloud:
        groups = [(f"C-trial-{i:02d}", f, c, [(rep, row)]) for i, (f, c, rep, row) in enumerate(matrix)]
    else:
        groups = [(f"C-{f}-{c}", f, c, [(rep, row) for flush, cache, rep, row in matrix
                                        if (flush, cache) == (f, c)])
                  for f, c in dict.fromkeys((f, c) for f, c, _, _ in matrix)]
    pending = []
    for name, flush, cache, trials in groups:
        with cluster(run, name, flush=flush, cache=cache) as dep:
            metrics = {"run_tag": run.config.get("run_tag"), "bucket": run.config.get("bucket"),
                       "prefix": dep.prefix(0), "trial": name}
            if cloud:
                hook_command({"fault_hook": hook}, metrics | {"action": "prepare-request-metrics"})
            evidence = Evidence()
            with Recorder(dep, run.output / f"{name}-samples.jsonl", evidence=evidence,
                          storage_interval=run.storage_interval) as rec:
                for rep, shape in trials:
                    start = time.time()
                    result = c_load(dep, shape, run.args.commands_per_client, dep.nodes[0][0], evidence)
                    result.update(flush_ms=flush, cache_mib=cache, repeat=rep + 1, start_unix_s=start,
                                  end_unix_s=time.time())
                    if cloud:
                        pending.append((result, metrics))
                    run.report["trials"].append(result)
                    run.save()
            run.report.setdefault("recorders", {})[name] = rec.summary()
    for result, metrics in pending:
        response = hook_command({"fault_hook": hook}, metrics | {
            "action": "request-metrics", "start_unix_s": result["start_unix_s"],
            "end_unix_s": result["end_unix_s"], "commands": result["commands"],
        })
        if not isinstance(response.get("request_counts"), dict) or not isinstance(
                response.get("usd_per_million_commands"), (float, int)):
            raise ValueError(f"provider observations missing for {metrics['trial']}")
        result["provider"] = response
        run.save()
    if cloud:
        run.report["provider_status"] = "measured"


class Faults:
    def __init__(self, dep):
        self.dep = dep
        self.restore = []
        self.events = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        failures = []
        while self.restore:
            restore = self.restore.pop()
            try:
                restore()
            except Exception as exc:
                failures.append(str(exc))
        if failures:
            raise RuntimeError("fault restoration failed: " + "; ".join(failures))

    def restore_one(self):
        if not self.restore:
            raise ValueError("no pending fault to restore")
        self.restore[-1]()
        self.restore.pop()

    def pid(self, i, j):
        with self.dep.client(self.dep.nodes[i][j], timeout=2) as conn:
            return server_pid(conn)

    def remote(self, action, roles, case):
        dep = self.dep
        record = {"action": action, "roles": roles, "case": case, "deployment": dep.name,
                  "run_tag": dep.config["run_tag"]}
        result = hook_command(dep.config, record)
        checked(result.get("applied"), True)
        self.events.append(record | {"result": result, "unix_s": time.time()})

    def remote_fault(self, action, roles, case):
        self.restore.append(lambda: self.remote("restore", roles, case))
        self.remote(action, roles, case)

    def kill(self, indices, active, case):
        if self.dep.remote:
            self.remote_fault("stop-instance", [self.dep.writer_hosts[i][active[i]] for i in indices], case)
        else:
            pids = [self.pid(i, active[i]) for i in indices]
            for pid in pids:
                os.kill(pid, signal.SIGKILL)
            self.events.append({"signal": "SIGKILL", "pids": pids, "unix_s": time.time()})

    def partition(self, case, i=0):
        if self.dep.remote:
            self.remote_fault("block-s3" if case == "D3" else "block-probe", [f"writer{i}"], case)
        else:
            gates = self.dep.store_gates if case == "D3" else self.dep.probe_gates
            gate = gates[i, 0]
            self.restore.append(gate.resume)
            gate.cut()
            self.events.append({"partition": "S3" if case == "D3" else "controller probe",
                                "shard": i, "unix_s": time.time()})

    def stop_control(self, i=0):
        dep = self.dep
        if dep.remote:
            for j in range(3):
                dep.run("control", ["sudo", "-n", "systemctl", "kill", "--signal=STOP", "--kill-whom=main",
                                    f"{dep.name}-supervisor-{j}.service"])
            self.remote_fault("stop-instance", ["control"], "D5")
        else:
            dep.stop_named(f"supervisor-{i}", signal.SIGSTOP)
            for j in range(3):
                dep.stop_named(f"supervisor-{j}")
            self.events.append({"action": "stop controller", "signals": ["SIGSTOP", "SIGKILL"],
                                "unix_s": time.time()})

    def resume_control(self):
        if self.dep.remote:
            self.restore_one()
        for i in range(3):
            self.dep.start_supervisor(i)


def observe_recovery(dep, traffic, active, affected, started, *, moved_slots=False):
    state = dep.wait_ready(active)
    reads, writes = {}, {}
    for i in affected:
        addr = dep.nodes[i][active[i]]
        # until needs a truthy value even in the unlikely case of a rounded zero.
        for op, report in (("read", reads), ("write", writes)):
            def measure():
                traffic.check()
                val = traffic.evidence.first(i, op, addr, started)
                return False if val is None else (val,)
            report[str(i)] = until(measure, timeout=60)[0]
    recovered = time.monotonic()
    healthy = set(range(3)) - set(affected)
    before = traffic.evidence.between(started - 5, started)
    during = traffic.evidence.between(started, recovered)
    unaffected = {"before_ms": {k: v for k, v in before.items() if int(k[0]) in healthy},
                  "during_ms": {k: v for k, v in during.items() if int(k[0]) in healthy}}
    replicas = dep.replicas_follow(active)
    for i in affected:
        marker = key(TAGS[i], "replica-after-handoff")
        token = str(time.time_ns()).encode()
        with dep.client(dep.nodes[i][active[i]], timeout=12) as writer:
            checked(writer.command("SET", marker, token), OK)
            checked(writer.command("WAIT", 1, 8000), (b":", 1))
        with dep.client(dep.replicas[i], timeout=4) as replica:
            checked(replica.command("READONLY"), OK)
            checked(replica.command("GET", marker), (b"$", token))
    return {"fault_to_first_read_ms": reads, "fault_to_first_write_ms": writes,
            "unaffected_latency": unaffected,
            "topology": dep.views(state=state, expected=False if moved_slots else None),
            "replicas": replicas,
            "last_handoffs": [state["shards"][dep.ids[i]]["last_failover"] for i in affected]}


def stale_rejected(dep, i, old, new):
    k = key(TAGS[i], "direct-after-publication")
    with dep.client(dep.nodes[i][new], timeout=3) as server:
        checked(server.command("SET", k, "new", "PX", 60000), OK)
    try:
        with dep.client(dep.nodes[i][old], timeout=2) as server:
            reply = server.command("SET", k, "stale", "PX", 60000)
    except NETWORK_ERRORS as exc:
        return {"old_endpoint": type(exc).__name__}
    if reply[0] != b"-":
        raise ValueError(f"stale endpoint still accepts writes for shard {i}: {reply!r}")
    return {"old_endpoint": serial(reply)}


def d_basic(dep, case, faults, traffic):
    affected = (0, 1) if case in ("D2", "D5") else (0,)
    started = time.monotonic()
    snapshot = {"fault_issued_unix_s": time.time()}
    if case in ("D1", "D2"):
        faults.kill(affected, [0, 0, 0], case)
    elif case in ("D3", "D4"):
        faults.partition(case)
    else:
        if not dep.remote:
            gate = dep.store_gates[0, 1]
            gate.cut()
        dep.call("switchover", 0)
        def pending():
            return dep.state()["shards"][dep.ids[0]]["pending"]
        snapshot["interrupted_handoff"] = until(pending, timeout=15)
        faults.stop_control()
        if not dep.remote:
            gate.resume()
        time.sleep(dep.failover["lease_ms"] / 1000 + .1)
        faults.resume_control()
        dep.wait_ready([1, 0, 0])
        snapshot["second_fault_issued_unix_s"] = time.time()
        second = time.monotonic()
        faults.kill((1,), [1, 0, 0], case)
        snapshot["second_recovery"] = observe_recovery(dep, traffic, [1, 1, 0], (1,), second)
    active = [int(i in affected) for i in range(3)]
    snapshot.update(observe_recovery(dep, traffic, active, affected, started))
    # Restore isolated paths before checking whether a fenced process can write.
    if case in ("D3", "D4"):
        faults.restore_one()
    snapshot["stale_probe"] = [stale_rejected(dep, i, 0, 1) for i in affected]
    return snapshot


def d_transfer(dep, faults, traffic, rec):
    active = [0, 0, 0]
    results = []
    for index, failed in enumerate((0, 1)):
        tag = tag_for(0, 10000 + 95 * index)
        seed_or_compare(dep, dep.nodes[0][active[0]], tag, 12, 590000, seed=True)
        start_move(dep, tag, True, active)
        staged = copy(dep, tag, True, active, rec, stop_after_part=True)
        issued = time.monotonic()
        faults.kill((failed,), active, "D6")
        old = active[failed]
        active[failed] = 1
        dep.wait_ready(active)
        snapshot = observe_recovery(dep, traffic, active, (failed,), issued, moved_slots=index > 0)
        snapshot["staged_before"] = staged
        with dep.client(dep.nodes[1][active[1]], operator=True) as conn:
            snapshot["staged_after"] = progress(conn, tag)
        # A source replacement can update routing metadata; the saved target part count cannot regress.
        checked(snapshot["staged_after"][1], staged[1])
        snapshot["copy"] = copy(dep, tag, True, active, rec)
        snapshot.update(move_check(dep, tag, active, 12, 590000))
        snapshot["topology_after_transfer"] = dep.views(expected=False)
        snapshot["stale_probe"] = stale_rejected(dep, failed, old, 1)
        results.append(snapshot)
    return {"transfers": results}


def detached_topology(dep, views):
    rows = views["slots"]
    lines = []
    for i, addr in enumerate(views["addresses"][:3]):
        ranges = [f"{a}-{b}" if a != b else str(a) for a, b, node, *_ in rows if node == dep.ids[i]]
        lines.append(f"{dep.ids[i]} {addr[0]} {addr[1]} master - {' '.join(ranges)}")
    for i, addr in enumerate(views["addresses"][3:]):
        lines.append(f"{dep.replica_ids[i]} {addr[0]} {addr[1]} slave {dep.ids[i]}")
    return "\n".join(lines)


def d_retire(dep, log):
    active = dep.active()
    views = dep.views()
    for i, j in enumerate(active):
        with dep.client(dep.nodes[i][j], operator=True, timeout=30) as conn:
            reply = conn.command("BGSAVE")
            if reply[0] != b"+":
                raise ValueError(f"BGSAVE failed for shard {i}: {reply!r}")
            def saved():
                kind, fields = conn.command("INFO", "persistence")
                return (kind == b"$" and b"rdb_bgsave_in_progress:0" in fields
                        and b"rdb_last_bgsave_status:ok" in fields)
            until(saved, timeout=45)
    for i in range(3):
        dep.stop_named(f"supervisor-{i}")
    dep.call("retire")
    checked(dep.state()["retired"], True)
    for i, j in enumerate(active):
        until(lambda: not dep.responds(dep.nodes[i][j]), timeout=45)
        dep.stop_named(f"replica-{i}")
    for i in range(3):
        dep.call("prepare-detach", i)
    for i in range(3):
        dep.call("release-detached", i)
    for i, j in enumerate(active):
        addr = dep.nodes[i][j]
        dep.start_data(f"detached-{i}", dep.writer_hosts[i][j], dep.data_env(addr, dep.prefix(i)))
        until(lambda: dep.responds(addr), timeout=45)
    detached = views | {"topology": detached_topology(dep, views)}
    for i in range(3):
        dep.start_replica(i, detached=detached, active=active)
    results = log.verify(dep)
    for addr in views["addresses"]:
        with dep.client(addr, operator=True) as conn:
            checked(conn.command("CLUSTERX", "SETNODES", detached["topology"], detached["version"] + 1), OK)
            checked(conn.command("CLUSTERX", "VERSION"), (b"$", str(detached["version"] + 1).encode()))
    return {"old_topology": views, "history_after_detach": results,
            "operator_version": detached["version"] + 1, "replicas": dep.replicas_follow(active)}


def stage_d(run):
    cases = run.args.cases.split(",")
    run.report.update(cases={})
    for case in cases:
        with cluster(run, case) as dep:
            log = History(run.output / f"{case}-history.sqlite")
            traffic = Traffic(dep, log)
            probe = FenceProbe(dep, range(3)) if case != "D7" else None
            with Recorder(dep, run.output / f"{case}-samples.jsonl",
                          storage_interval=run.storage_interval, evidence=traffic.evidence) as rec, Faults(dep) as faults:
                with traffic:
                    until(lambda: all(traffic.evidence.events[i, "write"] for i in range(3)), timeout=30)
                    if case != "D7":
                        time.sleep(1)
                        with probe:
                            result = (d_transfer(dep, faults, traffic, rec) if case == "D6"
                                      else d_basic(dep, case, faults, traffic))
                        result["direct_probe_accepts"] = probe.observations()
                if case == "D7":
                    result = d_retire(dep, log)
                result["history"] = History(log.path).verify(dep)
                result["traffic"] = traffic.evidence.summary()
                result["faults"] = faults.events
            result["recorder"] = rec.summary()
            run.report["cases"][case] = result
            run.save()


def hourly_rss(path, duration):
    # Compare each process role at completed-hour boundaries. Median over the
    # preceding minute makes a single short allocation or restart visible in
    # the raw samples without deciding the trend from one outlier.
    hours = int(duration // 3600)
    if hours < 2:
        return {"status": "short-run", "growth": []}
    boundaries = {hour: {} for hour in range(1, hours+1)}
    names = {}
    with path.open() as samples:
        for line in samples:
            row = json.loads(line)
            hour = math.ceil(row["elapsed_s"] / 3600)
            if hour in boundaries and row["elapsed_s"] >= hour * 3600 - 60:
                for p in row["processes"]:
                    if "rss_bytes" not in p:
                        continue
                    name = p["name"]
                    if name.startswith("writer-"):
                        name = "-".join(name.split("-")[:2])
                    samples_for = boundaries[hour].setdefault(name, [])
                    samples_for.append(p["rss_bytes"])
                    names[name] = True
    growth = []
    for hour in range(2, hours+1):
        for name in names:
            before = boundaries[hour-1].get(name)
            after = boundaries[hour].get(name)
            if not before or not after:
                growth.append({"hour": hour, "process": name, "error": "missing boundary samples"})
            else:
                ratio = statistics.median(after)/statistics.median(before) - 1
                growth.append({"hour": hour, "process": name, "growth": ratio})
    return {"status": "passed" if growth and all(row.get("growth", 1) < .05 for row in growth) else "failed",
            "growth": growth}


def stage_e(run):
    run.report.update(failovers=[])
    with cluster(run, "E") as dep:
        log = History(run.output / "E-history.sqlite")
        traffic = Traffic(dep, log, mixed=True, rate=run.args.rate, workers=run.args.workers)
        path = run.output / "E-samples.jsonl"
        initial_version = dep.state()["topology_version"]
        with traffic, Recorder(dep, path, storage_interval=run.storage_interval,
                               evidence=traffic.evidence) as rec:
            start = time.monotonic()
            due = 1
            planned = run.args.seconds // run.args.failover_every
            while time.monotonic() - start < run.args.seconds or due <= planned:
                traffic.check()
                elapsed = time.monotonic() - start
                if due <= planned and due * run.args.failover_every <= elapsed:
                    i = (due-1) % 3
                    before = dep.wait_ready()
                    active = dep.active(before)
                    old = active[i]
                    active[i] = 1 - old
                    with FenceProbe(dep, (i,)):
                        issued = time.monotonic()
                        dep.call("switchover", i)
                        result = observe_recovery(dep, traffic, active, (i,), issued)
                        result["stale_probe"] = stale_rejected(dep, i, old, active[i])
                    run.report["failovers"].append(result)
                    due += 1
                    run.save()
                time.sleep(.1)
        run.report["traffic"] = traffic.evidence.summary()
        state = dep.wait_ready()
        run.report["final_topology"] = dep.views(state=state)
        run.report["unplanned_topology_advances"] = (
            state["topology_version"] - initial_version - len(run.report["failovers"])
        )
        samples = sum(v["samples"] for v in run.report["traffic"]["latency_ms"].values())
        run.report["rate"] = {"target": run.args.rate, "measured": samples / (time.monotonic() - start)}
        run.report["history"] = history = History(log.path).verify(dep)
        run.report["recorder"] = rec.summary()
        rows = dict(inventory(dep, (i, replica)) for i in range(3) for replica in (False, True))
        live = history["live_logical_bytes"]
        run.report["storage"] = rows
        run.report["wal_sst_to_live_primary_bytes"] = sum(
            rows[dep.prefix(i)]["wal_bytes"] + rows[dep.prefix(i)]["sst_bytes"] for i in range(3)) / live
        run.report["hourly_rss"] = hourly_rss(path, run.args.seconds)
        if run.report["hourly_rss"]["status"] == "failed":
            raise ValueError("hourly RSS growth or sample coverage failed the soak gate")
        if not history.get("ack"):
            raise ValueError("zero acknowledged writes in the soak")

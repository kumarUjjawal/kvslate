#!/usr/bin/env python3
"""Run provider qualification drills in a dedicated scratch prefix."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from aws_session import session_environment
from check import Client, DEFAULT_BINARY, ROOT, admin, daemon, frame
from qualification_route import router
from tls_fixture import fixture


def authenticate(client, settings):
    if "KVSLATE_PASSWORD" in settings:
        assert client.command("AUTH", settings["KVSLATE_PASSWORD"]) == (b"+", b"OK")


def takeover(binary, data, settings, transport):
    with router() as route, daemon(data, binary=binary, **settings) as (old, old_address):
        route.publish(old_address)
        with Client(route.server_address, transport) as routed, Client(old_address, transport) as stale:
            authenticate(routed, settings)
            authenticate(stale, settings)
            assert routed.command("SET", "owner", "old") == (b"+", b"OK")
            old.send_signal(signal.SIGSTOP)
            try:
                started = time.perf_counter()
                route.withdraw()
                with suppress(ConnectionResetError):
                    assert routed.reader.read(1) == b""
                with socket.create_connection(route.server_address, timeout=5) as disconnected:
                    with suppress(ConnectionResetError):
                        assert disconnected.recv(1) == b""
                with daemon(data, binary=binary, **settings) as (_, new_address):
                    route.publish(new_address)
                    with Client(route.server_address, transport) as new:
                        authenticate(new, settings)
                        assert new.command("GET", "owner") == (b"$", b"old")
                        handoff_ms = (time.perf_counter() - started) * 1000
                        assert new.command("SET", "owner", "new") == (b"+", b"OK")
                        old.send_signal(signal.SIGCONT)
                        stale.sock.settimeout(15)
                        with suppress(ConnectionResetError, BrokenPipeError):
                            stale.sock.sendall(frame("SET", "owner", "stale"))
                            assert stale.reader.read(1) == b""
                        assert old.wait(timeout=30) != 0
                        assert new.command("GET", "owner") == (b"$", b"new")
            finally:
                route.withdraw()
                if old.poll() is None:
                    old.send_signal(signal.SIGCONT)
    return round(handoff_ms, 3)


def verify_restored(address, settings, transport, value, deadline):
    with Client(address, transport) as client:
        authenticate(client, settings)
        assert client.command("GET", "strings") == (b"$", value)
        assert client.command("HGET", "hash", "field") == (b"$", value)
        assert client.command("PEXPIRETIME", "hash") == (b":", deadline)


def check_backup_source_isolation(data, settings, verifier_env):
    bucket = settings["KVSLATE_S3_BUCKET"]
    source_prefix = settings["KVSLATE_S3_PREFIX"] + "/"
    probe_prefix = source_prefix + "qualification/conditional-probe-"
    list_args = (
        "list-objects-v2", "--prefix", probe_prefix,
        "--max-keys", "1", "--no-paginate", "--query", "Contents[0].Key",
    )

    def s3(command, *, env=None):
        operation, *params = command
        return subprocess.run(
            ["aws", "s3api", operation, "--bucket", bucket, "--region", settings["AWS_REGION"],
             "--no-cli-pager", "--cli-error-format", "legacy", "--output", "json", *params],
            env=env, capture_output=True, text=True, timeout=30,
        )

    writer_listing = s3(list_args)
    writer_listing.check_returncode()
    key = json.loads(writer_listing.stdout)
    if not isinstance(key, str) or not key.startswith(probe_prefix):
        raise RuntimeError("writer could not confirm the synthetic S3 probe object")
    body = Path(data) / "source-access-probe"
    get_args = ("get-object", "--key", key, "--range", "bytes=0-0", body)
    s3(get_args).check_returncode()
    if body.read_bytes() != b"f":
        raise RuntimeError("writer did not download the expected byte from the S3 probe object")

    source_listing = ("list-objects-v2", "--prefix", source_prefix, "--max-keys", "1", "--no-paginate")
    for operation in (source_listing, get_args):
        result = s3(operation, env=verifier_env)
        if not result.returncode or "(AccessDenied)" not in result.stderr:
            raise RuntimeError(f"backup verifier {operation[0]} on the source must return AccessDenied")


def cold_read_sample(binary, data, settings, transport, value, index):
    metrics_path = Path(data) / f"cold-metrics-{index}.jsonl"
    trace_path = Path(data) / f"cold-trace-{index}.log"
    with trace_path.open("w+") as trace:
        with daemon(
            data, binary=binary, stderr=trace, **settings,
            KVSLATE_METRICS_FILE=str(metrics_path), KVSLATE_POINT_READ_TRACE="1",
            RUST_LOG="slatedb::read_trace=info",
        ) as (_, addr), Client(addr, transport) as client:
            authenticate(client, settings)
            started = time.perf_counter()
            assert client.command("GET", "strings") == (b"$", value)
            latency_ms = (time.perf_counter() - started) * 1000
        trace.seek(0)
        uncached_blocks = sum(
            int(count)
            for line in trace
            if "slatedb.read.read_blocks" in line and 'trace_id="kvslate.point_read"' in line
            for count in re.findall(r"\bcache_misses=(\d+)\b", line)
        )
    ready, closed = [json.loads(line) for line in metrics_path.read_text().splitlines()]
    assert ready["phase"] == "ready" and closed["phase"] == "closed"
    if int(settings.get("KVSLATE_POINT_READ_SLOTS", 0)):
        assert metric_total(closed, "kvslate.engine.snapshot_reads") == 1, "cold GET did not use a bounded snapshot"
    calls = request_delta(ready, closed, "slatedb.object_store.request_count", component="db")
    return {
        "latency_ms": latency_ms,
        "uncached_sst_blocks": uncached_blocks,
        "object_range_reads": calls.get("get_range", 0) + calls.get("get_ranges", 0),
    }


def run(data, settings, args, transport, ca_cert):
    binary = args.binary
    count, clients, value_size, pipeline = args.count, args.clients, args.value_bytes, args.pipeline
    assert admin(data, settings, "probe-conditional-create", binary=binary) == "conditional create verified"
    handoff_ms = takeover(binary, data, settings, transport)
    value = b"\x00\xff" + bytes(value_size - 2)
    with daemon(data, binary=binary, **settings) as (writer, addr), Client(addr, transport) as c:
        if "KVSLATE_PASSWORD" in settings:
            assert c.command("GET", "strings")[1].startswith(b"NOAUTH")
        authenticate(c, settings)
        if args.client_smoke:
            client_env = {key: value for key, value in os.environ.items() if not key.startswith(("AWS_", "KVSLATE_"))}
            client_env["KVSLATE_SMOKE_PASSWORD"] = settings["KVSLATE_PASSWORD"]
            subprocess.run(
                [sys.executable, ROOT / "scripts/client-smoke.py", "--host", addr[0], "--port", str(addr[1]),
                 "--ca-cert", ca_cert, "--redis-cli", args.redis_cli,
                 *(["--pinned-redis-cli"] if args.pinned_redis_cli else [])],
                env=client_env,
                stdout=sys.stderr, timeout=900, check=True,
            )
        assert c.command("MSET", "strings", value, "atomic", "v") == (b"+", b"OK")
        assert c.command("HSET", "hash", "field", value) == (b":", 1)
        deadline = time.time_ns() // 1_000_000 + 3_600_000
        assert c.command("PEXPIREAT", "hash", deadline) == (b":", 1)
        seed(c, value, args.seed_keys)
        writer.kill()
        writer.wait()

    recovery_inputs = json.loads(admin(data, settings, "inventory", binary=binary))
    recovery_started = time.perf_counter()
    with daemon(data, binary=binary, **settings) as (_, addr):
        crash_ready_ms = (time.perf_counter() - recovery_started) * 1000
        with Client(addr, transport) as c:
            authenticate(c, settings)
            before_read = time.perf_counter()
            assert c.command("GET", "strings") == (b"$", value)
            recovered_at = time.perf_counter()
            recovery_ms = (recovered_at - recovery_started) * 1000
            first_reopen_read_ms = (recovered_at - before_read) * 1000
            assert c.command("HGET", "hash", "field") == (b"$", value)
            assert c.command("PEXPIRETIME", "hash") == (b":", deadline)

    checkpoint = str(uuid.UUID(admin(data, settings, "checkpoint", binary=binary)))
    with daemon(data, binary=binary, **settings) as (_, addr), Client(addr, transport) as c:
        authenticate(c, settings)
        assert c.command("SET", "strings", "post-checkpoint") == (b"+", b"OK")

    prefix_setting = "KVSLATE_S3_PREFIX" if "KVSLATE_S3_BUCKET" in settings else "KVSLATE_LOCAL_PREFIX"
    source = settings.get(prefix_setting, "kvslate")
    destination = f"{source}-restored"
    restore_started = time.perf_counter()
    admin(data, settings, "restore", checkpoint, destination, binary=binary)
    restore_copy_ms = (time.perf_counter() - restore_started) * 1000
    restored = {**settings, prefix_setting: destination}
    if "KVSLATE_S3_BUCKET" not in settings:
        # A local independent restore must reopen with the old prefix out of view.
        (Path(data) / source).rename(Path(data) / "source-offline")
    with daemon(data, binary=binary, **restored) as (_, addr):
        verify_restored(addr, restored, transport, value, deadline)
        restore_ms = (time.perf_counter() - restore_started) * 1000
    backup_prefix = None
    backup_restore_ms = None
    independent_backup_restore_ms = None
    if args.s3 and os.environ.get("KVSLATE_BACKUP_BUCKET"):
        backup_bucket = os.environ["KVSLATE_BACKUP_BUCKET"]
        backup_region = os.environ["KVSLATE_BACKUP_REGION"]
        backup_prefix = os.environ["KVSLATE_BACKUP_PREFIX"].rstrip("/") + "/kvslate-qualification-" + uuid.uuid4().hex
        verifier_env = None
        if args.backup_verifier_profile:
            verifier_env = session_environment(args.backup_verifier_profile)
            check_backup_source_isolation(data, settings, verifier_env)
        backup_started = time.perf_counter()
        admin(data, settings, "restore", checkpoint, backup_prefix, "--s3-bucket", backup_bucket, "--region", backup_region, binary=binary)
        backup = {**settings, "AWS_REGION": backup_region, "KVSLATE_S3_BUCKET": backup_bucket, "KVSLATE_S3_PREFIX": backup_prefix}
        with daemon(data, binary=binary, child_env=verifier_env, **backup) as (_, addr):
            verify_restored(addr, backup, transport, value, deadline)
            backup_restore_ms = round((time.perf_counter() - backup_started) * 1000, 3)
            if verifier_env is not None:
                independent_backup_restore_ms = backup_restore_ms
    cold_prefix = f"{source}-cold"
    cold_settings = {**settings, prefix_setting: cold_prefix}
    cold_padding_keys = 32
    with daemon(data, binary=binary, **cold_settings) as (_, addr), Client(addr, transport) as client:
        authenticate(client, cold_settings)
        # Isolate the sampled key from startup metadata and the maintenance
        # index ranges, which may touch the first and last data blocks.
        padding = bytes(1024)
        entries = [("strings", value)]
        for prefix in ("seed", "trailing"):
            entries.extend((f"{prefix}:{index}", padding) for index in range(cold_padding_keys))
        pairs = [part for entry in entries for part in entry]
        assert client.command("MSET", *pairs) == (b"+", b"OK")
    cold_reads = [
        cold_read_sample(binary, data, cold_settings, transport, value, index) for index in range(args.cold_samples)
    ]
    verified_cold_reads = [
        read["latency_ms"] for read in cold_reads if read["uncached_sst_blocks"] and read["object_range_reads"]
    ]
    storage_before = json.loads(admin(data, restored, "inventory", binary=binary))
    metrics_path = Path(data) / "metrics.jsonl"
    with daemon(data, binary=binary, **restored, KVSLATE_METRICS_FILE=str(metrics_path)) as (writer, addr), Client(addr, transport) as c:
        authenticate(c, restored)
        assert c.command("GET", "strings") == (b"$", value)
        assert c.command("HGET", "hash", "field") == (b"$", value)
        assert c.command("GET", "atomic") == (b"$", b"v")
        latency = load(addr, restored, count, clients, value, pipeline, args.ttl_ms, transport)
        ttl_refresh = refresh_inline_ttl(c, args.ttl_refreshes, args.ttl_value_bytes)
        last_retirement = retire_hashes(c, args.retired_generations, args.retired_fields)
        if args.settle_ms:
            time.sleep(args.settle_ms / 1000)
        rss_kib = int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(writer.pid)]))
        writer.send_signal(signal.SIGTERM)
        assert writer.wait(timeout=30) == 0
        retirement_observation_ms = (
            round((time.monotonic() - last_retirement) * 1000, 3)
            if last_retirement is not None else None
        )

    storage_after = json.loads(admin(data, restored, "inventory", binary=binary))
    drained_checkpoint = admin(data, restored, "checkpoint", binary=binary)
    backlog = json.loads(admin(data, restored, "inspect-checkpoint", drained_checkpoint, binary=binary))
    ready, closed = [json.loads(line) for line in metrics_path.read_text().splitlines()]
    assert ready["phase"] == "ready" and closed["phase"] == "closed"
    counts = request_delta(ready, closed, "slatedb.object_store.request_count")
    errors = request_delta(ready, closed, "slatedb.object_store.error_count")
    command_metrics = telemetry(closed)
    if args.point_read_slots and not command_metrics.get("engine.snapshot_reads"):
        raise RuntimeError("the selected binary did not execute any bounded snapshot reads")
    if latency["load"]["write_samples"]:
        assert counts.get("put", 0) > 0, counts
    measured_commands = 3 + latency["load"]["read_samples"] + latency["load"]["write_samples"] + args.retired_generations * 2
    if args.ttl_refreshes:
        measured_commands += args.ttl_refreshes + 1
    factor = 1_000_000 / measured_commands
    per_million = {k: round(v * factor) for k, v in counts.items()}
    read_ops = {"get", "get_range", "get_ranges", "head"}
    estimated_cost = None
    if args.read_price_per_1000 is not None and args.write_price_per_1000 is not None:
        estimated_cost = round(sum(
            n * (args.read_price_per_1000 if kind in read_ops else args.write_price_per_1000) / 1000
            for kind, n in per_million.items() if kind != "delete"
        ), 4)
    return {
        "provider": "s3" if "KVSLATE_S3_BUCKET" in settings else "local",
        "region": os.environ.get("AWS_REGION") if "KVSLATE_S3_BUCKET" in settings else None,
        "bucket_class": os.environ.get("KVSLATE_S3_BUCKET_CLASS") if "KVSLATE_S3_BUCKET" in settings else None,
        "scratch_prefixes": {"source": source, "restored": destination, "backup": backup_prefix, "cold": cold_prefix},
        "conditional_create_verified": True,
        "takeover_verified": True,
        "endpoint_withdrawal_verified": True,
        "handoff_ms": handoff_ms,
        "client_smoke_verified": args.client_smoke,
        "pinned_client_smoke_verified": args.client_smoke and args.pinned_redis_cli,
        "restore_verified": True,
        "restore_checkpoint": checkpoint,
        "restore_copy_ms": round(restore_copy_ms, 3),
        "restore_ms": round(restore_ms, 3),
        "restored_expiration_verified": True,
        "tls_verified": transport is not None,
        "cross_bucket_backup_verified": backup_restore_ms is not None,
        "backup_restore_ms": backup_restore_ms,
        "independent_backup_restore_ms": independent_backup_restore_ms,
        "crash_recovery_ms": round(recovery_ms, 3),
        "crash_ready_ms": round(crash_ready_ms, 3),
        "recovery_inputs": recovery_inputs,
        "seed_keys_before_crash": args.seed_keys,
        "first_read_after_reopen_ms": round(first_reopen_read_ms, 3),
        "sampled_rss_kib": rss_kib,
        "connections": clients,
        "commands_per_connection_per_operation": count,
        "pipeline": pipeline,
        "point_read_slots": args.point_read_slots,
        "wal_flush_ms": int(settings.get("KVSLATE_FLUSH_MS", 100 if args.s3 else 10)),
        "value_bytes": value_size,
        "key_distribution": "one hot read key and one overwrite key per client; even 50/50 mix",
        "ttl_ms_on_each_write": args.ttl_ms,
        "cold_fixture_keys": 2 * cold_padding_keys + 1,
        "cold_read_samples": len(cold_reads),
        "cold_verified_samples": len(verified_cold_reads),
        "cold_read_evidence": cold_reads,
        "cold_first_read_latency_ms": percentiles([read["latency_ms"] for read in cold_reads]),
        "cold_object_read_latency_ms": percentiles(verified_cold_reads) if len(verified_cold_reads) == len(cold_reads) else None,
        "serving_prefix_storage": {"before_workload": storage_before, "after_workload": storage_after},
        "provider_api_calls": counts,
        "provider_api_calls_per_million_commands": per_million,
        "provider_api_errors": errors,
        "garbage_collection": {
            "calls": request_delta(ready, closed, "slatedb.object_store.request_count", component="gc"),
            "errors": request_delta(ready, closed, "slatedb.object_store.error_count", component="gc"),
        },
        "estimated_request_cost_per_million": estimated_cost,
        "measured_commands": measured_commands,
        "command_and_maintenance_metrics": command_metrics,
        "compaction_pressure": compaction_metrics(ready, closed),
        "slatedb_cache": cache_metrics(ready, closed),
        "cache_mib": int(settings.get("KVSLATE_CACHE_MIB", 0)),
        "retirement_churn": {
            "generations": args.retired_generations,
            "fields_per_generation": args.retired_fields,
            "settle_ms": args.settle_ms,
            "observation_ms_after_last_delete": retirement_observation_ms,
        },
        "checkpoint_backlog": backlog,
        "inline_ttl_refresh": ttl_refresh,
        **latency,
    }


def seed(client, value, count):
    batch = max(1, min(256, 900_000 // (len(value) + 64)))
    for offset in range(0, count, batch):
        args = [arg for index in range(offset, min(count, offset + batch)) for arg in (f"seed:{index}", value)]
        assert client.command("MSET", *args) == (b"+", b"OK")


def refresh_inline_ttl(client, count, value_bytes):
    if not count:
        return None
    assert client.command("SET", "ttl-refresh", b"x" * value_bytes) == (b"+", b"OK")
    samples = []
    for index in range(count):
        started = time.perf_counter()
        assert client.command("PEXPIRE", "ttl-refresh", 60_000 + index) == (b":", 1)
        samples.append((time.perf_counter() - started) * 1000)
    return {"value_bytes": value_bytes, "updates": count, "latency_ms": percentiles(samples)}


def retire_hashes(client, generations, fields):
    last = None
    args = [arg for field in range(fields) for arg in (f"field:{field}", b"payload")]
    for generation in range(generations):
        key = f"retiring:{generation}"
        assert client.command("HSET", key, *args) == (b":", fields)
        started = time.monotonic()
        assert client.command("DEL", key) == (b":", 1)
        last = started
    return last


def histogram_summary(value):
    total = value["count"]
    if not total:
        return {"count": 0, "p50_upper": None, "p95_upper": None, "p99_upper": None}
    assert sum(value["bucket_counts"]) == total, value
    limits = [*value["boundaries"], value["max"]]
    output = {"count": total}
    for p in (50, 95, 99):
        rank, seen = (total * p + 99) // 100, 0
        for limit, bucket in zip(limits, value["bucket_counts"]):
            seen += bucket
            if seen >= rank:
                output[f"p{p}_upper"] = limit
                break
    return output


def telemetry(snapshot):
    result = {}
    for row in snapshot["metrics"]:
        name = row["name"]
        if name.startswith("kvslate."):
            value = row["value"]
            result[name.removeprefix("kvslate.")] = histogram_summary(value) if isinstance(value, dict) else value
    return result


def metric_total(snapshot, name):
    values = [metric["value"] for metric in snapshot["metrics"] if metric["name"] == name]
    return sum(values) if values else None


def metric_change(ready, closed, name):
    end = metric_total(closed, name)
    return None if end is None else end - (metric_total(ready, name) or 0)


def compaction_metrics(ready, closed):
    return {
        "l0_ssts_at_close": metric_total(closed, "slatedb.db.l0_sst_count"),
        "l0_stalls": metric_change(ready, closed, "slatedb.db.l0_stall_count"),
        "backpressure": metric_change(ready, closed, "slatedb.db.backpressure_count"),
        "memtable_bytes": metric_change(ready, closed, "slatedb.db.memtable_write_bytes"),
        "l0_flush_bytes": metric_change(ready, closed, "slatedb.db.l0_flush_bytes"),
        "bytes_compacted": metric_change(ready, closed, "slatedb.compactor.bytes_compacted"),
    }


def cache_metrics(ready, closed):
    def results(snapshot):
        counts = {"hit": 0, "miss": 0}
        for metric in snapshot["metrics"]:
            if metric["name"] == "slatedb.db_cache.access_count":
                counts[dict(metric["labels"])["result"]] += metric["value"]
        return counts
    before, after = results(ready), results(closed)
    hits, misses = (after[result] - before[result] for result in ("hit", "miss"))
    return {"hits": hits, "misses": misses, "hit_ratio": hits / (hits + misses) if hits + misses else None}


BUDGET_PATHS = {
    "warm_read_p99_ms": ("read_latency_ms", "p99"),
    "cold_read_p99_ms": ("cold_object_read_latency_ms", "p99"),
    "durable_write_p99_ms": ("write_latency_ms", "p99"),
    "queue_p99_upper_seconds": ("command_and_maintenance_metrics", "engine.queue_seconds", "p99_upper"),
    "rejected_commands": ("command_and_maintenance_metrics", "engine.rejected"),
    "failed_workload_requests": ("load", "failed_requests"),
    "crash_recovery_ms": ("crash_recovery_ms",),
    "handoff_ms": ("handoff_ms",),
    "restore_ms": ("restore_ms",),
    "backup_restore_ms": ("backup_restore_ms",),
    "independent_backup_restore_ms": ("independent_backup_restore_ms",),
    "request_cost_per_million": ("estimated_request_cost_per_million",),
    "retired_jobs": ("checkpoint_backlog", "retired_jobs"),
    "reclaim_p99_upper_seconds": ("command_and_maintenance_metrics", "maintenance.reclaim_age_seconds", "p99_upper"),
    "retired_logical_bytes": ("checkpoint_backlog", "retired_logical_bytes"),
    "expired_index_rows": ("checkpoint_backlog", "expired_index_rows"),
    "oldest_expiry_lag_ms": ("checkpoint_backlog", "oldest_expiry_lag_ms"),
}


def parse_budget(path):
    limits = json.loads(path.read_text())
    if not isinstance(limits, dict) or not limits:
        raise ValueError("launch budget must be a nonempty JSON object")
    for name, limit in limits.items():
        if name not in BUDGET_PATHS:
            raise ValueError(f"unknown launch budget field {name!r}")
        if isinstance(limit, bool) or not isinstance(limit, (int, float)) or not math.isfinite(limit) or limit < 0:
            raise ValueError(f"launch budget field {name!r} must be a finite nonnegative number")
    return limits


def evaluate_budget(report, limits):
    if limits is None:
        return {"status": "characterization", "checks": {}}
    checks = {}
    for name, limit in {"failed_workload_requests": 0, **limits}.items():
        measured = report
        for key in BUDGET_PATHS[name]:
            measured = measured.get(key) if isinstance(measured, dict) else None
        outcome = "missing" if measured is None else "pass" if measured <= limit else "fail"
        checks[name] = {"observed": measured, "maximum": limit, "status": outcome}
    unexpected = report["load"]["unexpected_replies"]
    checks["unexpected_workload_replies"] = {
        "observed": unexpected, "maximum": 0, "status": "fail" if unexpected else "pass",
    }
    return {"status": "pass" if all(check["status"] == "pass" for check in checks.values()) else "fail", "checks": checks}


def request_delta(ready, closed, name, *, component=None):
    def totals(snapshot):
        output = {}
        for metric in snapshot["metrics"]:
            if metric["name"] != name:
                continue
            labels = dict(metric["labels"])
            if component is None or labels.get("component") == component:
                api = labels.get("api", "unknown")
                output[api] = output.get(api, 0) + metric["value"]
        return output
    start, end = totals(ready), totals(closed)
    return {kind: count - start.get(kind, 0) for kind, count in end.items()}


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}": round(ordered[(len(ordered) * p + 99) // 100 - 1], 3) for p in (50, 95, 99)}


def load(address, settings, count, clients, value, pipeline, ttl_ms, transport):
    def worker(index):
        samples = {"read": [], "write": []}
        outcomes = dict.fromkeys(("attempted", "rejected", "error_replies", "unexpected_replies", "unanswered"), 0)
        with Client(address, transport) as c:
            authenticate(c, settings)
            read = frame("GET", "strings")
            expiry = ("PX", ttl_ms) if ttl_ms else ()
            write = frame("SET", f"loaded:{index}", value, *expiry)
            for offset in range(0, count, pipeline):
                batch = min(pipeline, count - offset)
                for kind, command, expected in [("read", read, (b"$", value)), ("write", write, (b"+", b"OK"))]:
                    start = time.perf_counter()
                    remaining = batch
                    outcomes["attempted"] += batch
                    try:
                        c.sock.sendall(command * batch)
                        for _ in range(batch):
                            reply = c.reply()
                            remaining -= 1
                            if reply == expected:
                                samples[kind].append((time.perf_counter() - start) * 1000)
                            elif reply[0] == b"-":
                                field = "rejected" if reply[1].split(b" ", 1)[0] == b"TRYAGAIN" else "error_replies"
                                outcomes[field] += 1
                            else:
                                outcomes["unexpected_replies"] += 1
                    except (OSError, AssertionError, ValueError):
                        outcomes["unanswered"] += remaining
                        return samples, outcomes
        return samples, outcomes
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        runs = list(pool.map(worker, range(clients)))
    seconds = time.perf_counter() - started
    reads = [sample for samples, _ in runs for sample in samples["read"]]
    writes = [sample for samples, _ in runs for sample in samples["write"]]
    totals = {field: sum(outcomes[field] for _, outcomes in runs) for field in runs[0][1]}
    planned = count * clients * 2
    completed = len(reads) + len(writes)
    return {
        "read_latency_ms": percentiles(reads) if reads else None,
        "write_latency_ms": percentiles(writes) if writes else None,
        "load": {
            "read_samples": len(reads),
            "write_samples": len(writes),
            "failed_requests": planned - completed,
            "rejected_requests": totals["rejected"],
            "error_replies": totals["error_replies"],
            "unexpected_replies": totals["unexpected_replies"],
            "unanswered_requests": totals["unanswered"],
            "unattempted_requests": planned - totals["attempted"],
            "duration_ms": round(seconds * 1000, 3),
            "commands_per_second": round(completed / seconds, 3),
        },
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=DEFAULT_BINARY,
                        help="kvslated executable for every server and admin subprocess")
    parser.add_argument("--s3", action="store_true")
    parser.add_argument("--tls", action="store_true", help="qualify scratch clients over authenticated TLS")
    parser.add_argument("--client-smoke", action="store_true", help="exercise the four Redis clients over TLS")
    parser.add_argument("--redis-cli", default="redis-cli", help="redis-cli executable for --client-smoke")
    parser.add_argument("--pinned-redis-cli", action="store_true", help="use the pinned reference image for --client-smoke")
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--value-bytes", type=int, default=1024)
    parser.add_argument("--pipeline", type=int, default=1)
    parser.add_argument("--point-read-slots", type=int, choices=range(9), default=0,
                        help="maximum concurrent standalone GET snapshots")
    parser.add_argument("--cold-samples", type=int, default=8)
    parser.add_argument("--ttl-ms", type=int, default=0)
    parser.add_argument("--seed-keys", type=int, default=0)
    parser.add_argument("--cache-mib", type=int, default=0)
    parser.add_argument("--retired-generations", type=int, default=0)
    parser.add_argument("--retired-fields", type=int, default=96)
    parser.add_argument("--settle-ms", type=int, default=0)
    parser.add_argument("--ttl-refreshes", type=int, default=0)
    parser.add_argument("--ttl-value-bytes", type=int, default=256 * 1024)
    parser.add_argument("--budget", type=Path)
    parser.add_argument("--backup-verifier-profile", help="AWS CLI profile for an independent backup reopen")
    parser.add_argument("--read-price-per-1000", type=float)
    parser.add_argument("--write-price-per-1000", type=float)
    args = parser.parse_args()
    if args.count < 1 or not 1 <= args.clients <= 16 or not 2 <= args.value_bytes <= 65536 or not 1 <= args.pipeline <= 16 or not 1 <= args.cold_samples <= 100 or args.ttl_ms < 0:
        parser.error("invalid workload dimensions")
    if not 0 <= args.seed_keys <= 100_000 or not 0 <= args.retired_generations <= 10_000 or not 1 <= args.retired_fields <= 256:
        parser.error("invalid seed or retirement workload dimensions")
    if args.cache_mib < 0:
        parser.error("cache size must be nonnegative")
    if not 0 <= args.settle_ms <= 60_000 or not 0 <= args.ttl_refreshes <= 10_000 or not 1 <= args.ttl_value_bytes <= 900_000:
        parser.error("invalid settle or TTL workload dimensions")
    prices = (args.read_price_per_1000, args.write_price_per_1000)
    if (prices[0] is None) != (prices[1] is None) or any(p is not None and (not math.isfinite(p) or p < 0) for p in prices):
        parser.error("supply both read and write prices as finite nonnegative values")
    try:
        limits = parse_budget(args.budget) if args.budget else None
    except (ValueError, OSError) as error:
        parser.error(str(error))
    if args.pinned_redis_cli and (not args.client_smoke or args.redis_cli != "redis-cli"):
        parser.error("--pinned-redis-cli requires --client-smoke and replaces --redis-cli")
    if args.client_smoke and not args.tls:
        parser.error("--client-smoke requires --tls")
    keys = ("KVSLATE_S3_BUCKET", "KVSLATE_S3_PREFIX", "KVSLATE_PASSWORD", "AWS_REGION", "KVSLATE_S3_BUCKET_CLASS")
    if args.s3 and not all(os.environ.get(key) for key in keys):
        parser.error("S3 requires " + ", ".join(keys))
    if not args.s3 and os.environ.get("KVSLATE_S3_BUCKET"):
        parser.error("unset KVSLATE_S3_BUCKET for local qualification")
    settings = {key: os.environ[key] for key in keys} if args.s3 else {}
    settings["KVSLATE_CACHE_MIB"] = str(args.cache_mib)
    settings["KVSLATE_POINT_READ_SLOTS"] = str(args.point_read_slots)
    if os.environ.get("KVSLATE_FLUSH_MS"):
        settings["KVSLATE_FLUSH_MS"] = os.environ["KVSLATE_FLUSH_MS"]
    if args.s3:
        settings["KVSLATE_S3_PREFIX"] = settings["KVSLATE_S3_PREFIX"].rstrip("/") + "/kvslate-qualification-" + uuid.uuid4().hex
    backup_keys = ("KVSLATE_BACKUP_BUCKET", "KVSLATE_BACKUP_REGION", "KVSLATE_BACKUP_PREFIX")
    if args.s3 and any(os.environ.get(key) for key in backup_keys) and not all(os.environ.get(key) for key in backup_keys):
        parser.error("cross-bucket backup requires " + ", ".join(backup_keys))
    if args.backup_verifier_profile and (not args.s3 or not all(os.environ.get(key) for key in backup_keys)):
        parser.error("--backup-verifier-profile requires --s3 and a separate backup bucket configuration")
    if args.backup_verifier_profile and (
        os.environ["KVSLATE_BACKUP_BUCKET"] == settings["KVSLATE_S3_BUCKET"]
        or os.environ["KVSLATE_BACKUP_REGION"] != settings["AWS_REGION"]
    ):
        parser.error("the independent backup requires a distinct bucket in the writer Region")
    try:
        args.binary = args.binary.resolve(strict=True)
        if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
            parser.error(f"kvslated binary is not an executable file: {args.binary}")
        digest = hashlib.sha256()
        with args.binary.open("rb") as executable:
            for chunk in iter(lambda: executable.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError as error:
        parser.error(str(error))
    with tempfile.TemporaryDirectory() as data:
        transport = None
        ca_cert = None
        if args.tls:
            tls, transport, ca_cert = fixture(data)
            settings.update(tls)
            settings.setdefault("KVSLATE_PASSWORD", uuid.uuid4().hex)
        report = run(data, settings, args, transport, ca_cert)
        report["binary"] = {"path": str(args.binary), "sha256": digest.hexdigest()}
        report["budget_evaluation"] = evaluate_budget(report, limits)
        print(json.dumps(report, indent=2))
        return int(
            report["budget_evaluation"]["status"] == "fail"
            or (limits is None and report["load"]["failed_requests"] > 0)
        )


if __name__ == "__main__":
    raise SystemExit(main())

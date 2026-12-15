#!/usr/bin/env python3
"""Prove the local workload measures work and rejects a failed release budget."""

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import os
import socket
import subprocess
import sys
import tempfile
from unittest.mock import patch

from check import ROOT, fixture_env, frame
from qualification import check_backup_source_isolation, evaluate_budget, load


def qualify(budget, *extra):
    command = [
        sys.executable, ROOT / "scripts/qualification.py", "--tls", "--count", "8", "--clients", "2",
        "--cold-samples", "2", "--budget", budget, *extra,
    ]
    result = subprocess.run(command, stdout=subprocess.PIPE, text=True, timeout=120)
    return result.returncode, json.loads(result.stdout)


def check_load_failures():
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(5)

        def serve():
            conn, _ = listener.accept()
            with conn, conn.makefile("rb") as requests:
                conn.settimeout(5)
                reads = frame("GET", "strings") * 2
                assert requests.read(len(reads)) == reads
                conn.sendall(b"-TRYAGAIN admission full\r\n$1\r\nx\r\n")
                writes = frame("SET", "loaded:0", b"x") * 2
                assert requests.read(len(writes)) == writes
                conn.sendall(b"+OK\r\n")

        with ThreadPoolExecutor(max_workers=1) as pool:
            server = pool.submit(serve)
            result = load(listener.getsockname(), {}, 2, 1, b"x", 2, 0, None)
            server.result()
        report = result["load"]
        assert report["read_samples"] == report["write_samples"] == 1, report
        assert report["failed_requests"] == 2 and report["rejected_requests"] == 1, report
        assert report["unanswered_requests"] == 1 and report["unattempted_requests"] == 0, report
        assert evaluate_budget(result, {"warm_read_p99_ms": 5000})["status"] == "fail", report
        assert evaluate_budget(result, {"failed_workload_requests": 2})["status"] == "pass", report
        report["unexpected_replies"] = 1
        assert evaluate_budget(result, {"failed_workload_requests": 2})["status"] == "fail", report

    unverified = {
        "load": {"failed_requests": 0, "unexpected_replies": 0},
        "cold_first_read_latency_ms": {"p99": 1},
        "cold_object_read_latency_ms": None,
    }
    check = evaluate_budget(unverified, {"cold_read_p99_ms": 5000})["checks"]["cold_read_p99_ms"]
    assert check["status"] == "missing", check


def check_backup_role():
    settings = {"KVSLATE_S3_BUCKET": "fixture", "KVSLATE_S3_PREFIX": "source", "AWS_REGION": "ap-southeast-2"}
    verifier = {"AWS_ACCESS_KEY_ID": "fixture-verifier", "AWS_SESSION_TOKEN": "fixture-session"}
    key = "source/qualification/conditional-probe-fixture"

    with tempfile.TemporaryDirectory() as data:
        def probe(verifier_get_error):
            def run(command, *, env, **options):
                operation = command[2]
                if env is None and operation == "list-objects-v2":
                    return subprocess.CompletedProcess(command, 0, json.dumps(key), "")
                if env is None:
                    assert operation == "get-object" and command[command.index("--key") + 1] == key
                    Path(command[-1]).write_bytes(b"f")
                    return subprocess.CompletedProcess(command, 0, "", "")
                assert env is verifier
                if operation == "list-objects-v2":
                    assert command[command.index("--prefix") + 1] == "source/"
                    return subprocess.CompletedProcess(command, 254, "", "(AccessDenied)")
                assert operation == "get-object" and command[command.index("--key") + 1] == key
                if verifier_get_error is None:
                    return subprocess.CompletedProcess(command, 0, "", "")
                return subprocess.CompletedProcess(command, 254, "", f"({verifier_get_error})")
            return run

        with patch("qualification.subprocess.run", side_effect=probe("AccessDenied")) as aws:
            check_backup_source_isolation(data, settings, verifier)
            assert aws.call_count == 4
        for error in (None, "ExpiredToken"):
            with patch("qualification.subprocess.run", side_effect=probe(error)):
                try:
                    check_backup_source_isolation(data, settings, verifier)
                except RuntimeError as failure:
                    assert "get-object on the source must return AccessDenied" in str(failure)
                else:
                    raise AssertionError("the backup verifier passed without a source access denial")
        with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "fixture-writer"}):
            assert fixture_env(data, settings, verifier)["AWS_ACCESS_KEY_ID"] == "fixture-verifier"
            assert fixture_env(data, settings)["AWS_ACCESS_KEY_ID"] == "fixture-writer"

    report = {"load": {"failed_requests": 0, "unexpected_replies": 0}, "backup_restore_ms": 10}
    check = evaluate_budget(report, {"independent_backup_restore_ms": 5000})["checks"]
    assert check["independent_backup_restore_ms"]["status"] == "missing", check


def main():
    check_load_failures()
    check_backup_role()
    with tempfile.TemporaryDirectory() as directory:
        budget = Path(directory) / "budget.json"
        budget.write_text(json.dumps({
            "warm_read_p99_ms": 5000, "cold_read_p99_ms": 5000, "durable_write_p99_ms": 5000,
            "queue_p99_upper_seconds": 5, "reclaim_p99_upper_seconds": 5, "crash_recovery_ms": 5000,
            "handoff_ms": 5000, "restore_ms": 5000, "failed_workload_requests": 0,
            "request_cost_per_million": 50_000, "retired_jobs": 0, "retired_logical_bytes": 0,
        }))
        status, report = qualify(
            budget, "--seed-keys", "64", "--cache-mib", "8", "--retired-generations", "4",
            "--retired-fields", "48", "--settle-ms", "1500", "--ttl-refreshes", "4",
            "--ttl-value-bytes", "32768", "--read-price-per-1000", "0.001", "--write-price-per-1000", "0.001",
            "--point-read-slots", "1",
        )
        assert status == 0 and report["budget_evaluation"]["status"] == "pass", report
        assert report["endpoint_withdrawal_verified"] and report["takeover_verified"], report
        assert report["crash_recovery_ms"] >= report["crash_ready_ms"] > 0, report
        assert report["handoff_ms"] > 0 and report["restore_ms"] >= report["restore_copy_ms"] > 0, report
        assert report["restored_expiration_verified"] is True, report
        assert report["load"]["read_samples"] == report["load"]["write_samples"] == 16, report
        assert report["load"]["commands_per_second"] > 0, report
        assert report["load"]["failed_requests"] == 0, report
        assert report["cold_read_samples"] == report["cold_verified_samples"] == 2, report
        assert all(sample["uncached_sst_blocks"] > 0 and sample["object_range_reads"] > 0
                   for sample in report["cold_read_evidence"]), report
        storage = report["serving_prefix_storage"]
        for inventory in storage.values():
            assert inventory["sst_bytes"] + inventory["wal_bytes"] > 0, inventory
        assert report["provider_api_calls"]["put"] > 0, report
        gc = report["garbage_collection"]
        assert all(0 <= count <= report["provider_api_calls"][api] for api, count in gc["calls"].items()), report
        assert report["recovery_inputs"]["wal_bytes"] > 0, report
        assert report["slatedb_cache"]["hits"] > 0, report
        assert report["checkpoint_backlog"]["retired_jobs"] == 0, report
        metrics = report["command_and_maintenance_metrics"]
        assert metrics["engine.admitted"] == report["measured_commands"] == metrics["engine.published"], report
        assert metrics["engine.queue_seconds"]["count"] == report["measured_commands"], report
        assert report["point_read_slots"] == 1 and metrics["engine.snapshot_reads"] > 0, report
        for phase in ("queue", "execution", "durability", "reply"):
            assert metrics[f"engine.get.{phase}_seconds"]["count"] == report["load"]["read_samples"] + 2, report
            assert sum(metrics[f"engine.{kind}.{phase}_seconds"]["count"] for kind in ("get", "other")) == report["measured_commands"], report
        assert metrics["engine.ttl_rewrite_bytes"] == 4 * 32768, report
        assert metrics["maintenance.reclaimed_rows"] == 4 * 48, report
        assert metrics["maintenance.reclaimed_bytes"] > 0, report
        assert metrics["maintenance.reclaim_age_seconds"]["count"] == 4, report
        print(json.dumps(report, indent=2))

        budget.write_text(json.dumps({"crash_recovery_ms": 0, "restore_ms": 0, "request_cost_per_million": 10}))
        status, report = qualify(budget, "--cache-mib", "8")
        evaluation = report["budget_evaluation"]
        assert report["seed_keys_before_crash"] == 0 and report["cold_verified_samples"] == 2, report
        assert report["point_read_slots"] == 0 and report["command_and_maintenance_metrics"]["engine.snapshot_reads"] == 0, report
        assert status == 1 and evaluation["status"] == "fail", report
        assert evaluation["checks"]["crash_recovery_ms"]["status"] == "fail", report
        assert evaluation["checks"]["restore_ms"]["status"] == "fail", report
        assert evaluation["checks"]["request_cost_per_million"]["status"] == "missing", report
    print("qualification: measured engine, cache, recovery and backlog; failed and missing budgets rejected")


if __name__ == "__main__":
    main()

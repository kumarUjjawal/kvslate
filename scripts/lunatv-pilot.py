#!/usr/bin/env python3
"""Rehearse a migration to Kvslate with the LunaTV container."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from tls_fixture import fixture


ROOT = Path(__file__).resolve().parents[1]
LUNATV = "ghcr.io/moontechlab/lunatv@sha256:78daa9360dd7ee13a264269b4de754923e56340efe4bab32978a1ff01dd9d1ee"
RUNTIME = "rust@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1"
KVROCKS = (ROOT / "scripts/kvrocks-image").read_text().strip()
SCENARIO = (ROOT / "scripts/lunatv-pilot.mjs").read_text()
DB_PASSWORD = "pilot-db-ephemeral"


def docker(*args, check=True, stdin=None):
    result = subprocess.run(
        ["docker", *args], text=True, capture_output=True, timeout=120, input=stdin
    )
    if result.returncode and check:
        raise RuntimeError(result.stderr or result.stdout)
    return result.stdout.strip()


def inspect(container, format_string):
    return docker("inspect", "--format", format_string, container)


def ready(container, command):
    until = time.monotonic() + 45
    while time.monotonic() < until:
        if docker("exec", container, *command, check=False) == "ready":
            return
        time.sleep(0.25)
    raise RuntimeError(docker("logs", "--tail", "30", container))


def run(binaries, report):
    network = f"kvslate-lunatv-{uuid.uuid4().hex[:10]}"
    with ExitStack() as cleanup:
        directory = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="lunatv-pilot-"))
        tls_files, _, ca = fixture(directory)
        server_tls_mounts = (
            "-v", f"{tls_files['KVSLATE_TLS_CERT']}:/pilot-cert.pem:ro",
            "-v", f"{tls_files['KVSLATE_TLS_KEY']}:/pilot-key.pem:ro",
        )
        client_tls_mount = ("-v", f"{ca}:/pilot-ca.pem:ro")
        docker("network", "create", "--internal", network)
        cleanup.callback(docker, "network", "rm", network, check=False)
        target_volume = docker("volume", "create", f"{network}-target-data")
        cleanup.callback(docker, "volume", "rm", target_volume, check=False)

        def container(role, image, *command, options=(), namespace=network):
            name = f"{network}-{role}"
            docker("run", "-d", "--name", name, "--network", namespace, *options, image, *command)
            cleanup.callback(docker, "rm", "-fv", name, check=False)
            return name

        def application(role, host, port, namespace=network, *, tls=False):
            scheme = "rediss" if tls else "redis"
            options = (
                "-e", "USERNAME=pilot-owner", "-e", "PASSWORD=pilot-owner-ephemeral",
                "-e", "NEXT_PUBLIC_STORAGE_TYPE=kvrocks",
                "-e", f"KVROCKS_URL={scheme}://:{DB_PASSWORD}@{host}:{port}",
            )
            if tls:
                options += (*client_tls_mount, "-e", "NODE_EXTRA_CA_CERTS=/pilot-ca.pem")
            name = container(role, LUNATV, namespace=namespace, options=options)
            wait_for_application(name)
            return name

        def wait_for_application(name):
            probe = (
                "fetch('http://127.0.0.1:3000/login',{signal:AbortSignal.timeout(3000)})"
                ".then(r=>{if(r.ok) console.log('ready')}).catch(()=>{})"
            )
            ready(name, ("node", "-e", probe))

        def daemon(role, *, persistent=False, tls=False):
            options = (
                "-v", f"{binaries}:/pilot:ro", "-e", "KVSLATE_DATA_DIR=/state",
                "-e", f"KVSLATE_CHANGE_CAPTURE={os.environ.get('KVSLATE_PARITY_CAPTURE', '0')}",
                "-e", "KVSLATE_LISTEN=127.0.0.1:6379", "-e", f"KVSLATE_PASSWORD={DB_PASSWORD}",
            )
            if persistent:
                options += ("-v", f"{target_volume}:/state")
            if tls:
                options += (
                    *server_tls_mounts, "-e", "KVSLATE_TLS_CERT=/pilot-cert.pem",
                    "-e", "KVSLATE_TLS_KEY=/pilot-key.pem",
                )
            name = container(role, RUNTIME, "/pilot/kvslated", namespace=target_namespace, options=options)
            wait_for_daemon(name)
            return name

        def wait_for_daemon(name):
            ready(name, ("bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/6379 && echo ready"))

        def scenario(label, app, phase):
            output = docker("exec", "-i", app, "node", "--input-type=module", "-", phase, stdin=SCENARIO)
            report["scenarios"][label] = json.loads(output)

        def importer(mode, *addresses):
            result = docker(
                "exec", "-e", f"KVSLATE_MIGRATE_SOURCE_PASSWORD={DB_PASSWORD}",
                "-e", f"KVSLATE_MIGRATE_TARGET_PASSWORD={DB_PASSWORD}",
                target, "/pilot/kvslate-migrate", mode, *addresses,
            )
            report["migration"].append({"operation": mode, "output": result})

        def assert_same_application(source_app, target_app):
            def environment(app):
                return dict(value.split("=", 1) for value in json.loads(inspect(app, "{{json .Config.Env}}")))

            source_env, target_env = environment(source_app), environment(target_app)
            assert source_env.pop("KVROCKS_URL") != target_env.pop("KVROCKS_URL")
            assert source_env == target_env
            image = inspect(source_app, "{{.Image}}")
            assert inspect(target_app, "{{.Image}}") == image
            return image

        def source_counts():
            stats = docker(
                "exec", "-e", f"REDISCLI_AUTH={DB_PASSWORD}", source,
                "redis-cli", "-p", "6666", "INFO", "commandstats",
            )
            counts = {}
            for line in stats.splitlines():
                if line.startswith("cmdstat_"):
                    name, values = line.removeprefix("cmdstat_").split(":", 1)
                    counts[name] = int(values.split(",", 1)[0].removeprefix("calls="))
            assert counts, "Kvrocks did not return command counters"
            return counts

        def record_source_commands(phase, before):
            counts = source_counts()
            # Leave out the INFO sample and the AUTH used to collect it.
            counts["auth"] -= 1
            counts["info"] -= 1
            report.setdefault("source_commands", {})[phase] = {
                name: calls - before.get(name, 0)
                for name, calls in sorted(counts.items())
                if calls > before.get(name, 0)
            }

        source = container(
            "source", KVROCKS, "--bind", "0.0.0.0", "--requirepass", DB_PASSWORD,
            "--tls-port", "6667", "--tls-cert-file", "/pilot-cert.pem",
            "--tls-key-file", "/pilot-key.pem", "--tls-ca-cert-file", "/pilot-ca.pem",
            "--tls-auth-clients", "no", options=("--no-healthcheck", *server_tls_mounts, *client_tls_mount),
        )
        source_ip = inspect(source, "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}")
        source_endpoint = f"{source_ip}:6666"
        target_endpoint = "127.0.0.1:6379"
        anchor = container("loopback", RUNTIME, "sleep", "infinity")
        target_namespace = f"container:{anchor}"

        # A fresh target exercises the application's own startup migrations as well as the HTTP flow.
        clean = daemon("clean-db")
        clean_app = application("clean-app", "127.0.0.1", 6379, target_namespace)
        scenario("fresh_kvslate", clean_app, "seed")
        report["fresh_startup_markers"] = docker(
            "run", "--rm", "--network", target_namespace,
            "-e", f"REDISCLI_AUTH={DB_PASSWORD}", "--entrypoint", "redis-cli", KVROCKS,
            "-p", "6379", "--raw", "MGET", "sys:migration:hash_v2", "sys:migration:pwd_hash_v1",
        ).splitlines()
        assert report["fresh_startup_markers"] == ["done", "done"]
        docker("rm", "-fv", clean_app, clean)

        before = source_counts()
        source_app = application("source-app", source, 6666)
        scenario("source_seed", source_app, "seed")
        record_source_commands("startup_and_seed", before)
        scenario("source_load", source_app, "measure")
        target = daemon("target-db", persistent=True)
        pause = time.monotonic()
        docker("stop", source_app)
        importer("inspect", source_endpoint)
        importer("copy", source_endpoint, target_endpoint)
        importer("verify", source_endpoint, target_endpoint)
        docker("kill", target)
        docker("start", target)
        wait_for_daemon(target)
        importer("verify", source_endpoint, target_endpoint)

        migrated = application("migrated-app", "127.0.0.1", 6379, target_namespace)
        report["application_image_id"] = assert_same_application(source_app, migrated)
        scenario("migrated_read", migrated, "verify")
        report["pause_through_verified_flow_s"] = round(time.monotonic() - pause, 3)
        scenario("migrated_load", migrated, "measure")
        before = source_counts()
        docker("start", source_app)
        wait_for_application(source_app)
        scenario("source_updates", source_app, "exercise")
        record_source_commands("restart_and_updates", before)
        scenario("target_updates", migrated, "exercise")
        docker("stop", source_app, migrated)
        importer("verify", source_endpoint, target_endpoint)

        docker("start", migrated)
        wait_for_application(migrated)
        scenario("target_before_crash", migrated, "verify-updated")
        recovery = time.monotonic()
        docker("kill", target)
        docker("start", target)
        wait_for_daemon(target)
        scenario("target_after_crash", migrated, "verify-updated")
        report["recovery_through_verified_flow_s"] = round(time.monotonic() - recovery, 3)

        # Reopen the very same store behind its native TLS listener for the app probes.
        docker("stop", migrated, target)
        secure = daemon("tls-db", persistent=True, tls=True)
        secure_source = application("tls-source-app", "127.0.0.1", 6667, f"container:{source}", tls=True)
        secure_target = application("tls-target-app", "127.0.0.1", 6379, target_namespace, tls=True)
        assert assert_same_application(secure_source, secure_target) == report["application_image_id"]
        scenario("tls_source", secure_source, "verify-updated")
        scenario("tls_target", secure_target, "verify-updated")
        recovery = time.monotonic()
        docker("kill", secure)
        docker("start", secure)
        wait_for_daemon(secure)
        scenario("tls_target_after_crash", secure_target, "verify-updated")
        report["tls_recovery_through_verified_flow_s"] = round(time.monotonic() - recovery, 3)
        report["result"] = "pass"


def sha256(path):
    with path.open("rb") as artifact:
        return hashlib.file_digest(artifact, "sha256").hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", type=Path, help="Directory containing Linux arm64 bins")
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args()
    binaries = args.binaries.resolve()
    report = {
        "result": "fail",
        "lunatv": LUNATV,
        "kvrocks": KVROCKS,
        "runtime": RUNTIME,
        "binary_sha256": {
            name: sha256(binaries / name)
            for name in ("kvslated", "kvslate-migrate")
        },
        "scenarios": {},
        "migration": [],
    }
    try:
        run(binaries, report)
    except (AssertionError, RuntimeError, subprocess.SubprocessError) as error:
        report["error"] = str(error)
        raise
    finally:
        args.report.write_text(json.dumps(report, indent=2) + "\n")

import os
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager

from .runner import Client, DEFAULT_BINARY, admin, daemon, fixture_env


def formats(baseline, binary=DEFAULT_BINARY, s3=False):
    settings = {}
    if s3:
        required = ("AWS_REGION", "KVSLATE_S3_BUCKET", "KVSLATE_S3_PREFIX", "KVSLATE_PASSWORD")
        if any(not os.environ.get(key) for key in required):
            raise ValueError("S3 format checks require " + ", ".join(required))
        settings = {key: os.environ[key] for key in required}
        scope = settings["KVSLATE_S3_PREFIX"].rstrip("/")
        if not scope:
            raise ValueError("S3 format checks require a dedicated scratch prefix")
        settings["KVSLATE_S3_PREFIX"] = f"{scope}/format-{uuid.uuid4().hex}/source"
        destination = settings["KVSLATE_S3_PREFIX"].removesuffix("/source") + "/rollback"
        print(f"S3 format source and rollback prefixes: {settings['KVSLATE_S3_PREFIX']} {destination}", flush=True)

    @contextmanager
    def open_client(directory, executable, options):
        with daemon(directory, binary=executable, **options) as (writer, address), Client(address) as client:
            if password := options.get("KVSLATE_PASSWORD"):
                assert client.command("AUTH", password) == (b"+", b"OK")
            yield writer, client

    expiry = time.time_ns() // 1_000_000 + 3_600_000
    seed_binary = baseline or binary
    with tempfile.TemporaryDirectory() as data, tempfile.TemporaryDirectory() as rollback_dir:
        with open_client(data, seed_binary, settings) as (_, old):
            assert old.command("SET", b"binary\x00", b"old\xff") == (b"+", b"OK")
            assert old.command("HSET", "profile", b"\x00", b"old\x00") == (b":", 1)
            assert old.command("PEXPIREAT", "profile", expiry) == (b":", 1)
        with open_client(data, binary, settings) as (_, current):
            assert current.command("GET", b"binary\x00") == (b"$", b"old\xff")
            assert current.command("HGET", "profile", b"\x00") == (b"$", b"old\x00")
            assert current.command("PEXPIRETIME", "profile") == (b":", expiry)
            assert current.command("SET", "rollback", "safe") == (b"+", b"OK")
        if baseline is not None:
            with open_client(data, baseline, settings) as (_, old):
                assert old.command("GET", "rollback") == (b"$", b"safe")
        checkpoint = admin(data, settings, "checkpoint", binary=binary)
        with open_client(data, binary, settings) as (writer, current):
            assert current.command("SADD", "migrated", "new") == (b":", 1)
            assert current.command("SET", "rollback", "after-upgrade") == (b"+", b"OK")
            writer.kill()
            assert writer.wait(timeout=20) == -9
        if baseline is not None:
            old = subprocess.run(
                [baseline],
                env=fixture_env(data, settings),
                capture_output=True, text=True, timeout=75 if s3 else 10,
            )
            assert old.returncode != 0 and "READY" not in old.stdout and "Error: Format" in old.stderr, old
        with open_client(data, binary, settings) as (_, current):
            assert current.command("GET", b"binary\x00") == (b"$", b"old\xff")
            assert current.command("SCARD", "migrated") == (b":", 1)
            assert current.command("GET", "rollback") == (b"$", b"after-upgrade")
        if s3:
            restore_args = (destination,)
            restored = {**settings, "KVSLATE_S3_PREFIX": destination}
        else:
            restore_args = ("kvslate", "--local-dir", rollback_dir)
            restored = settings
        started = time.monotonic()
        assert admin(data, settings, "restore", checkpoint, *restore_args, binary=binary).startswith("restored ")
        with open_client(rollback_dir, seed_binary, restored) as (_, old):
            assert old.command("GET", b"binary\x00") == (b"$", b"old\xff")
            assert old.command("HGET", "profile", b"\x00") == (b"$", b"old\x00")
            assert old.command("GET", "rollback") == (b"$", b"safe")
            assert old.command("EXISTS", "migrated") == (b":", 0)
        with open_client(rollback_dir, binary, restored) as (_, current):
            assert current.command("PEXPIRETIME", "profile") == (b":", expiry)
        if s3:
            print(f"checkpoint={checkpoint} rollback_and_verify_s={time.monotonic() - started:.3f}")
    print("formats: version 1 reads, version 2 upgrade, and checkpoint rollback with exact expiry passed")
    if baseline is not None:
        print("formats: the format 1 binary reopened the pre-upgrade store and rejected the upgraded store")

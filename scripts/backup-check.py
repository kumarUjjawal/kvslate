#!/usr/bin/env python3
"""Verify restore from an independent checkpoint copy without the original store."""

from pathlib import Path
import subprocess
import tempfile
import time

from check import Client, ROOT, admin, daemon, fixture_env


def main():
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch)
        primary, backup, recovery = (root / name for name in ("primary", "backup", "recovery"))
        backup.mkdir()
        recovery.mkdir()
        deadline = int(time.time() * 1000) + 120_000
        with daemon(primary) as (_, address), Client(address) as c:
            assert c.command("SET", b"string\x00", b"\xff", "PXAT", deadline) == (b"+", b"OK")
            assert c.command("HSET", "hash", b"field\xff", b"value\x00") == (b":", 1)
            assert c.command("PEXPIREAT", "hash", deadline) == (b":", 1)
            assert c.command("ZADD", "zset", "1.5", b"member\x00") == (b":", 1)
        checkpoint = admin(primary, {}, "checkpoint")
        assert admin(primary, {}, "restore", checkpoint, "backup", "--local-dir", str(backup)).startswith("restored ")
        for options, error in [
            (["--local-dir", str(backup)], "occupied"),
            (["--local-dir", str(primary)], "separate from the source"),
        ]:
            result = subprocess.run(
                [ROOT / "target/debug/kvslated", "restore", checkpoint, "backup", *options],
                env=fixture_env(primary, {}), capture_output=True, text=True, timeout=10,
            )
            assert result.returncode != 0 and error in result.stderr, result
        (root / "primary").rename(root / "offline")
        backup_checkpoint = admin(backup, {"KVSLATE_LOCAL_PREFIX": "backup"}, "checkpoint")
        assert admin(backup, {"KVSLATE_LOCAL_PREFIX": "backup"}, "restore", backup_checkpoint, "recovered", "--local-dir", str(recovery)).startswith("restored ")
        backup.rename(root / "backup-offline")
        with daemon(recovery, KVSLATE_LOCAL_PREFIX="recovered") as (_, address), Client(address) as c:
            assert c.command("GET", b"string\x00") == (b"$", b"\xff")
            assert c.command("HGET", "hash", b"field\xff") == (b"$", b"value\x00")
            assert c.command("ZSCORE", "zset", b"member\x00") == (b"$", b"1.5")
            for name in [b"string\x00", "hash"]:
                # Neither strict comparison may succeed against the original absolute deadline.
                assert c.command("PEXPIREAT", name, deadline, "GT") == (b":", 0)
                assert c.command("PEXPIREAT", name, deadline, "XX", "LT") == (b":", 0)
    print("independent backup and recovery passed with both prior stores offline")


if __name__ == "__main__":
    main()

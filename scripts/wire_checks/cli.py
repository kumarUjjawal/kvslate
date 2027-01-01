"""Check command-line exits before the programs open any resources."""

import json
import os
import re
import select
import subprocess
import tempfile
from pathlib import Path

from .runner import Client, DEFAULT_BINARY, ROOT


PROGRAMS = {
    "kvslated": (
        "inventory", "checkpoint", "checkpoint-position", "inspect-checkpoint",
        "verify-changes", "restore", "probe-conditional-create", "managed-launch",
    ),
    "kvslate-migrate": ("inspect", "copy", "verify"),
    "kvslate-supervisor": (
        "init", "run", "route", "status", "switchover", "retire",
        "prepare-detach", "release-detached",
    ),
}

INVALID = {
    "kvslated": [("checkpoint", "extra"), ("inspect-checkpoint", "bad-id"),
                 ("restore", "00000000-0000-0000-0000-000000000001", "backup", "--region", "test")],
    "kvslate-migrate": [("inspect",), ("inspect", "bad-address"),
                        ("copy", "127.0.0.1:6379", "127.0.0.1:6380", "--workers", "0")],
    "kvslate-supervisor": [("run",), ("init", "missing.json", "shard"),
                           ("run", "missing.json", "shard", "extra")],
}


def cli():
    manifest = (ROOT / "Cargo.toml").read_text()
    version = re.search(r'^version = "([^"]+)"$', manifest, re.MULTILINE)[1]
    env = {key: value for key, value in os.environ.items() if not key.startswith("KVSLATE_")}
    # A CLI-only request must succeed even if the server configuration is invalid.
    env["KVSLATE_LISTEN"] = "invalid"
    with tempfile.TemporaryDirectory() as directory:
        for name, commands in PROGRAMS.items():
            binary = DEFAULT_BINARY.with_name(name)

            def run(*args):
                result = subprocess.run(
                    [binary, *args], cwd=directory, env=env,
                    capture_output=True, text=True, timeout=2,
                )
                return result.returncode, result.stdout, result.stderr

            status, help_text, error = run("--help")
            assert (status, error) == (0, ""), (name, status, help_text, error)
            assert f"Usage: {name}" in help_text, help_text
            for command in commands:
                assert re.search(rf"^  {command}(?: |$)", help_text, re.MULTILINE), help_text
            assert run("-h") == (0, help_text, ""), name
            status, version_text, error = run("--version")
            assert (status, error) == (0, ""), (name, status, version_text, error)
            first, *details = version_text.splitlines()
            assert first == f"{name} {version}", version_text
            if name == "kvslated":
                assert len(details) == 1 and re.fullmatch(r"Storage format: [1-9][0-9]*", details[0]), version_text
                assert "KVSLATE_DATA_DIR" in help_text and "kvslate-data" in help_text, help_text
            else:
                assert not details, version_text
            assert run("-V") == (0, version_text, ""), name
            for args in [("--unknown",), ("unknown-command", "missing.json"),
                         ("--help", "extra"), *INVALID[name]]:
                status, output, error = run(*args)
                assert (status, output) == (2, ""), (name, args, status, output, error)
                summary, _, usage = error.partition("\n")
                assert summary.startswith(f"{name}: ") and 'Error: "' not in error, error
                assert f"Usage: {name}" in usage, error
        bad_config = subprocess.run(
            [DEFAULT_BINARY], cwd=directory, env=env,
            capture_output=True, text=True, timeout=2,
        )
        assert (bad_config.returncode, bad_config.stdout, bad_config.stderr) == (
            1, "", "Error: AddrParseError(Socket)\n",
        ), bad_config
        assert not list(Path(directory).iterdir()), "CLI request created a file"
    print("CLI help, version and usage errors passed")
    env.pop("RUST_LOG", None)
    env["KVSLATE_LISTEN"] = "127.0.0.1:0"
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        default_dir = root / "kvslate-data"
        check_start(directory, env, version, default_dir, created=True)
        check_start(directory, env, version, default_dir, created=False)
        relative_path = "nested/data folder"
        check_start(directory, {**env, "KVSLATE_DATA_DIR": relative_path}, version,
                    root / relative_path, created=True)
        (root / "linked").symlink_to(root / relative_path, target_is_directory=True)
        check_start(directory, {**env, "KVSLATE_DATA_DIR": "linked"}, version,
                    root / relative_path, created=False)
    print("CLI startup log and readiness passed")


def check_start(directory, env, version, data_dir, *, created):
    with subprocess.Popen(
        [DEFAULT_BINARY], cwd=directory, env=env, bufsize=0,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as proc:
        try:
            assert select.select([proc.stdout], [], [], 2)[0], "readiness deadline"
            ready = proc.stdout.readline()
            match = re.fullmatch(rb"READY 127\.0\.0\.1:([1-9][0-9]*)\n", ready)
            assert match, ready
            with Client(("127.0.0.1", int(match[1]))) as client:
                assert client.command("PING") == (b"+", b"PONG")
            proc.terminate()
            other_output, error = proc.communicate(timeout=2)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    assert (proc.returncode, other_output) == (0, b""), (proc.returncode, other_output, error)
    start = error.decode().splitlines()
    assert len(start) == 1, start
    expected_path = json.dumps(str(data_dir), ensure_ascii=False)
    expected = (
        rf"kvslated version={re.escape(version)} storage_format=[1-9][0-9]* storage=local "
        rf"listen=127\.0\.0\.1:{int(match[1])} data_dir={re.escape(expected_path)} "
        rf"data_dir_created={str(created).lower()}"
    )
    assert re.fullmatch(expected, start[0]), start
    assert data_dir.is_dir(), data_dir

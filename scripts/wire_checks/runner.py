import json
import os
import select
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BINARY = ROOT / "target/debug/kvslated"


def frame(*parts):
    args = [p if isinstance(p, bytes) else str(p).encode() for p in parts]
    return b"*%d\r\n" % len(args) + b"".join(
        b"$%d\r\n%s\r\n" % (len(p), p) for p in args
    )


class Client:
    def __init__(self, address, tls=None, server_hostname="localhost"):
        self.sock = socket.create_connection(address, timeout=5)
        if tls is not None:
            try:
                self.sock = tls.wrap_socket(self.sock, server_hostname=server_hostname)
            except Exception:
                self.sock.close()
                raise
        self.reader = self.sock.makefile("rb")

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.reader.close()
        self.sock.close()

    def reply(self):
        line = self.reader.readline()
        assert line.endswith(b"\r\n"), line
        tag, body = line[:1], line[1:-2]
        if tag in (b"$", b"="):
            length = int(body)
            if length < 0:
                return tag, None
            data = self.reader.read(length)
            assert len(data) == length and self.reader.read(2) == b"\r\n"
            return tag, data
        if tag == b"_":
            assert body == b""
            return tag, None
        if tag == b"%":
            return tag, [(self.reply(), self.reply()) for _ in range(int(body))]
        if tag in (b"*", b"~", b">"):
            count = int(body)
            return tag, None if count < 0 else [self.reply() for _ in range(count)]
        if tag == b"#":
            assert body in (b"t", b"f"), line
            return tag, body == b"t"
        if tag == b"(":
            return tag, body
        if tag == b",":
            return tag, float(body)
        if tag == b":":
            return tag, int(body)
        assert tag in (b"+", b"-"), line
        return tag, body

    def command(self, *args):
        self.sock.sendall(frame(*args))
        return self.reply()


def fixture_env(data, settings, child_env=None):
    inherited = os.environ if child_env is None else child_env
    environment = {key: value for key, value in inherited.items() if not key.startswith("KVSLATE_")}
    if capture := inherited.get("KVSLATE_PARITY_CAPTURE"):
        environment["KVSLATE_CHANGE_CAPTURE"] = capture
    return {**environment, "KVSLATE_LISTEN": "127.0.0.1:0", "KVSLATE_DATA_DIR": str(data), **settings}


def admin(data, settings, *args, binary=DEFAULT_BINARY):
    return subprocess.check_output(
        [binary, *args], env=fixture_env(data, settings), timeout=120, text=True,
    ).strip()


@contextmanager
def daemon(data, *, binary=DEFAULT_BINARY, stderr=None, child_env=None, **settings):
    with subprocess.Popen(
        [binary],
        env=fixture_env(data, settings, child_env),
        stdout=subprocess.PIPE,
        stderr=stderr,
    ) as proc:
        try:
            assert select.select([proc.stdout], [], [], 20)[0], "readiness deadline"
            ready = proc.stdout.readline()
            assert ready.startswith(b"READY 127.0.0.1:"), ready
            yield proc, ("127.0.0.1", int(ready.rsplit(b":", 1)[1]))
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    status = proc.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
                assert status == 0, status


def published_container_address(container, port):
    endpoint = subprocess.check_output(["docker", "port", container, f"{port}/tcp"], text=True)
    host = os.environ.get("KVSLATE_FIXTURE_DOCKER_HOST", "127.0.0.1")
    return socket.gethostbyname(host), int(endpoint.strip().rsplit(":", 1)[1])


@contextmanager
def reference(server="redis"):
    port, command = {
        "redis": (6379, ["redis-server", "--save", "", "--appendonly", "no"]),
        "kvrocks": (6666, []),
    }[server]
    image = (ROOT / "scripts" / f"{server}-image").read_text().strip()
    container = subprocess.check_output([
        "docker", "run", "-d", "--rm", "-p", f"127.0.0.1::{port}",
        image, *command,
    ], text=True).strip()
    try:
        address = published_container_address(container, port)
        for _ in range(100):
            try:
                with Client(address) as client:
                    assert client.command("PING") == (b"+", b"PONG")
                break
            except (OSError, AssertionError):
                time.sleep(0.05)
        else:
            raise AssertionError(f"{server} did not respond")
        yield address
    finally:
        subprocess.run(["docker", "stop", container], stdout=subprocess.DEVNULL, check=True)


def compare(actual, expected, vectors):
    """Compare typed RESP replies, with explicit normalization on individual cases."""
    for vector in vectors:
        args = list(vector)
        rule = args.pop() if isinstance(args[-1], dict) else {}
        want = expected.command(*args)
        result = actual.command(*args)
        if "window" in rule:
            start, end = rule["window"]
            assert all(tag == b":" and start <= value <= end for tag, value in (result, want)), (args, result, want)
        elif rule.get("unordered_pairs"):
            assert result[0] == want[0] == b"*", (args, result, want)
            assert sorted(zip(result[1][::2], result[1][1::2])) == sorted(zip(want[1][::2], want[1][1::2])), (args, result, want)
        elif tag := rule.get("unordered"):
            assert result[0] == want[0] == tag and sorted(result[1]) == sorted(want[1]), (args, result, want)
        elif prefix := rule.get("error_prefix"):
            assert want[0] == result[0] == b"-" and result[1] == prefix and want[1].startswith(prefix), (args, result, want)
        else:
            assert result == want, (args, result, want)


def transcript(name, address):
    vectors = json.loads((ROOT / "tests/fixtures" / f"{name}.json").read_text())
    for args in vectors:
        if args[-1] == "invalid":
            # The unsupported-option diagnostic omits the raw argument.
            args.append({"error_prefix": b"ERR Unsupported option"})
    with reference() as ref, Client(address) as actual, Client(ref) as expected:
        compare(actual, expected, vectors)
    print(f"{name}: {len(vectors)} Redis 7.2.17 differential cases passed")


def compare_references(name, vectors):
    """Run the same cases on fresh Kvslate and each pinned reference."""
    for server, version in (("redis", "7.2.17"), ("kvrocks", "2.17.0")):
        with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address), reference(server) as ref:
            with Client(address) as actual, Client(ref) as expected:
                compare(actual, expected, vectors)
        print(f"{name}: {len(vectors)} {server} {version} differential cases passed")

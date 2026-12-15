#!/usr/bin/env python3
"""Exercise the daemon's authenticated TLS listener and graceful withdrawal."""

import contextlib
from pathlib import Path
import os
import socket
import ssl
import subprocess
import tempfile
import time

from check import Client, daemon
from tls_fixture import fixture


def main():
    password = "fixture-only-password"
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        tls, trust, ca = fixture(root)
        tls["KVSLATE_PASSWORD"] = password
        with daemon(root / "db", **tls) as (writer, address):
            for context, name in [(ssl.create_default_context(), "localhost"), (trust, "invalid.example")]:
                try:
                    with Client(address, context, name):
                        raise AssertionError("untrusted TLS connection succeeded")
                except ssl.SSLCertVerificationError:
                    pass
            with socket.create_connection(address, timeout=5) as plaintext:
                plaintext.sendall(b"*1\r\n$4\r\nPING\r\n")
                with contextlib.suppress(ConnectionResetError):
                    assert b"PONG" not in plaintext.recv(128)
            with Client(address, trust) as c:
                assert c.command("GET", "secret")[1].startswith(b"NOAUTH")
                assert c.command("AUTH", "wrong")[1].startswith(b"WRONGPASS")
                assert c.command("HELLO", 3, "AUTH", "default", password)[0] == b"%"
                assert c.command("SET", "secret", b"\x00\xff") == (b"+", b"OK")
            reply = subprocess.check_output(
                ["redis-cli", "--tls", "--cacert", ca, "-h", address[0], "-p", str(address[1]), "--raw", "GET", "secret"],
                env={**os.environ, "REDISCLI_AUTH": password},
            )
            assert reply == b"\x00\xff\n"
            with Client(address, trust) as c:
                assert c.command("AUTH", password) == (b"+", b"OK")
                writer.terminate()
                assert c.reader.read(1) == b""
                assert writer.wait(timeout=15) == 0
            try:
                with socket.create_connection(address, timeout=1):
                    raise AssertionError("withdrawn listener accepted a new client")
            except ConnectionRefusedError:
                pass
        started = time.monotonic()
        with daemon(root / "db", **tls) as (_, address), Client(address, trust) as c:
            assert c.command("AUTH", password) == (b"+", b"OK")
            assert c.command("GET", "secret") == (b"$", b"\x00\xff")
        print(f"TLS authentication, certificate checks, withdrawal and authenticated replay passed ({time.monotonic() - started:.3f}s for reopen and close)")


if __name__ == "__main__":
    main()

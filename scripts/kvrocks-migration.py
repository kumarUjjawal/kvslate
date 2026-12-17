#!/usr/bin/env python3
"""Seed and check the pinned standalone source, then rehearse a local migration."""

import argparse
import os
import random
import select
import socket
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

from check import Client, frame, published_container_address

ROOT = Path(__file__).resolve().parents[1]
PASSWORD = "local-migration-fixture"
LARGE_FIELDS = 640
LARGE_FIELD_BYTES = 4096


@contextmanager
def source():
    image = (ROOT / "scripts/kvrocks-image").read_text().strip()
    container = subprocess.check_output(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            f"kvslate-importer-{uuid4().hex}",
            "-p",
            "127.0.0.1::6666",
            image,
            "--requirepass",
            PASSWORD,
        ],
        text=True,
    ).strip()
    try:
        address = published_container_address(container, 6666)
        for _ in range(100):
            try:
                with Client(address) as client:
                    bootstrap(client)
                break
            except (OSError, AssertionError):
                time.sleep(0.05)
        else:
            raise RuntimeError("Kvrocks did not respond")
        yield address
    finally:
        subprocess.run(
            ["docker", "stop", container], stdout=subprocess.DEVNULL, check=True
        )


def bootstrap(client):
    assert client.command("AUTH", PASSWORD) == (b"+", b"OK")
    assert client.command("SELECT", 0) == (b"+", b"OK")
    assert client.command("PING") == (b"+", b"PONG")


def pipeline(client, commands):
    client.sock.sendall(b"".join(frame(*args) for args in commands))
    replies = [client.reply() for _ in commands]
    assert all(tag != b"-" for tag, _ in replies), replies[:5]
    return replies


class FixtureValue(NamedTuple):
    writes: tuple
    read: tuple
    expected: tuple


def stream_fixture(key):
    fields = (b"\0\xff", b"first", b"\0\xff", b"second")
    expected_fields = [(b"$", element) for element in fields]
    return FixtureValue(
        (
            ("XADD", key, "1-1", *fields),
            ("XADD", key, "2-0", "deleted", "tail"),
            ("XDEL", key, "2-0"),
            ("XSETID", key, "9-0", "ENTRIESADDED", 7, "MAXDELETEDID", "2-0"),
        ),
        ("XRANGE", key, "-", "+"),
        (b"*", [(b"*", [(b"$", b"1-1"), (b"*", expected_fields)])]),
    )


def empty_stream_fixture(key):
    return FixtureValue(
        (
            ("XGROUP", "CREATE", key, "temporary", "0-0", "MKSTREAM"),
            ("XGROUP", "DESTROY", key, "temporary"),
        ),
        ("TYPE", key),
        (b"+", b"stream"),
    )


def json_fixture(key):
    document = b'{"z":null,"a":[18446744073709551615,-9223372036854775808,1,1.0,"\\u0000",true]}'
    canonical = b'{"a":[18446744073709551615,-9223372036854775808,1,1.0,"\\u0000",true],"z":null}'
    return FixtureValue(
        (("JSON.SET", key, "$", document),), ("JSON.GET", key), (b"$", canonical)
    )


def sortedint_fixture(key):
    values = (*range(130), 2**63, 2**64 - 1)
    return FixtureValue(
        (("SIADD", key, *values),),
        ("SIRANGEBYVALUE", key, 0, 2**64 - 1),
        (b"*", [(b"$", str(value).encode()) for value in values]),
    )


def timeseries_fixture(key):
    samples = ((0, "-0.0"), (12, "1.2345678901234567"), (500, "5e-324"))
    return FixtureValue(
        (
            (
                "TS.CREATE",
                key,
                "RETENTION",
                1000,
                "CHUNK_SIZE",
                32,
                "ENCODING",
                "COMPRESSED",
                "DUPLICATE_POLICY",
                "LAST",
                "LABELS",
                b"label\xff",
                b"v\0",
            ),
            *(("TS.ADD", key, timestamp, value) for timestamp, value in samples),
        ),
        ("TS.RANGE", key, "-", "+"),
        (b"*", [(b"*", [(b":", at), (b",", float(value))]) for at, value in samples]),
    )


MIXED_RECORDS = {
    2: stream_fixture,
    3: empty_stream_fixture,
    4: json_fixture,
    6: sortedint_fixture,
    8: timeseries_fixture,
}


def records(count, seed, deadline, mixed=False):
    rng = random.Random(seed)
    for i in range(count):
        key = b"pilot:\0\xff" + i.to_bytes(4, "big") + b"\r\n"
        expiry = deadline + (i // 2) % 1000 if i % 2 == 0 else -1
        if mixed and i in MIXED_RECORDS:
            yield key, MIXED_RECORDS[i](key), expiry
        elif i % 5 == 0:
            fields = {b"": b"", b"\0\xff\r\n": rng.randbytes(32)}
            if i == 0:
                fields.update(
                    (j.to_bytes(2, "big"), rng.randbytes(LARGE_FIELD_BYTES))
                    for j in range(LARGE_FIELDS)
                )
            yield key, fields, expiry
        else:
            value = str(i).encode() if i % 5 == 1 else rng.randbytes(i % 512)
            yield key, value, expiry


def seed_source(client, count, seed, deadline, mixed=False):
    commands = []
    for key, value, expiry in records(count, seed, deadline, mixed):
        if isinstance(value, FixtureValue):
            commands.extend(value.writes)
            if expiry != -1:
                commands.append(("PEXPIREAT", key, expiry))
        elif isinstance(value, dict):
            items = list(value.items())
            for offset in range(0, len(items), 32):
                args = [part for pair in items[offset : offset + 32] for part in pair]
                commands.append(("HSET", key, *args, *items[offset]))
            if expiry != -1:
                commands.append(("PEXPIREAT", key, expiry))
        else:
            args = () if expiry == -1 else ("PXAT", expiry)
            commands.append(("SET", key, value, *args))
        if len(commands) >= 128:
            pipeline(client, commands)
            commands.clear()
    if commands:
        pipeline(client, commands)


def walk(client, command, *scope, count=64):
    cursor = b"0"
    pages = 0
    wide = False
    items = []
    while True:
        tag, reply = client.command(command, *scope, cursor, "COUNT", count)
        assert (
            tag == b"*"
            and len(reply) == 2
            and reply[0][0] == b"$"
            and reply[1][0] == b"*"
        ), reply
        cursor = reply[0][1]
        wide |= int(cursor) > 2**53
        assert all(tag == b"$" and value is not None for tag, value in reply[1][1])
        items.extend(value for _, value in reply[1][1])
        pages += 1
        if cursor == b"0":
            return items, pages, wide


def check_source(client, count, seed, deadline, mixed=False):
    keys, scan_pages, wide_scan = walk(client, "SCAN")
    expected = set()
    queries = []
    checks = []
    for key, value, expiry in records(count, seed, deadline, mixed):
        expected.add(key)
        queries.append(("PEXPIRETIME", key))
        checks.append((b":", expiry))
        if isinstance(value, FixtureValue):
            queries.append(value.read)
            checks.append(value.expected)
        elif isinstance(value, dict):
            if len(value) > 2:
                items, hash_pages, wide_hash = walk(client, "HSCAN", key, count=17)
                assert dict(zip(items[::2], items[1::2])) == value
                assert hash_pages > 1
            else:
                queries.append(("HMGET", key, *value))
                checks.append((b"*", [(b"$", val) for val in value.values()]))
        else:
            queries.append(("GET", key))
            checks.append((b"$", value))
        if len(queries) >= 128:
            assert pipeline(client, queries) == checks
            queries.clear()
            checks.clear()
    if queries:
        assert pipeline(client, queries) == checks
    assert set(keys) == expected, (len(set(keys)), len(expected))
    assert client.command("PEXPIRETIME", "absent") == (b":", -2)
    assert client.command("EXPIRE", "absent", 5, "NX")[0] == b"-"
    print(
        f"source keys={count} exact_binary_and_deadlines=ok scan_pages={scan_pages} "
        f"hscan_pages={hash_pages} wide_scan_cursor={wide_scan} wide_hash_cursor={wide_hash}",
        flush=True,
    )


def run_cli(
    binary, mode, *addresses, expect=None, workers=1, credentials=None, secrets=()
):
    started = time.monotonic()
    command = [binary, mode, *(f"{host}:{port}" for host, port in addresses)]
    if mode == "copy" and workers != 1:
        command.extend(["--workers", str(workers)])
    result = subprocess.run(
        command,
        env={
            **{
                k: v
                for k, v in os.environ.items()
                if not k.startswith("KVSLATE_MIGRATE_")
            },
            "KVSLATE_MIGRATE_SOURCE_PASSWORD": PASSWORD,
            "KVSLATE_MIGRATE_TARGET_PASSWORD": PASSWORD,
            **(credentials or {}),
        },
        capture_output=True,
        text=True,
        timeout=3600,
        check=False,
    )
    assert all(
        secret not in result.stdout and secret not in result.stderr
        for secret in secrets
    ), "migration output contained a namespace credential"
    print(
        f"{mode} elapsed_s={time.monotonic() - started:.3f} status={result.returncode}",
        flush=True,
    )
    print(result.stdout, end="", flush=True)
    if expect is None:
        assert result.returncode == 0, result.stderr
    else:
        assert result.returncode != 0 and expect in (result.stdout + result.stderr), (
            result
        )
    return result.stdout


@contextmanager
def target(binary, directory, cache_mib=0, flush_ms=1, operator=None):
    settings = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("KVSLATE_")
    }
    if operator:
        settings["KVSLATE_OPERATOR_PASSWORD"] = operator
    started = time.monotonic()
    with subprocess.Popen(
        [binary],
        env={
            **settings,
            "KVSLATE_LISTEN": "127.0.0.1:0",
            "KVSLATE_DATA_DIR": str(directory),
            "KVSLATE_PASSWORD": PASSWORD,
            "KVSLATE_FLUSH_MS": str(flush_ms),
            "KVSLATE_CACHE_MIB": str(cache_mib),
        },
        stdout=subprocess.PIPE,
    ) as process:
        try:
            assert select.select([process.stdout], [], [], 60)[0], (
                "daemon readiness deadline"
            )
            ready = process.stdout.readline()
            assert ready.startswith(b"READY 127.0.0.1:"), ready
            address = ("127.0.0.1", int(ready.rsplit(b":", 1)[1]))
            print(f"target_ready_s={time.monotonic() - started:.3f}", flush=True)
            yield process, address
        finally:
            if process.poll() is None:
                process.terminate()
                assert process.wait(timeout=25) == 0


def encode(reply):
    tag, value = reply
    if tag == b"*":
        return b"*%d\r\n" % len(value) + b"".join(map(encode, value))
    if tag == b"$":
        return b"$-1\r\n" if value is None else b"$%d\r\n%s\r\n" % (len(value), value)
    if tag == b":":
        return b":%d\r\n" % value
    return tag + value + b"\r\n"


@contextmanager
def proxy(endpoint, rewrite, connections=1):
    """Relay RESP connections with a hook after each backend acknowledgement."""
    errors = []
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(connections)
        listener.settimeout(10)

        def serve():
            try:
                conn, _ = listener.accept()
                with conn, Client(endpoint) as upstream:
                    downstream = Client.__new__(Client)
                    downstream.sock = conn
                    with conn.makefile("rb") as downstream.reader:
                        while downstream.reader.peek(1):
                            tag, parts = downstream.reply()
                            assert tag == b"*" and all(tag == b"$" for tag, _ in parts)
                            args = [part for _, part in parts]
                            reply = rewrite(args, upstream.command(*args))
                            if reply is None:
                                return
                            conn.sendall(encode(reply))
            except (BrokenPipeError, ConnectionResetError) as error:
                if connections == 1:
                    errors.append(error)
            except (AssertionError, OSError, ValueError) as error:
                errors.append(error)

        workers = [
            threading.Thread(target=serve, daemon=True) for _ in range(connections)
        ]
        for worker in workers:
            worker.start()
        try:
            yield listener.getsockname()
        finally:
            for worker in workers:
                worker.join(timeout=15)
                assert not worker.is_alive(), "proxy did not exit"
            if errors:
                raise errors[0]


def failure_rehearsal(importer, daemon, directory):
    with (
        source() as address,
        Client(address) as c,
        target(daemon, directory / "failed") as (_, staging),
    ):
        bootstrap(c)
        seed_source(c, 145, 17, time.time_ns() // 1_000_000 + 600_000)
        assert c.command("SET", "oversize", b"x" * (1024 * 1024)) == (b"+", b"OK")
        assert c.command(
            "JSON.SET", "oversize-json", "$", b'"' + b"x" * (1024 * 1024) + b'"'
        ) == (b"+", b"OK")
        assert c.command("HSET", "oversize-hash", "field", b"x" * (1024 * 1024)) == (
            b":",
            1,
        )
        assert c.command("XADD", "unsupported", "1-0", "field", "value") == (
            b"$",
            b"1-0",
        )
        assert c.command("XGROUP", "CREATE", "unsupported", "group", "0-0") == (
            b"+",
            b"OK",
        )
        assert (
            c.command(
                "XREADGROUP",
                "GROUP",
                "group",
                "consumer",
                "STREAMS",
                "unsupported",
                ">",
            )[0]
            == b"*"
        )
        large_key = b"k" * (1024 * 1024 - 48)
        assert len(frame("HSET", large_key, "field", "v")) <= 1024 * 1024
        assert (
            len(frame("HSCAN", large_key, 18446744073709551615, "COUNT", 16))
            > 1024 * 1024
        )
        assert c.command("HSET", large_key, "field", "v") == (b":", 1)
        report = run_cli(
            importer, "copy", address, staging, expect="outside the migration contract"
        )
        assert all(
            text in report
            for text in (
                "oversize_strings: 1",
                "oversize_hashes: 2",
                "oversize_collections: 1",
                '"stream": 1',
            )
        )
        with Client(staging) as dest:
            bootstrap(dest)
            assert walk(dest, "SCAN")[0] == []
        assert c.command(
            "DEL",
            "oversize",
            "oversize-hash",
            "oversize-json",
            "unsupported",
            large_key,
        ) == (b":", 5)

        code = '#!lua name=importer_library\nredis.register_function("imported_fn",function() return 1 end)'
        assert c.command("FUNCTION", "LOAD", code)[0] in (b"+", b"$")
        run_cli(
            importer,
            "copy",
            address,
            staging,
            expect='function libraries are not copied: b"importer_library"',
        )
        with Client(staging) as dest:
            bootstrap(dest)
            assert walk(dest, "SCAN")[0] == []
        assert c.command("FUNCTION", "DELETE", "importer_library") == (b"+", b"OK")

        assert c.command("TS.CREATE", "hidden-samples", "RETENTION", 10) == (
            b"+",
            b"OK",
        )
        assert c.command("TS.ADD", "hidden-samples", 1, 1) == (b":", 1)
        assert c.command("TS.ADD", "hidden-samples", 20, 2) == (b":", 20)
        run_cli(importer, "copy", address, staging, expect="retention can hide samples")
        with Client(staging) as dest:
            bootstrap(dest)
            assert walk(dest, "SCAN")[0] == []
        assert c.command("TS.ALTER", "hidden-samples", "RETENTION", 100) == (
            b"+",
            b"OK",
        )
        assert c.command("TS.RANGE", "hidden-samples", 1, 1) == (
            b"*",
            [(b"*", [(b":", 1), (b",", 1.0)])],
        )
        assert c.command("DEL", "hidden-samples") == (b":", 1)

        def truncate_page(args, reply):
            if args[0] == b"HSCAN" and reply[0] == b"*" and reply[1][1][1]:
                reply[1][1][1].pop()
            return reply

        with proxy(address, truncate_page) as incomplete:
            run_cli(
                importer, "copy", incomplete, staging, expect="odd field/value list"
            )
        with Client(staging) as dest:
            bootstrap(dest)
            assert walk(dest, "SCAN")[0] == []

        written = []

        def lose_first_write(args, reply):
            if args[0] in (b"SET", b"HSET"):
                assert reply[0] in (b"+", b":"), reply
                written.append(args[1])
                return None
            return reply

        with proxy(staging, lose_first_write) as interrupted:
            run_cli(importer, "copy", address, interrupted, expect="fresh prefix")
        with Client(staging) as dest:
            bootstrap(dest)
            assert len(written) == 1 and dest.command("EXISTS", written[0]) == (b":", 1)
        run_cli(importer, "copy", address, staging, expect="not empty")

        repeated = {}
        withheld = {}
        duplicates = set()
        empty_pages = []

        def repeat_entries(args, reply):
            if args[0] not in (b"SCAN", b"HSCAN") or reply[0] != b"*":
                return reply
            scope = tuple(args[:2]) if args[0] == b"HSCAN" else tuple(args[:1])
            page = reply[1][1][1]
            width = 2 if args[0] == b"HSCAN" else 1
            if args[0] == b"HSCAN" and args[2] == b"0" and reply[1][0][1] != b"0":
                withheld[scope] = page[:]
                page.clear()
                empty_pages.append(scope)
                return reply
            if scope in withheld:
                page.extend(withheld.pop(scope))
            if page:
                if scope in repeated:
                    page.extend(repeated[scope])
                    duplicates.add(args[0])
                repeated[scope] = page[:width]
                page.extend(page[:width])
            return reply

        with target(daemon, directory / "retry") as (_, fresh):
            with proxy(address, repeat_entries) as duplicate_source:
                run_cli(importer, "copy", duplicate_source, fresh)
            assert duplicates == {b"SCAN", b"HSCAN"}
            assert empty_pages
            summary = run_cli(importer, "verify", address, fresh)
            assert "matched: 145" in summary
            with Client(fresh) as dest:
                bootstrap(dest)
                assert dest.command(
                    "DEL", b"pilot:\0\xff" + (1).to_bytes(4, "big") + b"\r\n"
                ) == (b":", 1)
                assert dest.command(
                    "SET", b"pilot:\0\xff" + (3).to_bytes(4, "big") + b"\r\n", b"wrong"
                ) == (b"+", b"OK")
                assert dest.command("SET", "unexpected", "x") == (b"+", b"OK")
                expiry_key = b"pilot:\0\xff" + (2).to_bytes(4, "big") + b"\r\n"
                tag, deadline = dest.command("PEXPIRETIME", expiry_key)
                assert tag == b":" and deadline > 0
                assert dest.command("PEXPIREAT", expiry_key, deadline + 1) == (b":", 1)
            summary = run_cli(
                importer, "verify", address, fresh, expect="inventories differ"
            )
            assert "missing: 1, unexpected: 1, mismatched: 2" in summary
    print(
        "oversize and unsupported records, incomplete and empty pages, duplicates, lost replies, fresh retry, and verifier differences passed",
        flush=True,
    )


def source_change_and_kill(importer, daemon, directory):
    with source() as address, Client(address) as c:
        bootstrap(c)
        keys = [f"drift:{i}" for i in range(40)]
        pipeline(c, [("SET", key, "before") for key in keys])
        changed = []

        def mutate_after_preflight(args, reply):
            if args[:2] == [b"SCAN", b"0"] and not changed:
                changed.append(False)
            elif args[:2] == [b"SCAN", b"0"] and changed == [False]:
                with Client(address) as mutator:
                    bootstrap(mutator)
                    pipeline(mutator, [("SET", key, "after") for key in keys])
                changed[0] = True
            return reply

        with target(daemon, directory / "drift") as (_, staging):
            with proxy(address, mutate_after_preflight) as changing:
                run_cli(
                    importer,
                    "copy",
                    changing,
                    staging,
                    expect="source changed after preflight",
                )
            assert changed == [True]
            with Client(staging) as dest:
                bootstrap(dest)
                assert walk(dest, "SCAN")[0] == []

        durable = []

        def kill_on_write(args, reply):
            if args[0] == b"SET":
                assert reply == (b"+", b"OK")
                durable.append(args[1])
                process.kill()
                assert process.wait(timeout=20) == -9
                return None
            return reply

        crashed = directory / "interrupted-copy"
        with (
            target(daemon, crashed) as (process, staging),
            proxy(staging, kill_on_write) as interrupted,
        ):
            run_cli(importer, "copy", address, interrupted, expect="fresh prefix")
        assert len(durable) == 1
        with target(daemon, crashed) as (_, reopened), Client(reopened) as dest:
            bootstrap(dest)
            assert dest.command("GET", durable[0]) == (b"$", b"after")
            run_cli(importer, "verify", address, reopened, expect="inventories differ")
            run_cli(importer, "copy", address, reopened, expect="not empty")

        with target(daemon, directory / "clean-retry") as (_, fresh):
            run_cli(importer, "copy", address, fresh, workers=2)
            assert "matched: 40," in run_cli(importer, "verify", address, fresh)
    print(
        "source drift and SIGKILL during copy detected, acknowledged record recovered, and fresh retry verified",
        flush=True,
    )


def namespace_rehearsal(importer, daemon, directory):
    operator = uuid4().hex
    credentials = {"KVSLATE_MIGRATE_TARGET_OPERATOR_PASSWORD": operator}
    tenants = (("one", uuid4().hex), ("two", uuid4().hex))
    secrets = (operator, *(token for _, token in tenants))
    key = b"shared\0\xff"
    destination = directory / "namespaces"
    with source() as address, Client(address) as c:
        bootstrap(c)
        assert c.command("SET", key, b"default") == (b"+", b"OK")
        for name, token in tenants:
            assert c.command("NAMESPACE", "ADD", name, token) == (b"+", b"OK")
            with Client(address) as tenant:
                assert tenant.command("AUTH", token) == (b"+", b"OK")
                assert tenant.command("SET", key, name) == (b"+", b"OK")

        def reflect_token(args, reply):
            if args[:2] == [b"NAMESPACE", b"ADD"]:
                return (b"-", b"ERR fixture echo " + args[-1])
            return reply

        with (
            target(daemon, directory / "namespace-error", operator=operator) as (
                _,
                staging,
            ),
            proxy(staging, reflect_token, connections=2) as failed,
        ):
            run_cli(
                importer,
                "copy",
                address,
                failed,
                credentials=credentials,
                secrets=secrets,
                expect="destination refused to create a namespace",
            )
            with Client(staging) as dest:
                bootstrap(dest)
                assert dest.command("EXISTS", key) == (b":", 0)

        with target(daemon, destination, operator=operator) as (process, staging):
            run_cli(
                importer,
                "copy",
                address,
                staging,
                secrets=secrets,
                expect="to read and create destination namespaces",
            )
            with Client(staging) as empty:
                bootstrap(empty)
                assert empty.command("EXISTS", key) == (b":", 0)
            run_cli(
                importer,
                "copy",
                address,
                staging,
                credentials=credentials,
                secrets=secrets,
                workers=2,
            )
            result = run_cli(
                importer,
                "verify",
                address,
                staging,
                credentials=credentials,
                secrets=secrets,
            )
            assert result.count("matched: 1,") == 3
            process.kill()
            assert process.wait(timeout=20) == -9
        with target(daemon, destination, operator=operator) as (_, reopened):
            result = run_cli(
                importer,
                "verify",
                address,
                reopened,
                credentials=credentials,
                secrets=secrets,
            )
            assert result.count("matched: 1,") == 3
            for name, token in tenants:
                with Client(reopened) as copied:
                    assert copied.command("AUTH", token) == (b"+", b"OK")
                    assert copied.command("NAMESPACE", "CURRENT") == (
                        b"$",
                        name.encode(),
                    )
                    assert copied.command("GET", key) == (b"$", name.encode())
    print(
        "default and two named namespaces matched after SIGKILL with credentials kept out of output",
        flush=True,
    )


def short_rehearsal(importer, daemon, directory):
    with (
        source() as address,
        Client(address) as c,
        target(daemon, directory / "short") as (_, staging),
    ):
        bootstrap(c)
        deadline = time.time_ns() // 1_000_000 + 5000
        assert c.command("SET", "short-string", b"\0\xff", "PXAT", deadline) == (
            b"+",
            b"OK",
        )
        assert c.command("HSET", "short-hash", b"\0", b"\xff") == (b":", 1)
        assert c.command("PEXPIREAT", "short-hash", deadline) == (b":", 1)
        assert c.command("SADD", "short-set", b"\xff", b"\0") == (b":", 2)
        assert c.command("RPUSH", "short-list", b"\xff", b"\0", b"\xff") == (b":", 3)
        assert c.command("PEXPIREAT", "short-set", deadline) == (b":", 1)
        assert c.command("PEXPIREAT", "short-list", deadline) == (b":", 1)
        assert c.command("SET", "persistent", "") == (b"+", b"OK")
        values = [i.to_bytes(2, "big") for i in range(1100)]
        values += [values[0], values[-1]]
        assert c.command("SADD", "batched-set", *values) == (b":", 1100)
        assert c.command("RPUSH", "batched-list", *values) == (b":", len(values))
        run_cli(importer, "copy", address, staging)
        with Client(staging) as dest:
            bootstrap(dest)
            for key in ("short-string", "short-hash", "short-set", "short-list"):
                assert dest.command("PEXPIRETIME", key) == (b":", deadline)
            run_cli(importer, "verify", address, staging)
            time.sleep(max(0, (deadline - time.time_ns() // 1_000_000) / 1000))
            # The source runs in Docker and can observe the deadline after the host.
            expires_by = time.monotonic() + 1
            while True:
                pending = [
                    (
                        key,
                        dest.command("PEXPIRETIME", key),
                        c.command("PEXPIRETIME", key),
                    )
                    for key in ("short-string", "short-hash", "short-set", "short-list")
                ]
                if all(
                    dest_ttl == source_ttl == (b":", -2)
                    for _, dest_ttl, source_ttl in pending
                ):
                    break
                assert time.monotonic() < expires_by, pending
                time.sleep(0.02)
            assert dest.command("PEXPIRETIME", "persistent") == (b":", -1)
            assert dest.command("LRANGE", "batched-list", 0, -1) == (
                b"*",
                [(b"$", value) for value in values],
            )
        assert "matched: 3" in run_cli(importer, "verify", address, staging)
    print(
        "batched sets and lists matched, and short records retained deadlines and expired on both endpoints",
        flush=True,
    )


def parallel_failure_rehearsal(importer, daemon, directory, workers):
    count, seed = 145, 17
    deadline = time.time_ns() // 1_000_000 + 300_000
    key, fields, _ = next(records(count, seed, deadline))
    collections = [(b"parallel\x00set", b"SADD"), (b"parallel\xfflist", b"RPUSH")]
    with source() as address, Client(address) as c:
        bootstrap(c)
        seed_source(c, count, seed, deadline)
        values = [i.to_bytes(2, "big") + b"\r\n\xff" for i in range(1100)]
        for collection, command in collections:
            for offset in range(0, len(values), 275):
                tag, count_or_length = c.command(
                    command, collection, *values[offset : offset + 275]
                )
                assert tag == b":"
                assert count_or_length == (275 if command == b"SADD" else offset + 275)
            assert c.command("PEXPIREAT", collection, deadline) == (b":", 1)

        def lose_partial_hash(command, reply):
            if command[:2] == [b"HSET", key]:
                assert reply[0] == b":" and 0 < reply[1] < len(fields)
                return None
            return reply

        with target(daemon, directory / "parallel-failed") as (_, staging):
            with proxy(staging, lose_partial_hash, workers) as interrupted:
                run_cli(
                    importer,
                    "copy",
                    address,
                    interrupted,
                    workers=workers,
                    expect="fresh prefix",
                )
            with Client(staging) as dest:
                bootstrap(dest)
                tag, length = dest.command("HLEN", key)
                assert tag == b":" and 0 < length < len(fields)
                assert dest.command("PEXPIRETIME", key) == (b":", -1)
            run_cli(
                importer, "copy", address, staging, workers=workers, expect="not empty"
            )

        observed = []

        def track_writes(command, reply):
            if command[0] in (b"SET", b"HSET", b"SADD", b"RPUSH", b"PEXPIREAT"):
                observed.append((threading.get_ident(), command[0], command[1]))
            return reply

        retry = directory / "parallel-retry"
        expected = f"matched: {count + len(collections)}, expired: 0, missing: 0, unexpected: 0, mismatched: 0"
        with target(daemon, retry) as (process, fresh):
            with proxy(fresh, track_writes, workers) as endpoint:
                run_cli(importer, "copy", address, endpoint, workers=workers)
            assert len({worker for worker, _, _ in observed}) == workers
            for collection, command in [(key, b"HSET"), *collections]:
                writes = [
                    (worker, name)
                    for worker, name, key_arg in observed
                    if key_arg == collection
                ]
                assert len({worker for worker, _ in writes}) == 1
                assert len(writes) > 2
                assert [name for _, name in writes] == [command] * (len(writes) - 1) + [
                    b"PEXPIREAT"
                ]
            assert expected in run_cli(importer, "verify", address, fresh)
            process.kill()
            assert process.wait(timeout=20) == -9
        with target(daemon, retry) as (_, reopened):
            assert expected in run_cli(importer, "verify", address, reopened)
    print(
        "parallel lost reply, partial hash, collection order and expiry, worker affinity, and SIGKILL reopen passed",
        flush=True,
    )


def expiration_during_copy(importer, daemon, directory):
    with (
        source() as address,
        Client(address) as c,
        target(daemon, directory / "boundary") as (_, staging),
    ):
        bootstrap(c)
        key = b"boundary-hash"
        deadline = time.time_ns() // 1_000_000 + 3000
        assert c.command("HSET", key, b"\x00", b"\xff") == (b":", 1)
        assert c.command("PEXPIREAT", key, deadline) == (b":", 1)
        delayed = []

        def hold_hash_reply(args, reply):
            if args[0] == b"HSET":
                assert args[1] == key and reply == (b":", 1)
                assert time.time_ns() // 1_000_000 < deadline
                delayed.append(args[1])
                time.sleep(max(0, (deadline + 20 - time.time_ns() // 1_000_000) / 1000))
            return reply

        with proxy(staging, hold_hash_reply) as endpoint:
            run_cli(importer, "copy", address, endpoint)
        assert delayed == [key]
        with Client(staging) as dest:
            bootstrap(dest)
            assert (
                dest.command("PEXPIRETIME", key)
                == c.command("PEXPIRETIME", key)
                == (b":", -2)
            )
        assert (
            "matched: 0, expired: 0, missing: 0, unexpected: 0, mismatched: 0"
            in run_cli(importer, "verify", address, staging)
        )
    print(
        "hash expired after acknowledged HSET and before PEXPIREAT without leaving staging data",
        flush=True,
    )


def client_smoke(address, seed, deadline, count):
    expected = list(records(min(count, 2), seed, deadline))
    env = {
        **os.environ,
        "PILOT_HOST": address[0],
        "PILOT_PORT": str(address[1]),
        "PILOT_PASSWORD": PASSWORD,
        "PILOT_HASH_DEADLINE": str(expected[0][2]),
        "PILOT_HASH_VALUE": expected[0][1][b"\0\xff\r\n"].hex(),
    }
    if len(expected) == 2:
        env["PILOT_STRING_VALUE"] = expected[1][1].hex()
    else:
        env.pop("PILOT_STRING_VALUE", None)
    subprocess.run(
        [
            "uv",
            "run",
            "--no-project",
            "--with",
            "redis==6.4.0",
            "python",
            "-c",
            r"""
import os
import redis

with redis.Redis(host=os.environ["PILOT_HOST"], port=int(os.environ["PILOT_PORT"]),
                 password=os.environ["PILOT_PASSWORD"], protocol=2, db=0,
                 client_name="kvslate-migration-smoke") as client:
    key = b"pilot:\0\xff" + bytes(4) + b"\r\n"
    string = os.environ.get("PILOT_STRING_VALUE")
    with client.pipeline(transaction=False) as pipeline:
        pipeline.ping()
        pipeline.hget(key, b"\0\xff\r\n")
        pipeline.pexpiretime(key)
        results = [True, bytes.fromhex(os.environ["PILOT_HASH_VALUE"]),
                   int(os.environ["PILOT_HASH_DEADLINE"])]
        if string is not None:
            pipeline.get(b"pilot:\0\xff" + (1).to_bytes(4, "big") + b"\r\n")
            results.append(bytes.fromhex(string))
        assert pipeline.execute() == results
""",
        ],
        env=env,
        timeout=90,
        check=True,
    )
    print("redis-py 6.4.0 authenticated binary and expiry smoke passed", flush=True)


def timed_hash_rehearsal(importer, daemon, address, operator, deadline, workers):
    # The pinned source cannot set field deadlines. Reuse the recovered
    # 1,000-record fixture as a source that supports them.
    key = b"pilot:\0\xff" + bytes(4) + b"\r\n"
    field = b"\0\xff\r\n"
    credentials = {"KVSLATE_MIGRATE_SOURCE_OPERATOR_PASSWORD": operator}
    with Client(address) as c:
        bootstrap(c)
        assert c.command("HPEXPIREAT", key, deadline, "FIELDS", 1, field) == (
            b"*",
            [(b":", 1)],
        )
    with tempfile.TemporaryDirectory() as directory:
        with target(daemon, directory) as (process, staging):
            run_cli(
                importer,
                "copy",
                address,
                staging,
                credentials=credentials,
                workers=workers,
            )
            with Client(staging) as c:
                bootstrap(c)
                assert c.command("HPEXPIRETIME", key, "FIELDS", 1, field) == (
                    b"*",
                    [(b":", deadline)],
                )
                assert c.command(
                    "HPEXPIREAT", key, deadline + 1, "FIELDS", 1, field
                ) == (b"*", [(b":", 1)])
                mismatch = run_cli(
                    importer,
                    "verify",
                    address,
                    staging,
                    credentials=credentials,
                    expect="inventories differ",
                )
                assert (
                    "matched: 999, expired: 0, missing: 0, unexpected: 0, mismatched: 1"
                    in mismatch
                )
                assert c.command("HPEXPIREAT", key, deadline, "FIELDS", 1, field) == (
                    b"*",
                    [(b":", 1)],
                )
            assert "matched: 1000," in run_cli(
                importer, "verify", address, staging, credentials=credentials
            )
            process.kill()
            assert process.wait(timeout=20) == -9
        with target(daemon, directory) as (_, reopened):
            assert "matched: 1000," in run_cli(
                importer, "verify", address, reopened, credentials=credentials
            )
    print(
        "1,000 mixed records with a live hash field deadline matched before and after SIGKILL",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(prog="migration rehearsal", description=__doc__)
    parser.add_argument("--keys", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=20261214)
    parser.add_argument("--importer", type=Path, help="also run the Rust inspect pass")
    parser.add_argument(
        "--daemon", type=Path, help="also run fault checks, copy, and SIGKILL recovery"
    )
    parser.add_argument(
        "--faults-only", action="store_true", help="run fault and short-TTL checks only"
    )
    parser.add_argument(
        "--cache-mib", type=int, default=0, help="daemon read cache for the pilot"
    )
    parser.add_argument(
        "--flush-ms",
        type=int,
        default=1,
        help="WAL flush interval for the full rehearsal",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        choices=range(1, 9),
        help="target connections for copy",
    )
    args = parser.parse_args()
    if args.cache_mib < 0:
        parser.error("--cache-mib cannot be negative")
    if not 1 <= args.flush_ms <= 2000:
        parser.error("--flush-ms must be between 1 and 2000")
    if args.daemon and not args.importer:
        parser.error("--daemon requires --importer")
    if args.faults_only and not args.daemon:
        parser.error("--faults-only requires --daemon")
    if args.keys < 1:
        parser.error("--keys must be positive")
    if args.daemon:
        with tempfile.TemporaryDirectory() as directory:
            failure_rehearsal(
                args.importer.resolve(), args.daemon.resolve(), Path(directory)
            )
            short_rehearsal(
                args.importer.resolve(), args.daemon.resolve(), Path(directory)
            )
            namespace_rehearsal(
                args.importer.resolve(), args.daemon.resolve(), Path(directory)
            )
            source_change_and_kill(
                args.importer.resolve(), args.daemon.resolve(), Path(directory)
            )
            expiration_during_copy(
                args.importer.resolve(), args.daemon.resolve(), Path(directory)
            )
            if args.workers > 1:
                parallel_failure_rehearsal(
                    args.importer.resolve(),
                    args.daemon.resolve(),
                    Path(directory),
                    args.workers,
                )
    if args.faults_only:
        return
    with source() as address, Client(address) as client:
        bootstrap(client)
        deadline = time.time_ns() // 1_000_000 + 6 * 3_600_000
        seed_source(client, args.keys, args.seed, deadline, mixed=True)
        check_source(client, args.keys, args.seed, deadline, mixed=True)
        if args.daemon:
            client_smoke(address, args.seed, deadline, args.keys)
        if args.importer:
            run_cli(args.importer.resolve(), "inspect", address)
        if args.daemon:
            with tempfile.TemporaryDirectory() as directory:
                start = time.monotonic()
                with target(
                    args.daemon.resolve(), directory, args.cache_mib, args.flush_ms
                ) as (
                    process,
                    staging,
                ):
                    run_cli(
                        args.importer.resolve(),
                        "copy",
                        address,
                        staging,
                        workers=args.workers,
                    )
                    assert f"matched: {args.keys}," in run_cli(
                        args.importer.resolve(), "verify", address, staging
                    )
                    with Client(staging) as c:
                        bootstrap(c)
                        large, fields, _ = next(records(args.keys, args.seed, deadline, mixed=True))
                        tag, items = c.command("HGETALL", large)
                        assert tag == b"*" and len(items) == 2 * len(fields)
                        assert all(kind == b"$" for kind, _ in items)
                        values = [value for _, value in items]
                        assert dict(zip(values[::2], values[1::2], strict=True)) == fields
                    process.kill()
                    assert process.wait(timeout=20) == -9
                print("SIGKILL confirmed", flush=True)
                operator = uuid4().hex if args.keys == 1000 else None
                with target(
                    args.daemon.resolve(),
                    directory,
                    args.cache_mib,
                    args.flush_ms,
                    operator=operator,
                ) as (
                    _,
                    recovered,
                ):
                    assert f"matched: {args.keys}," in run_cli(
                        args.importer.resolve(), "verify", address, recovered
                    )
                    client_smoke(recovered, args.seed, deadline, args.keys)
                    if operator:
                        timed_hash_rehearsal(
                            args.importer.resolve(),
                            args.daemon.resolve(),
                            recovered,
                            operator,
                            deadline - 127,
                            args.workers,
                        )
                print(
                    f"quiesced_copy_verify_recovery_s={time.monotonic() - start:.3f}",
                    flush=True,
                )


if __name__ == "__main__":
    main()

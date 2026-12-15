"""Shared socket assertions for blocking command family fixtures."""

import select

from .runner import frame

OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
WRONG_TYPE = b"WRONGTYPE Operation against a key holding the wrong kind of value"


def parked(client, *commands):
    client.sock.sendall(b"".join(frame(*command) for command in commands))
    assert not select.select([client.sock], [], [], 0.075)[0], commands


def null(protocol, bulk=False):
    return (b"_" if protocol == 3 else b"$" if bulk else b"*", None)


def wrong_type(server):
    return b"-", (b"ERR Invalid argument: " if server == "kvrocks" else b"") + WRONG_TYPE

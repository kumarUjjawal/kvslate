import tempfile

from . import lists, scans, sets, zsets
from .runner import Client, compare, daemon, reference


def collections():
    families = (sets, lists, zsets)
    with tempfile.TemporaryDirectory() as data, reference() as ref:
        with daemon(data) as (writer, address), Client(address) as actual, Client(ref) as redis:
            for family in (sets, lists, scans, zsets):
                compare(actual, redis, family.VECTORS)
            scans.bounded(actual)
            lists.bounded(actual)
            for client in (actual, redis):
                assert client.command("HELLO", 3)[0] == b"%"
            for family in families:
                compare(actual, redis, family.RESP3)
            writer.kill()
            writer.wait()
        with daemon(data) as (_, address), Client(address) as client:
            for family in families:
                family.reopened(client)
    count = len(scans.VECTORS) + sum(len(family.VECTORS) + len(family.RESP3) for family in families)
    print(f"collections: {count} typed differential cases, work limits, and durable reopen passed")

"""Check real upgrade and rollback with a pre-consumer-group daemon."""

import argparse
import subprocess
import tempfile

from .runner import Client, daemon, fixture_env
from .streams import array, bulk
from .waiters import OK


def check_group_format(baseline):
    settings = {"KVSLATE_OPERATOR_PASSWORD": "format-test"}
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, binary=baseline, **settings) as (_, address), Client(address) as client:
            assert client.command("SET", "legacy", "retained") == OK
            assert client.command("XADD", "stream", "1-0", "f", "legacy") == bulk("1-0")
        with daemon(data, **settings) as (_, address), Client(address) as client:
            assert client.command("AUTH", "operator", "format-test") == OK
            assert client.command("SELECT", 2) == OK
            assert client.command("FLUSHDB") == OK
            assert client.command("SELECT", 0) == OK
            assert client.command("GET", "legacy") == bulk("retained")
            assert client.command("XGROUP", "CREATE", "absent", "g", 0)[0] == b"-"
        # A failed group command does not activate the group format.
        with daemon(data, binary=baseline, **settings) as (_, address), Client(address) as client:
            assert client.command("XLEN", "stream") == (b":", 1)
        with daemon(data, **settings) as (writer, address), Client(address) as client:
            assert client.command("XGROUP", "CREATE", "stream", "g", 0) == OK
            assert client.command("XREADGROUP", "GROUP", "g", "consumer", "STREAMS", "stream", ">")[0] == b"*"
            writer.kill()
            writer.wait()
        old = subprocess.run([baseline], env=fixture_env(data, settings), capture_output=True, timeout=20)
        assert old.returncode != 0 and b"format" in old.stderr.lower(), old.stderr
        with daemon(data, **settings) as (_, address), Client(address) as client:
            assert client.command("GET", "legacy") == bulk("retained")
            assert client.command("XPENDING", "stream", "g") == array(
                (b":", 1), bulk("1-0"), bulk("1-0"), array(array(bulk("consumer"), bulk("1")))
            )
    print("stream group format: old data upgraded, failed create preserved rollback, durable group rejected by old binary")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-binary", required=True)
    check_group_format(parser.parse_args().baseline_binary)

#!/usr/bin/env python3
"""Run the local wire compatibility checks."""

import argparse
from pathlib import Path

from wire_checks.formats import formats
# These helpers are also imported by the standalone local and migration checks.
from wire_checks.runner import (
    Client,
    DEFAULT_BINARY,
    ROOT,
    admin,
    daemon,
    fixture_env,
    frame,
    published_container_address,
)


def main():
    from wire_checks import cli, collections, connection, hashes, keys, scans, strings

    def check_strings():
        strings.strings()
        keys.expiry_reopen()
        connection.bootstrap()

    checks = {
        "cli": cli.cli,
        "skeleton": connection.skeleton,
        "strings": check_strings,
        "hashes": hashes.hashes,
        "resp3": connection.resp3,
        "scans": scans.scans,
        "transactions": connection.transactions,
        "collections": collections.collections,
    }
    parser = argparse.ArgumentParser()
    parser.add_argument("milestone", choices=[*checks, "formats"])
    parser.add_argument("--baseline-binary", type=Path)
    parser.add_argument("--binary", type=Path, help="current daemon executable for the format check")
    parser.add_argument("--s3", action="store_true", help="run the format check in a fresh child of an S3 scratch prefix")
    args = parser.parse_args()
    if args.milestone == "formats":
        if args.s3 and args.baseline_binary is None:
            parser.error("formats --s3 requires --baseline-binary")
        baseline = args.baseline_binary.resolve() if args.baseline_binary else None
        formats(baseline, (args.binary or DEFAULT_BINARY).resolve(), args.s3)
    else:
        if args.s3 or args.binary:
            parser.error("--s3 and --binary require the formats check")
        checks[args.milestone]()


if __name__ == "__main__":
    main()

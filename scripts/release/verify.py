#!/usr/bin/env python3
"""Check release inputs and select the source and tags."""

import argparse
import os
import re
import subprocess
import tomllib
from pathlib import Path

NUMBER = r"(?:0|[1-9][0-9]*)"
IDENTIFIER = rf"(?:{NUMBER}|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)"
VERSION = re.compile(
    rf"({NUMBER})\.({NUMBER})\.({NUMBER})(?:-({IDENTIFIER}(?:\.{IDENTIFIER})*))?"
)


def version_key(value):
    match = VERSION.fullmatch(value) if len(value) <= 128 else None
    if match is None:
        raise ValueError("Use a SemVer version without build metadata, up to 128 characters.")
    major, minor, patch, prerelease = match.groups()
    identifiers = tuple(
        (0, int(part)) if part.isdecimal() else (1, part)
        for part in prerelease.split(".")
    ) if prerelease else ()
    return (int(major), int(minor), int(patch), prerelease is None, identifiers)


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def changelog_at(revision, version):
    changelog = git("show", f"{revision}:CHANGELOG.md")
    sections = list(re.finditer(r"(?m)^## (.+)$", changelog))
    bodies = []
    for index, section in enumerate(sections):
        title = section[1]
        if title == version or title.startswith(f"{version} - "):
            end = sections[index + 1].start() if index + 1 < len(sections) else len(changelog)
            bodies.append(changelog[section.end():end].strip())
    if len(bodies) != 1 or not bodies[0]:
        raise ValueError(f"CHANGELOG.md must have one nonempty section for {version}.")
    return bodies[0]


def verify(args):
    version = os.environ["RELEASE_VERSION"]
    key = version_key(version)
    major, minor, patch, stable, _ = key
    minor_tag = f"{major}.{minor}"
    ref = os.environ["RELEASE_REF"]
    backfill = os.environ["RELEASE_BACKFILL"] == "true"
    if ref != "refs/heads/main" and (backfill or patch == 0 or ref != f"refs/heads/v{minor_tag}.x"):
        raise ValueError(
            f"Use main or the matching v{minor_tag}.x branch for a patch release. "
            "Use main for a backfill."
        )

    revision = git("rev-parse", "HEAD")
    tag = f"v{version}"
    tag_ref = f"refs/tags/{tag}"
    tag_exists = subprocess.run(["git", "show-ref", "--verify", "--quiet", tag_ref]).returncode == 0
    if backfill and not tag_exists:
        raise ValueError(f"Backfill requires the existing {tag} tag.")
    if tag_exists:
        tagged_revision = git("rev-parse", f"{tag_ref}^{{commit}}")
        if backfill:
            revision = tagged_revision
        elif tagged_revision != revision:
            raise ValueError(f"{tag} points to another commit. Use backfill to build the tagged source.")
        else:
            print(f"{tag} is already on the release commit. Continue the release.")

    package = tomllib.loads(git("show", f"{revision}:Cargo.toml"))["package"]
    if package["version"] != version:
        raise ValueError(f"Input {version} differs from Cargo.toml version {package['version']}.")
    notes = changelog_at(revision, version)
    args.notes.write_text(
        "> [!WARNING]\n> Make a backup before you upgrade. "
        "An older release cannot open a store after this release changes its format.\n\n"
        f"{notes}\n",
        encoding="utf-8",
    )

    higher_minor = False
    higher_stable = False
    for release_tag in args.published.read_text(encoding="utf-8").splitlines():
        candidate = release_tag.removeprefix("v")
        if candidate == release_tag or len(candidate) > 128 or not VERSION.fullmatch(candidate):
            continue
        other = version_key(candidate)
        higher_minor |= other[:2] == key[:2] and other > key
        higher_stable |= other[3] and other > key

    outputs = {
        "revision": revision,
        "tag": tag,
        "minor": "" if higher_minor else minor_tag,
        "prerelease": str(not stable).lower(),
        "latest": str(stable and not higher_stable).lower(),
    }
    with args.output.open("a", encoding="utf-8") as file:
        for name, value in outputs.items():
            print(f"{name}={value}", file=file)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check")
    check.add_argument("--published", type=Path, required=True)
    check.add_argument("--notes", type=Path, required=True)
    check.add_argument("--output", type=Path, required=True)
    compare = commands.add_parser("is-older")
    compare.add_argument("version")
    compare.add_argument("other")
    args = parser.parse_args()
    try:
        if args.command == "is-older":
            return 0 if version_key(args.version) < version_key(args.other) else 1
        verify(args)
    except (ValueError, subprocess.CalledProcessError) as error:
        parser.exit(2, f"{error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

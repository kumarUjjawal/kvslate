#!/usr/bin/env python3
"""Run one qualification command with temporary credentials from an AWS CLI profile."""

import argparse
import os

from aws_session import session_environment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error("specify the qualification command after the profile")

    try:
        env = session_environment(args.profile)
    except ValueError as error:
        parser.error(str(error))
    os.execvpe(args.command[0], args.command, env)


if __name__ == "__main__":
    main()

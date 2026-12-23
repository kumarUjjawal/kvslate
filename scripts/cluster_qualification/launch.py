#!/usr/bin/env python3
"""Resolve the launch ticket on a host that can run more than one shard."""

import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from uuid import UUID


def load(path):
    return json.loads(path.read_bytes())


def assignment(state, allowed, ticket):
    matches = []
    for shard, record in state["shards"].items():
        pending = record["pending"]
        if pending and pending["to"]["ticket"] == ticket:
            target = pending["to"]["target"]
            if target in allowed.get(shard, []):
                matches.append((shard, target))
    if len(matches) != 1:
        raise ValueError("ticket does not identify one local pending launch")
    return matches[0]


def exec_writer(root, binary, args, settings, log):
    (root / log).with_suffix(".pid").write_text(str(os.getpid()))
    fd = os.open(root / log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    os.dup2(fd, 1)
    os.dup2(fd, 2)
    os.close(fd)
    os.execve(binary, [str(binary), *args], settings)


def systemctl(root, args):
    # The supervisor invokes the usual systemctl interface. Use ordinary SSH
    # and scoped sudo on private hosts, even if their manager has no D-Bus bridge.
    common = ["--no-pager", "--no-ask-password", "--host"]
    if args[:3] != common or len(args) < 6 or args[3] not in load(root / "ssh-hosts.json"):
        raise ValueError("systemctl target is outside the deployment")
    host, command, unit = args[3], args[4:-1], args[-1]
    allowed = (["--no-block", "start"], ["--no-block", "stop"],
               ["show", "--property=LoadState,ActiveState,InvocationID,MainPID,Job"])
    if command not in allowed or not re.fullmatch(r"kvslated-failover@[a-f0-9-]{36}\.service", unit):
        raise ValueError("unexpected systemctl operation")
    remote = ["systemctl", "--no-pager", "--no-ask-password", *command, unit]
    if command[0] != "show":
        remote[:0] = ["sudo", "-n"]
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "--", host, shlex.join(remote)]
    os.execvp("ssh", ssh)


def main():
    if "QUAL_ROOT" in os.environ:
        settings = dict(os.environ)
        exec_writer(Path(settings["QUAL_ROOT"]), settings["QUAL_BINARY"], sys.argv[1:], settings,
                    f"{settings['QUAL_LOG']}-{sys.argv[-1]}.log")
    root = Path(__file__).resolve().parent
    if Path(sys.argv[0]).name == "systemctl":
        systemctl(root, sys.argv[1:])
    settings = dict(os.environ)
    if (root / "store-env.json").exists():
        settings.update(load(root / "store-env.json"))
    if sys.argv[1] == "provider-command":
        settings["KVSLATE_PASSWORD"] = (root / "password").read_text().strip()
        os.execve(sys.argv[2], sys.argv[2:], settings)
    mode, name = sys.argv[1:]
    binary = root / "kvslated"
    if mode == "data":
        settings.update(load(root / f"{name}.json"))
        exec_writer(root, binary, [], settings, f"{name}.log")
    if mode != "remote-writer":
        raise ValueError("unknown launcher mode")
    ticket = str(UUID(name))
    config = root / "failover.json"
    # Record even failed starts so cleanup can stop the exact template instance.
    (root / f"ticket-{ticket}.log").touch(mode=0o600)
    settings["AWS_REGION"] = load(config)["store"]["region"]
    state = subprocess.check_output([root / "kvslate-supervisor", "status", config],
                                    env=settings, timeout=15)
    shard, target = assignment(json.loads(state), load(root / "targets.json"), ticket)
    index = sorted(load(config)["cluster_shards"]["writers"]).index(shard)
    settings.update(load(root / "writer-settings.json")[index])
    (root / f"ticket-{ticket}.role").write_text(f"writer-{index}-{target}-{ticket}")
    settings.update(KVSLATE_FAILOVER_CONFIG=str(config), KVSLATE_FAILOVER_TARGET=str(target),
                    KVSLATE_FAILOVER_SHARD=shard, KVSLATE_PASSWORD=(root / "password").read_text().strip(),
                    KVSLATE_OPERATOR_PASSWORD=(root / "operator").read_text().strip())
    exec_writer(root, binary, ["managed-launch", ticket], settings, f"ticket-{ticket}.log")


if __name__ == "__main__":
    main()

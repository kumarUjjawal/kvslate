#!/usr/bin/env python3
"""Run cluster stages on RustFS or on private S3 hosts from one JSON file."""

import argparse
from contextlib import suppress
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import tempfile
import time
from uuid import uuid4

from cluster_qualification.deployment import Connections, authority_key, fault_actions, topology_ids, topology_seed
from cluster_qualification.stages import B_DATASETS, Faults, cluster, stage_b, stage_c, stage_d, stage_e
from cluster_qualification.traffic import History, Traffic


class Run:
    def __init__(self, args, config):
        self.args, self.config = args, config
        self.output = args.output.resolve()
        self.output.mkdir(parents=True, exist_ok=False, mode=0o700)
        self.scope = f"{config.get('prefix', 'qualification').rstrip('/')}/{args.command.lower()}-{uuid4().hex}"
        self.storage_interval = config.get("storage_interval_s", 1)
        if self.storage_interval <= 0:
            raise ValueError("storage_interval_s must be positive")
        self.report = {"stage": args.command, "passed": False, "stage_prefix": self.scope,
                       "started_unix_s": time.time(), "status": "running"}

    def save(self):
        partial = self.output / ".report.json.tmp"
        partial.write_text(json.dumps(self.report, indent=2) + "\n")
        partial.replace(self.output / "report.json")

    def logs(self, root, name):
        if not root.is_dir():
            return
        files = sorted(root.glob("*.log"))
        if files:
            output = self.output / f"{name}-logs"
            output.mkdir(exist_ok=True)
            for log in files:
                shutil.copyfile(log, output / log.name)


def start(run):
    control = run.args.socket.resolve()
    with cluster(run, "start") as dep, Faults(dep) as faults, socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(control))
        control.chmod(0o600)
        try:
            listener.listen()
            run.report.update(socket=str(control), topology=dep.views(), status="ready")
            run.save()
            while service_request(listener, dep, faults):
                pass
        finally:
            control.unlink(missing_ok=True)


def execute_fault(dep, faults, case, step):
    if case in ("D1", "D2"):
        faults.kill((0, 1) if case == "D2" else (0,), dep.active(), case)
    elif case in ("D3", "D4"):
        faults.partition(case)
    elif case == "D5":
        if step == 1:
            faults.stop_control()
        elif step == 2:
            faults.resume_control()
        else:
            faults.kill((1,), dep.active(), case)
    elif case == "D6":
        if not dep.state().get("slot_transfer"):
            raise ValueError("D6 requires a live slot transfer")
        faults.kill((step-1,), dep.active(), case)
    elif case == "restore":
        faults.restore_one()
    return faults.events


def service_request(listener, dep, faults):
    request, _ = listener.accept()
    with request, request.makefile("rb") as stream:
        request.settimeout(300)
        message = json.loads(stream.readline(8192))
        stop = message["command"] == "teardown"
        try:
            if message["command"] in ("load", "verify"):
                response = {"accepted": True, "connection": {
                    "nodes": dep.nodes, "ca": str(dep.ca), "password_file": str(dep.root / "password"),
                    "operator_file": str(dep.root / "operator"), "deployment": dep.name,
                }}
            else:
                events = None if stop else execute_fault(dep, faults, message["case"], message["step"])
                response = {"accepted": True, "events": events}
        except Exception as exc:
            response = {"accepted": False, "error": str(exc)}
        with suppress(BrokenPipeError):
            request.sendall(json.dumps(response).encode() + b"\n")
        return not stop


def request(args):
    command = {"command": args.command, "case": getattr(args, "case", None), "step": getattr(args, "step", 1)}
    with socket.socket(socket.AF_UNIX) as client, client.makefile("rb") as source:
        client.settimeout(310)
        client.connect(str(args.socket.resolve()))
        client.sendall(json.dumps(command).encode() + b"\n")
        response = json.loads(source.readline())
    if not response["accepted"]:
        raise RuntimeError(response["error"])
    if args.command == "teardown":
        # The coordinator removes the socket before it closes the deployment.
        report = args.run_output / "report.json"
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            if report.exists():
                data = json.loads(report.read_bytes())
                if data.get("status") in ("passed", "failed") and not args.socket.exists():
                    response["cleanup"] = {"passed": data["passed"], "errors": data.get("cleanup_errors", [])}
                    break
            time.sleep(.25)
        else:
            raise TimeoutError("teardown did not finish")
    return response


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="JSON cluster configuration")
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("B", "C", "D", "E", "start"):
        sub.add_parser(command).add_argument("--output", type=Path, required=True, help="new evidence directory")
    sub.add_parser("layout", help="print scoped journal binding keys for the proposed cloud run")
    sub.choices["B"].add_argument("--workloads", default=",".join(B_DATASETS),
                                  help="comma-separated transfer workloads")
    sub.choices["B"].add_argument("--small-keys", type=positive, default=1_000_000)
    sub.choices["B"].add_argument("--value-keys", type=positive, default=1_048_576)
    sub.choices["C"].add_argument("--commands-per-client", type=positive, default=480)
    sub.choices["C"].add_argument("--quick", action="store_true", help="one sample per load shape")
    sub.choices["D"].add_argument("--cases", default="D1,D2,D3,D4,D5,D6,D7")
    sub.choices["E"].add_argument("--seconds", type=positive, default=4 * 3600)
    sub.choices["E"].add_argument("--failover-every", type=positive, default=3600)
    sub.choices["E"].add_argument("--rate", type=positive, required=True, help="target commands per second")
    sub.choices["E"].add_argument("--workers", type=positive, default=4, help="clients per primary")
    sub.choices["start"].add_argument("--socket", type=Path, required=True)
    fault = sub.add_parser("fault")
    fault.add_argument("case", choices=("D1", "D2", "D3", "D4", "D5", "D6", "restore"))
    fault.add_argument("--step", type=positive)
    fault.add_argument("--socket", type=Path)
    fault.add_argument("--dry-run", action="store_true")
    for command in ("load", "verify"):
        action = sub.add_parser(command)
        action.add_argument("--socket", type=Path, required=True)
        action.add_argument("--history", type=Path, required=True)
    sub.choices["load"].add_argument("--seconds", type=positive, default=60)
    sub.choices["load"].add_argument("--rate", type=positive, default=60)
    stop = sub.add_parser("teardown")
    stop.add_argument("--socket", type=Path, required=True)
    stop.add_argument("--run-output", type=Path, required=True)
    stop.add_argument("--output", type=Path, required=True, help="teardown JSON file")
    args = parser.parse_args()
    config = json.loads(args.config.read_bytes())
    mode = config.get("mode", "local")
    if mode not in ("local", "remote"):
        parser.error("mode must be local or remote")
    if args.command == "layout":
        if mode != "remote" or config.get("rustfs_env_file"):
            parser.error("layout requires a cloud configuration")
        labels = ([f"B-{name}" for name in B_DATASETS] + [f"C-trial-{i:02d}" for i in range(48)]
                  + [f"D{i}" for i in range(1, 8)] + ["E", "start"])
        layout = {label: authority_key(topology_ids(topology_seed(config, label))) for label in labels}
        print(json.dumps(layout, indent=2))
        return
    if args.command == "B":
        workloads = args.workloads.split(",")
        if len(workloads) != len(set(workloads)) or any(workload not in B_DATASETS for workload in workloads):
            parser.error("invalid stage B workload list")
    if args.command == "D" and any(case not in [f"D{i}" for i in range(1, 8)] for case in args.cases.split(",")):
        parser.error("invalid stage D case list")
    if args.command == "fault":
        remote = [("restore", [])] if args.case == "restore" else fault_actions(args.case)
        local = {"stop-instance": "SIGKILL", "block-s3": "cut storage proxy",
                 "block-probe": "cut probe proxy", "restore": "restore previous fault"}
        if args.dry_run:
            actions = [{"action": action if mode == "remote" else local[action], "roles": roles}
                       for action, roles in remote]
            if mode == "local" and args.case == "D5":
                actions[0]["action"] = "SIGSTOP then SIGKILL"
            print(json.dumps({"mode": mode, "case": args.case, "applied": False,
                              "actions": actions, "hook": config.get("fault_hook") if mode == "remote" else None}))
            return
        if not args.socket:
            parser.error("live faults require --socket")
        if args.case in ("D5", "D6") and args.step not in range(1, len(remote) + 1):
            parser.error("select a valid --step for D5 or D6")
        args.step = args.step or 1
        print(json.dumps(request(args)))
        return
    if args.command in ("load", "verify"):
        if args.command == "verify" and not args.history.is_file():
            parser.error("verification requires an existing acknowledgement history")
        connection = request(args)["connection"]
        deployment = connection.pop("deployment")
        dep = Connections(**connection)
        log = History(args.history)
        log.bind(deployment)
        if args.command == "load":
            with Traffic(dep, log, rate=args.rate) as traffic:
                deadline = time.monotonic() + args.seconds
                while time.monotonic() < deadline:
                    traffic.check()
                    time.sleep(.1)
            print(json.dumps(traffic.evidence.summary()))
        print(json.dumps(log.verify(dep)))
        return
    if args.command == "teardown":
        try:
            report = request(args)
        except (OSError, RuntimeError) as exc:
            report = {"accepted": False, "error": str(exc), "cleanup": {"passed": False}}
        with args.output.open("x") as output:
            json.dump(report, output, indent=2)
        if not report["cleanup"]["passed"]:
            raise SystemExit(1)
        return

    def interrupted(signum, _frame):
        raise InterruptedError(f"stopped by signal {signum}")
    signal.signal(signal.SIGTERM, interrupted)
    os.umask(0o077)
    run = Run(args, config)
    run.save()
    try:
        with tempfile.TemporaryDirectory(prefix="kvqual-", dir="/tmp") as work:
            run.work = Path(work).resolve()
            {"B": stage_b, "C": stage_c, "D": stage_d, "E": stage_e, "start": start}[args.command](run)
        run.report.update(passed=True, status="passed", cleanup="completed")
    except (Exception, KeyboardInterrupt) as exc:
        run.report.update(passed=False, status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        run.report["ended_unix_s"] = time.time()
        run.save()


if __name__ == "__main__":
    main()

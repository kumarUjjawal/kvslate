"""Run continuously connected pinned cluster clients across a cutover."""

from contextlib import ExitStack
import os
import select
import signal
import socket
import socketserver
from pathlib import Path
import subprocess
import tempfile
import time

from .changes import head
from .cluster import NIL, OK, moved, slot_of, wait_for
from .cluster_live import LIVE_RETRY, cursor
from .cluster_move import ClusterFixture, captured_rows, seed, status
from .replication import PASSWORD, wait_for as wait_replica
from .runner import Client

SCRIPT = """
local previous = tonumber(redis.call('GET', KEYS[1]) or '0')
local seq = tonumber(ARGV[1])
if previous == seq then return previous end
if previous + 1 ~= seq then return redis.error_reply('ERR client sequence gap') end
return redis.call('INCR', KEYS[1])
"""

PYTHON = """
import os
from pathlib import Path
import redis
from redis.cluster import RedisCluster
import time

c = RedisCluster(host='127.0.0.1', port=int(os.environ['PORT']), password=os.environ['PASSWORD'],
                 ssl=True, ssl_ca_certs=os.environ['CA'], ssl_check_hostname=True,
                 socket_timeout=.4, socket_connect_timeout=.2, protocol=3, cluster_error_retry_attempts=1)
directory = Path(os.environ['RUN_DIR'])
seq = 1
until = time.monotonic() + 90
while time.monotonic() < until:
    try:
        assert c.eval(os.environ['SCRIPT'], 1, '{b}python-seq', seq) == seq
    except (redis.ConnectionError, redis.TimeoutError, redis.cluster.ClusterError,
            redis.exceptions.TryAgainError, redis.exceptions.ClusterDownError):
        time.sleep(.012)
        continue
    (directory / 'py.tmp').write_text(str(seq))
    (directory / 'py.tmp').replace(directory / 'py.ack')
    if (directory / 'stop').exists():
        break
    seq += 1
    time.sleep(.012)
else:
    raise RuntimeError('workload did not finish')
c.close()
"""

GO = """
package main

import (
    "context"
    "crypto/tls"
    "crypto/x509"
    "fmt"
    "os"
    "path/filepath"
    "strings"
    "time"
    "github.com/redis/go-redis/v9"
)

func main() {
    pool := x509.NewCertPool()
    ca, err := os.ReadFile(os.Getenv("CA"))
    if err != nil || !pool.AppendCertsFromPEM(ca) { panic("fixture trust failed") }
    c := redis.NewClusterClient(&redis.ClusterOptions{
        Addrs: []string{"127.0.0.1:" + os.Getenv("PORT")},
        Password: os.Getenv("PASSWORD"), Protocol: 3,
        TLSConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
        DialTimeout: 200 * time.Millisecond, ReadTimeout: 400 * time.Millisecond,
        MaxRedirects: 2,
    })
    defer c.Close()
    dir := os.Getenv("RUN_DIR")
    for seq := int64(1); ; seq++ {
        for {
            ctx, cancel := context.WithTimeout(context.Background(), 4 * time.Second)
            got, err := c.Eval(ctx, os.Getenv("SCRIPT"), []string{"{b}go-seq"}, seq).Int64()
            cancel()
            if err == nil {
                if got != seq { panic("wrong sequence reply") }
                break
            }
            if strings.Contains(err.Error(), "client sequence gap") { panic(err) }
            time.Sleep(12 * time.Millisecond)
        }
        tmp := filepath.Join(dir, "go.tmp")
        if err := os.WriteFile(tmp, []byte(fmt.Sprint(seq)), 0600); err != nil { panic(err) }
        if err := os.Rename(tmp, filepath.Join(dir, "go.ack")); err != nil { panic(err) }
        if _, err := os.Stat(filepath.Join(dir, "stop")); err == nil { return }
        time.Sleep(12 * time.Millisecond)
    }
}
"""


def run(directory, stack):
    (directory / "go.mod").write_text("module kvslate-live-check\n\ngo 1.24.0\n\nrequire github.com/redis/go-redis/v9 v9.12.1\n")
    (directory / "main.go").write_text(GO)
    subprocess.run(["go", "build", "-mod=mod", "-o", "driver", "."],
                   cwd=directory, env=os.environ | {"GOWORK": "off"}, timeout=90, check=True)
    cluster = ClusterFixture(stack, directory, partitions=True)
    source, target, stale = cluster.clients[:3]
    key = b"{b}counter"
    slot = slot_of(source, key)
    source_start, target_start = head(source), head(target)
    seed(source, b"{b}")
    assert source.command("SET", b"{b}payload", b"\x00\xff" * 200_000) == OK
    wait_replica(source, cluster.clients[3])
    environment = os.environ | {"PORT": str(cluster.addresses[0][1]), "PASSWORD": PASSWORD, "SCRIPT": SCRIPT,
                                "RUN_DIR": str(directory), "CA": str(directory / "ca.pem")}
    for argv in (["uv", "run", "--no-project", "--with", "redis==6.4.0", "python", "-c", PYTHON],
                 [directory / "driver"]):
        process = subprocess.Popen(argv, env=environment, start_new_session=True)
        def stop(p=process):
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
            p.wait(timeout=10)
        stack.callback(stop)
        if argv[0] == "uv":
            py = process
        else:
            go = process

    def progress():
        values = []
        for filename in ("py.ack", "go.ack"):
            try:
                values.append(int((directory / filename).read_text()))
            except FileNotFoundError:
                return None
        return values

    def while_live(after):
        wait_for(lambda: (current := progress()) and all(now > before for now, before in zip(current, after)))

    while_live([0, 0])
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    _, aborted, _ = status(source, slot)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE") == OK
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "ABORT") == OK
    assert source.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert target.command("CLUSTERX", "MIGRATION", slot) == NIL
    while_live(progress())
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    _, token, _ = status(source, slot)
    assert token != aborted
    before = progress()
    cluster.gates[0].cut()
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE")[0] == b"-"
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    cluster.gates[0].resume()
    while_live(before)
    with cluster.gates[0].lock:
        cluster.gates[0].bytes_left = 64 * 1024
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE")[0] == b"-"
    assert target.command("CLUSTERX", "MIGRATION", slot) == NIL
    cluster.gates[0].resume()
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE") == OK
    cluster.gates[0].cut()
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE")[0] == b"-"
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    assert status(target, slot) == (b"catching-up", token, 2)
    cluster.gates[0].resume()
    before = progress()
    while_live(before)
    cutoff_start = time.monotonic()
    for _ in range(12):
        assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE", "PREPARE") == OK
        tag, tail = source.command("CLUSTERX", "SLOTLIVEFENCE", slot, token, cursor(target, slot))
        assert tag == b"$"
        if tail != b"restart":
            break
    else:
        raise AssertionError("could not fence with continuous writes")
    assert source.command("INCR", key) == LIVE_RETRY
    cutoff = head(source)
    cluster.gates[0].cut()
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE")[0] == b"-"
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    cluster.gates[0].resume()
    cluster.gates[1].cut()
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE")[0] == b"-"
    assert status(target, slot) == (b"prepared", token, 2)
    assert target.command("INCR", key) == LIVE_RETRY
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    cluster.gates[1].resume()
    assert source.command("CLUSTERX", "SLOTRELEASE", slot, token) == OK
    assert stale.command("GET", key) == moved(slot, cluster.addresses[0])
    cluster.gates[0].cut()
    cluster.restart(0)
    cluster.restart(1)
    source, target = cluster.clients[:2]
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE")[0] == b"-"
    cluster.gates[0].resume()
    assert source.command("GET", key) == moved(slot, cluster.addresses[1])
    assert target.command("INCR", key) == LIVE_RETRY
    install_at = head(target)
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == OK
    assert captured_rows(source, source_start, cutoff) == captured_rows(
        target, target_start, (install_at[0], install_at[1] + 1))
    cluster.publish([slot], 2)
    before = progress()
    while_live(before)
    cluster.restart(0)
    cluster.restart(1)
    target = cluster.clients[1]
    while_live(progress())
    (directory / "stop").touch()
    assert py.wait(timeout=15) == go.wait(timeout=15) == 0
    final = progress()
    old_replica, new_replica = cluster.clients[3:5]
    wait_replica(cluster.clients[0], old_replica)
    wait_replica(target, new_replica)
    assert old_replica.command("READONLY") == new_replica.command("READONLY") == OK
    for suffix, seq in zip(("python-seq", "go-seq"), final):
        key = "{b}" + suffix
        expected = b"$", str(seq).encode()
        assert target.command("GET", key) == new_replica.command("GET", key) == expected
        assert old_replica.command("GET", key) == moved(slot, cluster.addresses[1])
    print(f"pinned cluster clients recovered across all cuts with {final} acknowledged sequences;"
          f" forced-fault fence to resumed route {(time.monotonic() - cutoff_start):.2f} s")


class DelayCopy(socketserver.BaseRequestHandler):
    def handle(self):
        downstream = self.request
        with socket.create_connection(self.server.backend, timeout=2) as upstream:
            copied = 0
            delayed = False
            while True:
                ready, _, _ = select.select([upstream, downstream], [], [], 5)
                if not ready:
                    return
                for reader in ready:
                    data = reader.recv(65536)
                    if not data:
                        return
                    if reader is upstream:
                        copied += len(data)
                        if not delayed and copied > 32768:
                            delayed = True
                            self.server.on_copy()
                        downstream.sendall(data)
                    else:
                        upstream.sendall(data)


def overload(cluster):
    source, target = cluster.clients[:2]
    wide, count = b"{b}wide", b"{b}count"
    slot = slot_of(source, count)
    value = b"\x00\xff" * (128 * 1024)
    assert source.command("SET", count, 0) == OK
    assert source.command("SET", wide, value) == OK
    wait_replica(source, cluster.clients[3])
    bursts = []

    def on_copy():
        with Client(cluster.listeners[0], cluster.trust) as writer:
            # Allow these writes to be acknowledged before delivering the base
            # image. Neither retention nor the slow consumer pins the source.
            assert writer.command("AUTH", "operator", cluster.config["KVSLATE_OPERATOR_PASSWORD"]) == OK
            for _ in range(70):
                assert writer.command("INCR", count)[0] == b":"
        bursts.append(70)

    gate = cluster.gates[0]
    gate.on_copy = on_copy
    gate.RequestHandlerClass = DelayCopy
    assert source.command("CLUSTERX", "MIGRATE", slot, cluster.ids[1], "LIVE") == OK
    assert target.command("CLUSTERX", "IMPORT", slot, cluster.ids[0], "LIVE") == (
        b"-", b"ERR live slot transfer could not converge within its work limit",
    )
    assert bursts == [70, 70], bursts
    assert source.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert target.command("CLUSTERX", "MIGRATION", slot) == NIL
    assert target.command("GET", wide) == moved(slot, cluster.addresses[0])
    assert source.command("GET", wide) == (b"$", value)
    assert source.command("INCR", count) == (b":", 141)
    print("live cluster: automatic abort after two copies each fell 70 acknowledged writes behind")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root, ExitStack() as stack:
        run(Path(root), stack)
    with tempfile.TemporaryDirectory() as root, ExitStack() as stack:
        overload(ClusterFixture(stack, Path(root), partitions=True))

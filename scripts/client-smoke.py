#!/usr/bin/env python3
"""Exercise Redis clients against a local daemon or an authorized TLS endpoint."""

import argparse
import ipaddress
import os
from pathlib import Path
import subprocess
import tempfile
import sys
from urllib.parse import quote
import uuid

from check import ROOT, daemon
from tls_fixture import fixture

RUST = r"""
use std::fs;
use std::time::Duration;

fn main() -> redis::RedisResult<()> {
    rustls::crypto::aws_lc_rs::default_provider().install_default().expect("select AWS-LC for TLS");
    let url = std::env::var("KVSLATE_SMOKE_URL").unwrap();
    let client = if let Some(ca) = std::env::var_os("KVSLATE_SMOKE_CA") {
        redis::Client::build_with_tls(url, redis::TlsCertificates {
            client_tls: None,
            root_cert: Some(fs::read(ca)?),
        })?
    } else {
        redis::Client::open(url)?
    };
    let mut conn = client.get_connection_with_timeout(Duration::from_secs(10))?;
    conn.set_read_timeout(Some(Duration::from_secs(10)))?;
    conn.set_write_timeout(Some(Duration::from_secs(10)))?;
    let protocol: u8 = std::env::var("KVSLATE_SMOKE_PROTOCOL").unwrap().parse().unwrap();
    let hello: redis::Value = redis::cmd("HELLO").arg(protocol).query(&mut conn)?;
    assert!(matches!((protocol, hello), (2, redis::Value::Array(_)) | (3, redis::Value::Map(_))));
    let key = std::env::var("KVSLATE_SMOKE_KEY").unwrap() + ":rust";
    let value = b"redis-rs\xff\0";
    let saved: Option<String> = redis::cmd("SET").arg(&key).arg(value.as_slice())
        .arg("NX").arg("PX").arg(60_000).query(&mut conn)?;
    assert!(saved.as_deref() == Some("OK"));
    let actual: Vec<u8> = redis::cmd("GET").arg(&key).query(&mut conn)?;
    assert!(actual == value, "binary value differed");
    let deleted: i64 = redis::cmd("DEL").arg(&key).query(&mut conn)?;
    assert_eq!(deleted, 1);
    Ok(())
}
"""

GO = r"""
package main

import (
    "context"
    "crypto/x509"
    "os"
    "strconv"
    "time"

    "github.com/redis/go-redis/v9"
)

func main() {
    options, err := redis.ParseURL(os.Getenv("KVSLATE_SMOKE_URL"))
    if err != nil { panic(err) }
    options.Protocol, err = strconv.Atoi(os.Getenv("KVSLATE_SMOKE_PROTOCOL"))
    if err != nil { panic(err) }
    options.ClientName = "go-redis-smoke"
    if ca := os.Getenv("KVSLATE_SMOKE_CA"); ca != "" {
        pem, err := os.ReadFile(ca)
        if err != nil { panic(err) }
        roots := x509.NewCertPool()
        if !roots.AppendCertsFromPEM(pem) { panic("missing CA certificate") }
        options.TLSConfig.RootCAs = roots
    }
    client := redis.NewClient(options)
    defer client.Close()
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    hello, err := client.Do(ctx, "HELLO", options.Protocol).Result()
    if err != nil { panic(err) }
    switch hello.(type) {
    case []interface{}:
        if options.Protocol != 2 { panic("expected RESP3 map") }
    case map[interface{}]interface{}:
        if options.Protocol != 3 { panic("expected RESP2 array") }
    default:
        panic("unexpected HELLO reply")
    }
    key := os.Getenv("KVSLATE_SMOKE_KEY") + ":go"
    const value = "go-redis\xff\x00"
    saved, err := client.SetNX(ctx, key, value, time.Minute).Result()
    if err != nil { panic(err) }
    if !saved { panic("scratch key exists") }
    actual, err := client.Get(ctx, key).Result()
    if err != nil { panic(err) }
    if actual != value { panic("binary value differed") }
    deleted, err := client.Del(ctx, key).Result()
    if err != nil { panic(err) }
    if deleted != 1 { panic("scratch key was not removed") }
}
"""

PYTHON = r"""
import os
import redis
url = os.environ["KVSLATE_SMOKE_URL"]
options = {}
if url.startswith("rediss://"):
    options["ssl_check_hostname"] = True
    if ca := os.environ.get("KVSLATE_SMOKE_CA"):
        options["ssl_ca_certs"] = ca
version = int(os.environ["KVSLATE_SMOKE_PROTOCOL"])
key = os.environ["KVSLATE_SMOKE_KEY"] + ":python"
with redis.Redis.from_url(url, protocol=version, client_name="redis-py-smoke",
                          socket_timeout=10, socket_connect_timeout=10, **options) as client:
    hello = client.execute_command("HELLO", version)
    assert isinstance(hello, dict if version == 3 else list)
    value = b"redis-py\xff\0"
    assert client.set(key, value, nx=True, px=60_000)
    try:
        assert client.get(key) == value, "binary value differed"
    finally:
        assert client.delete(key) == 1
"""


def write_fixtures(path):
    (path / "src").mkdir()
    (path / "Cargo.toml").write_text(
        '[package]\nname = "kvslate-client-smoke"\nversion = "0.0.0"\nedition = "2024"\n'
        '[dependencies]\nredis = { version = "=0.32.7", features = ["tls-rustls"] }\n'
        'rustls = { version = "=0.23.48", default-features = false, features = ["aws_lc_rs"] }\n'
    )
    (path / "src/main.rs").write_text(RUST)
    (path / "go.mod").write_text(
        "module kvslate-client-smoke\n\ngo 1.24.0\n\nrequire github.com/redis/go-redis/v9 v9.12.1\n"
    )
    (path / "main.go").write_text(GO)


def smoke(path, host, port, password, *, tls, ca_cert=None, cli="redis-cli", pinned_cli=False):
    transport = "TLS" if tls else "plaintext"
    scheme = "rediss" if tls else "redis"
    authority = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    url = f"{scheme}://default:{quote(password, safe='')}@{authority}/0"
    base_env = {key: value for key, value in os.environ.items() if not key.startswith("KVSLATE_SMOKE_")}
    if ca_cert:
        base_env["KVSLATE_SMOKE_CA"] = str(ca_cert)
    cli_prefix = [cli]
    cli_ca = ca_cert
    cli_host = host
    if pinned_cli:
        image = (ROOT / "scripts/redis-image").read_text().strip()
        cli_prefix = ["docker", "run", "--rm", "--env", "REDISCLI_AUTH"]
        if sys.platform == "darwin":
            if host in {"127.0.0.1", "localhost", "::1"}:
                cli_host = "host.docker.internal"
        else:
            cli_prefix.extend(["--network", "host"])
        if ca_cert:
            cli_ca = Path("/tmp/kvslate-client-ca.pem")
            cli_prefix.extend(["--mount", f"type=bind,source={ca_cert},target={cli_ca},readonly"])
        cli_prefix.extend([image, "redis-cli"])
    cli_version = subprocess.check_output([*cli_prefix, "--version"], text=True, timeout=120).strip()
    cli_args = cli_prefix + ["-h", cli_host, "-p", str(port)]
    if tls:
        cli_args.extend(["--tls", "--sni", host])
        if cli_ca:
            cli_args.extend(["--cacert", str(cli_ca)])
    commands = [
        (["uv", "run", "--no-project", "--with", "redis==6.4.0", "python", "-c", PYTHON], "redis-py 6.4.0"),
        (["go", "run", "-mod=mod", "."], "go-redis 9.12.1"),
        (["cargo", "+1.95.0", "run", "--quiet"], "redis-rs 0.32.7"),
    ]
    for protocol in (2, 3):
        scratch = f"kvslate-smoke:{uuid.uuid4().hex}"
        env = {
            **base_env, "KVSLATE_SMOKE_PROTOCOL": str(protocol),
            "KVSLATE_SMOKE_URL": f"{url}?protocol={protocol}",
            "KVSLATE_SMOKE_KEY": scratch,
        }
        args = cli_args + (["-3"] if protocol == 3 else [])
        cli_env = {**base_env, "REDISCLI_AUTH": password}

        def cli_command(*command):
            return subprocess.check_output(
                [*args, "--raw", *command], env=cli_env, timeout=30,
            )

        assert cli_command("PING") == b"PONG\n"
        key = f"{scratch}:cli"
        assert cli_command("SET", key, "redis-cli-smoke", "NX", "PX", "60000") == b"OK\n"
        assert cli_command("GET", key) == b"redis-cli-smoke\n"
        assert cli_command("DEL", key) == b"1\n"
        print(f"{cli_version}: authenticated RESP{protocol} {transport} round-trip passed", flush=True)
        for command, name in commands:
            subprocess.run(command, cwd=path, env=env, timeout=240, check=True)
            print(f"{name}: authenticated RESP{protocol} {transport} round-trip passed", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", help="authorized deployment to check over TLS")
    parser.add_argument("--port", type=int)
    parser.add_argument("--ca-cert", type=Path, help="deployment CA certificate chain")
    parser.add_argument("--redis-cli", default="redis-cli", help="redis-cli executable")
    parser.add_argument("--pinned-redis-cli", action="store_true", help="use redis-cli from the pinned Redis reference image")
    args = parser.parse_args()
    if args.host is None and (args.port is not None or args.ca_cert is not None):
        parser.error("--port and --ca-cert require --host")
    if args.port is not None and not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if args.host is not None and not os.environ.get("KVSLATE_SMOKE_PASSWORD"):
        parser.error("set KVSLATE_SMOKE_PASSWORD for an authorized deployment")
    if args.host is not None and (not args.host or any(ch in args.host for ch in "/?#@[]% \n\r\t")):
        parser.error("--host must be a bare DNS name or IP address")
    if args.host and ":" in args.host:
        try:
            ipaddress.IPv6Address(args.host)
        except ValueError:
            parser.error("--host must be a bare DNS name or IP address")
    if args.pinned_redis_cli and args.redis_cli != "redis-cli":
        parser.error("choose --redis-cli or --pinned-redis-cli")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        write_fixtures(path)
        if args.host is not None:
            smoke(path, args.host, args.port or 6379, os.environ["KVSLATE_SMOKE_PASSWORD"],
                  tls=True, ca_cert=args.ca_cert.resolve(strict=True) if args.ca_cert else None,
                  cli=args.redis_cli, pinned_cli=args.pinned_redis_cli)
        else:
            password = "kvslate-fixture:/@%"
            settings, _, ca = fixture(path)
            with daemon(path / "plain", KVSLATE_PASSWORD=password) as (_, address):
                smoke(path, *address, password, tls=False, cli=args.redis_cli, pinned_cli=args.pinned_redis_cli)
            with daemon(path / "tls", KVSLATE_PASSWORD=password, **settings) as (_, address):
                smoke(path, *address, password, tls=True, ca_cert=ca, cli=args.redis_cli, pinned_cli=args.pinned_redis_cli)


if __name__ == "__main__":
    main()

# Kvslate

Kvslate is a durable key-value server that uses [SlateDB](https://slatedb.io/) for storage.
It accepts RESP2 and RESP3 requests from Redis clients.
It supports a subset of Redis 7.2 commands and has additional commands.

[Project website](https://kumarujjawal.github.io/kvslate/)

## When to use Kvslate

Kvslate is applicable to a deployment with all these properties:

- The workload stores persistent key-value data.
- The workload uses only the [supported commands](docs/commands/README.md).
- Each client can wait for durable storage before it gets a reply.

Kvslate is not applicable to a deployment with one of these properties:

- The workload must get a reply before the data is durable.
- The deployment requires Sentinel.
- The deployment requires failover during offline slot transfers.
- The deployment requires ASK redirects or search in cluster mode.

Kvslate serves each store from one active writer.
The store is on S3 or on the local file system.
With S3, a replacement writer can recover without the local disk of the previous writer.
Local storage is for development on one host.

[Replication](docs/commands/replication.md) supports read-only Kvslate replicas and supervised promotion.
[Failover](docs/commands/failover.md) uses a separate supervisor for a standalone writer or primaries in a fixed cluster topology.

[Cluster mode](docs/commands/cluster.md) routes slots across independent primaries. It serves DB 0.
Shard replicas are read-only. Shard replicas and slot transfers use TLS.
Cluster mode supports an offline slot transfer and a live slot transfer.
Each transfer accepts a slot image of at most 4,096 rows and less than 2 MiB.
A live transfer keeps the source writable during the copy.

## Status

Kvslate is a preview. The project supports the `main` branch and the latest release.
The [changelog](CHANGELOG.md) lists the changes of each release.

- Version numbers obey Semantic Versioning. Before version 1.0, a new minor version can have incompatible changes.
- The Rust library items of the crate are internal. They have no stability guarantee.
- A new release can change the storage format. After a store opens with the new format, an older release cannot open it.
- Cluster mode, slot transfers, and failover have tests on one computer with an S3-compatible store. They have no test on Amazon S3 or across hosts.
- With local storage, Kvslate does not synchronize files to the disk. A reply means that the data survives a failure of the server process. The data can be lost if the host loses power.
The [security policy](SECURITY.md) tells you how to report a vulnerability.

## Quick start

1. Install Rust and `redis-cli`.
2. From the repository root, start Kvslate.

   ```sh
   cargo run --locked --bin kvslated
   ```

   As an alternative, install the released programs and start the server.

   ```sh
   cargo install kvslate --locked
   kvslated
   ```

3. Wait for `READY`.
4. In a second terminal, send these commands.

   ```sh
   redis-cli SET greeting hello
   redis-cli GET greeting
   ```

The second command returns `hello`. The default listener uses loopback and port 6379.

At startup, the server logs the absolute path of its local data folder to standard error.
If the server creates the folder, the log line includes `data_dir_created=true`.

## Command-line programs

- Use `kvslated` to start the server, inspect storage, and make or restore checkpoints. [Server commands](docs/command-line.md#kvslated)
- Use `kvslate-migrate` to inspect a source, copy its data, and verify the copy. [Migration commands](docs/command-line.md#kvslate-migrate)
- Use `kvslate-supervisor` to operate and monitor failover. [Supervisor commands](docs/commands/failover.md#supervisor-commands)

Each program accepts `--help` (`-h`) and `--version` (`-V`).

## Run with Docker

The image is `ghcr.io/OWNER/kvslate:VERSION`. Replace `OWNER` with the lowercase repository owner. Replace `VERSION` with the release version.

The image listens on port 6379 on all interfaces. Set a password and supply a TLS certificate chain and private key. Put the certificate and key in `tls/server.crt` and `tls/server.key`. Give user ID 999 read access to these files.

Create a private `redis.env` file. Set `KVSLATE_PASSWORD`, `KVSLATE_TLS_CERT=/tls/server.crt`, and `KVSLATE_TLS_KEY=/tls/server.key` in this file.

For local storage, mount a named volume at `/var/lib/kvslate`.

```sh
image=ghcr.io/OWNER/kvslate:VERSION
docker run -d --name kvslate-local --read-only -p 6379:6379 \
  --env-file redis.env -v kvslate-data:/var/lib/kvslate \
  --mount "type=bind,src=$(pwd)/tls,dst=/tls,readonly" "$image"
```

For S3, copy `redis.env` to a private `s3.env` file. Add `KVSLATE_S3_BUCKET`, `KVSLATE_S3_PREFIX`, and `AWS_REGION`. Give the container access to workload credentials. If the local container uses port 6379, stop it first.

```sh
docker run -d --name kvslate-s3 --read-only -p 6379:6379 \
  --env-file s3.env --mount "type=bind,src=$(pwd)/tls,dst=/tls,readonly" "$image"
```

The Docker health check sends `PING` inside the container. It checks for a Redis reply. Use a fixed port in `KVSLATE_LISTEN` with this check. To read the health status, run `docker inspect --format '{{.State.Health.Status}}' kvslate-local`. When you connect a client, verify the server certificate and authenticate.

## Configuration

Set environment variables before you start `kvslated`.

| Variable | Purpose and default |
| --- | --- |
| `KVSLATE_LISTEN` | Socket address. The default uses loopback and port 6379. Port 0 selects a free port. |
| `KVSLATE_DATA_DIR`, `KVSLATE_LOCAL_PREFIX` | The default folder is `kvslate-data` in the current working folder. The default store prefix is `kvslate`. |
| `KVSLATE_S3_BUCKET`, `KVSLATE_S3_PREFIX`, `AWS_REGION` | S3 store location. Set all three for S3 mode. Use a dedicated prefix and workload credentials. |
| `KVSLATE_PASSWORD` | Password for the `default` user. S3 mode and TLS require it. |
| `KVSLATE_TLS_CERT`, `KVSLATE_TLS_KEY` | Paths to a PEM certificate chain and private key. Set both for TLS. Listeners outside loopback require authenticated TLS. |
| `KVSLATE_OPERATOR_PASSWORD` | Optional password for the `operator` user. It must be different from the default password. |
| `KVSLATE_FLUSH_MS` | Flush interval of the write-ahead log. The range is 0 to 2,000 ms. With 0, a flush starts when a reply waits for it. The default is 0 for local storage or 100 ms for S3. On S3, a smaller value decreases latency and increases the number of `PUT` requests. |
| `KVSLATE_CACHE_MIB` | Size of the SlateDB cache in MiB. The default is 0. A value of 0 disables the cache. |
| `KVSLATE_CHANGE_CAPTURE` | Durable change capture. To enable it, set the variable to `1`. The default is `0`. |
| `KVSLATE_CLUSTER` | For cluster mode, set the variable to `1`. Activation requires an empty prefix. An operator password is necessary to set the topology. The default is `0`. |
| `KVSLATE_REPLICATION` | To enable replication, set the variable to `1` on the two peers. Replication requires change capture, TLS, and an operator password. The default is `0`. |
| `KVSLATE_REPLICATION_CA` | Path to the PEM CA certificates that authenticate the upstream TLS endpoint. Replication mode requires this variable. |
| `KVSLATE_FAILOVER_CONFIG`, `KVSLATE_FAILOVER_TARGET` | Path to the shared failover JSON and target index for a managed writer. |
| `KVSLATE_CLUSTER_FAILOVER_CONFIG`, `KVSLATE_CLUSTER_NODE_ID` | Path to the shared failover JSON and node ID for a peer in a fixed cluster topology. |
| `KVSLATE_POINT_READ_SLOTS` | Number of concurrent snapshot slots for standalone `GET`. The range is 0 to 8. The default is 0. |
| `KVSLATE_CONFIG_FILE` | Optional path for persistent [diagnostic settings](docs/commands/connection.md#diagnostics). |
| `KVSLATE_METRICS_FILE` | Optional new file for JSON Lines metrics at startup and shutdown. |
| `RUST_LOG` | Log filter. The value `kvslate=debug` includes storage metrics. |

## Commands

| Group | Command pages |
| --- | --- |
| Data | [Strings](docs/commands/strings.md), [hashes](docs/commands/hashes.md), [lists](docs/commands/lists.md), [sets](docs/commands/sets.md), [sorted sets and geo](docs/commands/zsets.md) |
| Keyspace | [Keys, expiry and namespaces](docs/commands/keys.md), [scans](docs/commands/scans.md) |
| Connections | [Connection, administration and transactions](docs/commands/connection.md), [Pub/Sub](docs/commands/pubsub.md), [streams](docs/commands/streams.md) |
| Additional types | [JSON](docs/commands/json.md), [Bloom filters](docs/commands/bloom.md), [sorted integers](docs/commands/sortedint.md), [t-digest](docs/commands/tdigest.md), [time series](docs/commands/timeseries.md) |
| Scripts and search | [Lua scripting](docs/commands/scripting.md), [search](docs/commands/search.md) |
| Deployment | [Cluster](docs/commands/cluster.md), [replication](docs/commands/replication.md), [failover](docs/commands/failover.md) |

To get the command registry of your server, send `COMMAND`.
The [command index](docs/commands/README.md) gives the common client rules.
The [architecture](docs/architecture.md) page describes storage, limits, and recovery.

## License

Kvslate uses the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE).

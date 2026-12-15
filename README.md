# Kvslate

Kvslate is a durable key-value server that uses [SlateDB](https://slatedb.io/) for storage.
It accepts RESP2 and RESP3 requests from Redis clients.
It supports a subset of Redis 7.2 commands and has additional commands.

## When to use Kvslate

Use Kvslate for persistent key-value data that uses the [supported commands](docs/commands/README.md).
Use S3 when a replacement writer must recover without the previous writer's local disk.
Use local storage for single-host development.

Use another server for Redis replication, Sentinel, Cluster, or workloads that require a reply before durable storage.
Kvslate serves each store from one active writer.

## Status

Kvslate is a preview. The project supports the `main` branch.
See the [security policy](SECURITY.md) to report a vulnerability.

## Quick start

Install Rust and `redis-cli`. From the repository root, start Kvslate.

```sh
cargo run --locked --bin kvslated
```

Wait for `READY`. In a second terminal, send these commands.

```sh
redis-cli SET greeting hello
redis-cli GET greeting
```

The second command returns `hello`. The default listener uses loopback and port 6379.

## Configuration

Set environment variables before you start `kvslated`.

| Variable | Purpose and default |
| --- | --- |
| `KVSLATE_LISTEN` | Socket address. The default uses loopback and port 6379. Port 0 selects a free port. |
| `KVSLATE_DATA_DIR`, `KVSLATE_LOCAL_PREFIX` | Local store directory and prefix. The defaults are `kvslate-data` and `kvslate`. |
| `KVSLATE_S3_BUCKET`, `KVSLATE_S3_PREFIX`, `AWS_REGION` | S3 store location. Set all three for S3 mode. Use a dedicated prefix and workload credentials. |
| `KVSLATE_PASSWORD` | Password for the `default` user. S3 mode and TLS require it. |
| `KVSLATE_TLS_CERT`, `KVSLATE_TLS_KEY` | Paths to a PEM certificate chain and private key. Set both for TLS. Listeners outside loopback require authenticated TLS. |
| `KVSLATE_OPERATOR_PASSWORD` | Optional password for the `operator` user. It must differ from the default password. |
| `KVSLATE_FLUSH_MS` | Write-ahead log flush interval. The default is 10 ms locally or 100 ms on S3. The range is 1 to 2,000 ms. |
| `KVSLATE_CACHE_MIB` | SlateDB cache size in MiB. The default is 0, which disables the cache. |
| `KVSLATE_POINT_READ_SLOTS` | Concurrent snapshot slots for standalone `GET`. The range is 0 to 8. The default is 0. |
| `KVSLATE_CONFIG_FILE` | Optional path for persistent [diagnostic settings](docs/commands/connection.md#diagnostics). |
| `KVSLATE_METRICS_FILE` | Optional new file for JSON Lines metrics at startup and shutdown. |
| `RUST_LOG` | Log filter. `kvslate=debug` includes storage metrics. |

## Commands

| Group | Command pages |
| --- | --- |
| Data | [Strings](docs/commands/strings.md), [hashes](docs/commands/hashes.md), [lists](docs/commands/lists.md), [sets](docs/commands/sets.md), [sorted sets and geo](docs/commands/zsets.md) |
| Keyspace | [Keys, expiry and namespaces](docs/commands/keys.md), [scans](docs/commands/scans.md) |
| Connections | [Connection, administration and transactions](docs/commands/connection.md), [Pub/Sub](docs/commands/pubsub.md), [streams](docs/commands/streams.md) |
| Additional types | [JSON](docs/commands/json.md), [Bloom filters](docs/commands/bloom.md), [sorted integers](docs/commands/sortedint.md), [t-digest](docs/commands/tdigest.md), [time series](docs/commands/timeseries.md) |

Run `COMMAND` for the registry on your server. See the [command index](docs/commands/README.md) for common client rules.
See the [architecture](docs/architecture.md) for storage, limits, and recovery.

## License

Kvslate uses the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE).

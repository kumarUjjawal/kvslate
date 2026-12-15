# Kvslate

Kvslate is a key-value server that uses SlateDB for storage. It supports a subset of Redis 7.2 and Kvrocks 2.17 commands over RESP2 and RESP3. One writer serves DB 0.

## When to use Kvslate

Use Kvslate for an application that needs durable writes to object storage and uses the [supported Redis commands](#redis-compatibility).

Use another system if your application needs Redis replication, Sentinel, cluster routing, multiple logical databases, or commands outside the contract.

## Status

Kvslate is a preview. There is no stable release. The project supports the `main` branch.

Local tests and scoped Sydney S3 tests passed. The cloud preview still needs an adopter workload and acceptance limits. [Cloud preview evidence](docs/evidence/cloud-preview.md#outstanding-preview-gates)

The [compatibility roadmap](docs/plans/kvrocks-coverage.md) lists planned commands. The [LunaTV report](docs/evidence/lunatv-pilot.md) describes one application rehearsal.

See the [documentation index](docs/README.md) for design, runbooks and test results.

Report vulnerabilities through the private process in the [security policy](SECURITY.md).

## Quick start

Install the Rust toolchain and `redis-cli`. From the repository root, start Kvslate in one terminal. Run the `redis-cli` commands in a second terminal.

```sh
cargo run --locked --bin kvslated
redis-cli SET greeting hello
redis-cli GET greeting
redis-cli HSET profile status active
redis-cli HGETALL profile
```

## Configuration

Set these environment variables before you start `kvslated`.

| Variable | Behavior |
| --- | --- |
| `KVSLATE_LISTEN` | The default is `127.0.0.1:6379`. For an address outside loopback, Kvslate requires authenticated TLS. To select a free port, use port 0. |
| `KVSLATE_DATA_DIR` | The default is `kvslate-data`. For replay, start Kvslate with the same directory. |
| `KVSLATE_LOCAL_PREFIX` | The default is `kvslate`. To open a restored local store, set its prefix. |
| `KVSLATE_FLUSH_MS` | The WAL flush interval is 10 ms locally and 100 ms in S3 mode. The range is 1–2000 ms. |
| `KVSLATE_PASSWORD` | This sets the password for the `default` user. TLS and S3 mode require a password. |
| `KVSLATE_OPERATOR_PASSWORD` | Set a different password for the optional `operator` user. Some administration commands require this user. |
| `KVSLATE_TLS_CERT`, `KVSLATE_TLS_KEY` | Set both variables to enable TLS. Use a PEM certificate chain and PEM private key. In the client, verify the certificate and server name. |
| `KVSLATE_CACHE_MIB` | Zero disables the SlateDB cache. A positive value sets the cache size in MiB. |
| `KVSLATE_POINT_READ_SLOTS` | Zero disables concurrent snapshots. Values 1–8 set the limit for standalone `GET` snapshots. At the limit, a `GET` uses the ordered engine. |
| `KVSLATE_METRICS_FILE` | Set an unused path for a JSONL metrics file. Kvslate writes metrics at readiness and close. The file includes histogram boundaries and counts. |
| `RUST_LOG` | `kvslate=debug` includes maintenance and SlateDB metrics. `kvslate=trace` adds queue, execution and durability times for each command. |

Kvslate prints `READY <address>` after replay, format validation and bind.

For S3, use workload credentials. See the [S3 qualification runbook](docs/runbooks/s3-qualification.md) for configuration and test settings.

## Redis compatibility

Kvslate registers 276 commands. Use `COMMAND` to list them. Use `COMMAND COUNT` to get the count from your server. The family reports give the supported options and differences from Redis and Kvrocks.

[Strings](compatibility/strings.md) · [Keys and expiry](compatibility/keys.md) · [Hashes](compatibility/hashes.md) · [Sets](compatibility/sets.md) · [Lists](compatibility/lists.md) · [Sorted sets](compatibility/zsets.md) · [Connection, administration and transactions](compatibility/connection.md) · [Scans and glob matching](compatibility/scans.md) · [JSON](compatibility/json.md) · [Streams](compatibility/streams.md) · [Bloom filters](compatibility/bloom.md) · [Sorted integers](compatibility/sortedint.md) · [T-digest](compatibility/tdigest.md) · [Time series](compatibility/timeseries.md)

Connections start in RESP2. Use `HELLO` to change the protocol. If negotiation fails, the connection keeps its previous state. Kvslate returns `ERR` for invalid arguments and `WRONGTYPE` for type errors. If Kvslate returns `TRYAGAIN`, it did not start the command. The client can send the request again.

Requests use arrays of bulk strings. See [Limits](#limits) for request, reply and connection limits. Error messages for unknown commands and unsupported expiry options omit the argument bytes.

You can use a scan cursor on a different connection in the same process. Use each token once within 60 seconds. A restart invalidates all tokens. When a collection changes generation, its old tokens become invalid.

Each page uses a fresh snapshot and examines up to 128 rows. A page can return no matches and a nonzero cursor. A complete scan returns items that exist throughout the scan and match the same criteria. Kvslate keeps up to 1,024 active tokens with up to 16 MiB for keys and positions. A pattern can use up to 127 bytes.

A session can queue up to 128 operations and 1 MiB of command frames. It can watch up to 256 keys with a total size of 1 MiB. See each family report for the commands that `MULTI` accepts. If a transaction exceeds the reply limit, Kvslate aborts it before it writes data.

Collection commands can enumerate up to 4,096 elements or examine up to 4,096 ranks. The 2 MiB reply limit also applies. `LREM` examines up to 4,096 items and 2 MiB of data. If `LTRIM` keeps part of a list, it removes up to 4,096 items.

Kvslate stores expiry times as absolute deadlines. A key expires when the clock passes its deadline. An expiry command deletes a key at or past the deadline if its conditions pass. Within one process, Kvslate prevents its clock from moving backward. Synchronize the clocks of the writers. If the clock moves backward across a restart, an expired key can reappear until cleanup. SlateDB compaction reclaims tombstones after cleanup.

Kvslate opens format 1 stores that contain strings and hashes. When Kvslate creates the first set, list or sorted set, it writes marker 2 in the same batch. A format 1 binary rejects marker 2 at startup. To return to format 1, restore a checkpoint from before the upgrade into a separate prefix.

## Durability and failure behavior

Kvslate sends a data reply after the write-ahead log (WAL) makes the writes or the read snapshot durable. Replies on one connection follow request order.

With snapshot reads enabled, a standalone `GET` captures the data and expiry time in engine order. It uses the same durability rule.

If a connection closes before a reply, the write can already be durable. Recover the writer before you reconcile those writes. See the [recovery runbook](docs/runbooks/checkpoint-restore.md#uncertain-writes).

If Kvslate loses writer health or the durability deadline expires, it stops serving. The supervisor receives the failure.

## Operations

| Task | Procedure |
| --- | --- |
| Checkpoint | Withdraw the endpoint before you stop the writer. Create a persistent checkpoint from the stopped writer's prefix. [Checkpoint runbook](docs/runbooks/checkpoint-restore.md#checkpoint) |
| Restore | Restore into a fresh prefix. Before you publish the endpoint, verify replay and check the restored values. [Restore runbook](docs/runbooks/checkpoint-restore.md#restore) |
| Handoff | Withdraw the route and close existing connections. Stop the old writer. Before you publish the replacement, verify its data over TLS. [Handoff runbook](docs/runbooks/systemd.md#handoff-and-recovery) |
| Migration | Stop writes to the source Kvrocks DB 0. Use `kvslate-migrate` to inspect, copy, and verify the data. [Migration runbook](docs/runbooks/KVROCKS_MIGRATION.md) |
| Deployed verification | Use the supported clients to check the private TLS endpoint. [Client smoke runbook](docs/runbooks/client-smoke.md) |

## Verify

Install Python 3, `redis-cli`, Docker, uv and Go. From the repository root, run the local regression gate.

```sh
scripts/parity-p0.sh
```

The gate uses pinned images for the comparison fixtures. [Redis 7.2.17](scripts/redis-image) · [Kvrocks 2.17.0](scripts/kvrocks-image)

For fuzz checks, install cargo-fuzz and a recent nightly Rust toolchain. Use a writable copy of the seed corpus when you save a local fuzz run.

1. Run `cargo +nightly fuzz run --dev resp fuzz/seeds/resp -- -runs=50000`.
2. Repeat with `records fuzz/seeds/records`.

The seeds cover valid and malformed protocol frames, root records and maintenance keys. See the [cargo-fuzz setup](https://rust-fuzz.github.io/book/cargo-fuzz/setup.html).

The [implementation log](docs/evidence/IMPLEMENTATION.md) records the exit checks. The [decision log](docs/design/decisions.tsv) records the design decisions.

## Limits

| Limit | Value |
| --- | --- |
| Connections | 64 concurrent connections. One command in flight per connection. |
| Request | 1 MiB and 1,024 arguments per frame. |
| Reply | 2 MiB per aggregate reply. |
| Engine admission | 32 simultaneous requests and 8 MiB total. |
| Deadlines | Two seconds for a socket write. Ten seconds each for command execution and durability. |

See the [Redis compatibility contract](#redis-compatibility) for cursor, transaction and collection limits.

## License

Kvslate uses the [Apache License 2.0](LICENSE).

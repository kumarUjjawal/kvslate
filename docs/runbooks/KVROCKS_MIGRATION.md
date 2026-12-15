# Standalone Kvrocks migration

`kvslate-migrate` copies a Kvrocks DB 0 into an empty Kvslate DB 0 over RESP2. Stop source writes before the copy. The tool supports strings, hashes, sets and lists with binary keys and payloads.

Persistent keys stay persistent. Expiring keys keep the Unix millisecond deadline from the source's `PEXPIRETIME`.

## Local rehearsal

Install Docker and Python 3.10 or later. Install `uv` for the redis-py 6.4.0 client smoke. From the repository root, run these commands.

```sh
cargo build --locked --bins
python3 scripts/kvrocks-migration.py \
  --importer target/debug/kvslate-migrate \
  --daemon target/debug/kvslated --cache-mib 128
```

The harness starts the pinned Kvrocks 2.17.0 container and temporary Kvslate stores. Its default seed is 20261214. The default fixture has 100,000 keys.

- 80,000 strings.
- 20,000 hashes.
- 50,000 keys with absolute deadlines.

One hash has 642 fields and more than 2 MiB of binary payload. Use `--faults-only` for the lost acknowledgement, rejected record, scan, verification and short deadline checks. The scan checks cover duplicate and empty pages. To run only the independent source fixture checks, omit the binaries.

Use release binaries with `--keys 1000 --cache-mib 8 --flush-ms 100 --workers 4` to test the preview copy settings. The worker test checks multi-command sets and lists, including their exact order and deadlines, before and after SIGKILL.

## Quiesced copy

### Prepare the endpoints

1. If an endpoint requires AUTH, set `KVSLATE_MIGRATE_SOURCE_PASSWORD` or `KVSLATE_MIGRATE_TARGET_PASSWORD` for that endpoint.
2. Supply literal IP addresses and ports.
3. For remote endpoints, use a tunnel that verifies the server certificate and host name. Set `TCP_NODELAY` on all tunnel sockets, including the local reply socket. [Write-pause measurements](../evidence/cloud-preview.md#migration-write-pause-attribution)
4. Before you pause writes, run `kvslate-migrate inspect 127.0.0.1:6666`.
5. Before you continue, resolve unsupported types and values that are too large.
6. Verify clock synchronization on the source, target and migration hosts.
7. Agree on the write-pause budget.
8. Prepare a fresh target store or prefix.
9. Keep application traffic off the target.

Inspect reports the types, counts, deadline granularity, field and value sizes, and generated request sizes. It estimates deadline granularity from the sampled deadlines.

### Copy

1. Stop all source writers.
2. Drain all source writes.
3. Run `kvslate-migrate copy 127.0.0.1:6666 127.0.0.1:6379`.

Use `--workers N` with `copy` to open one to eight target connections. Each key and its expiry use one connection in order. All workers share the pipeline limits. Copy succeeds after it receives all expected durable replies.

Source expiry continues. Before it writes, the tool inventories the source again and verifies that the destination is logically empty. If the copy fails, keep that prefix isolated. For a retry, use a fresh prefix. If the write-pause budget expires, resume service on the original source.

### Verify and switch traffic

1. Run `kvslate-migrate verify 127.0.0.1:6666 127.0.0.1:6379`.
2. For deadlines that pass during verification, confirm that both endpoints omit the expired keys.
3. Reopen the same target prefix with a fresh daemon.
4. Repeat verification.
5. Run the application smoke check.
6. After the checks pass, switch application traffic to Kvslate.
7. Record the write pause.
8. Monitor application command errors.

Verification walks both keyspaces independently. It compares key sets, types, absolute deadlines and SHA-256 digests. Hash digests use length-delimited field and value pairs in raw field byte order. Set digests sort length-delimited members. List digests preserve order and duplicates.

Before the first target-only write, you can roll back to the source. After that write, reconcile target-only mutations before you route application traffic back to the source.

## Limits

| Item | Limit |
| --- | --- |
| Connections | One connection for each endpoint by default. Copy can use up to eight target connections. |
| Key inventory | 128 MiB of tracked keys. |
| Hash extraction | 64 MiB of tracked fields and values for each hash. |
| Reply read | 32 MiB. |
| Set or list enumeration | 4,096 items and 2 MiB. |
| Request frame | 1 MiB and 1,024 arguments. |
| Import pipeline | 32 writes or 2 MiB of requests. |

A limit, incomplete traversal, unexplained input change or ambiguous acknowledgement fails the attempt. Keys can expire during enumeration. The verifier reports stable matches and confirmed expirations separately.

The local rehearsal uses disposable file-backed SlateDB stores. S3 qualification, the adopter's workload and latency budgets, and the production cutover have separate requirements.

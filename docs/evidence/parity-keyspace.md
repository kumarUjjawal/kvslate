# Kvrocks parity lane K

Lane K added 12 commands. The server runs all write forms through the ordered transaction and waits for the WAL before publishing success. The same generation relocation code serves RENAME, RENAMENX, COPY, MOVE and MOVEX.

| Unit | Commands | Revision |
| --- | --- | --- |
| Keyspace and epoch flush | DBSIZE, DBSIZE SCAN, RANDOMKEY, FLUSHDB, FLUSHALL | `8ca4249` |
| Relocation | RENAME, RENAMENX, COPY | `0ec713f` |
| Portable data | DUMP, RESTORE | `ddbbfce` |
| Named scopes | NAMESPACE GET, SET, ADD, DEL and CURRENT | `c2793ae` |
| Logical databases and moves | SELECT, MOVE, MOVEX, and cross-database COPY | `23d9559` (staging check) |

## Reference behavior

- The pinned Kvrocks 2.17.0 count comes from a background scan and RANDOMKEY returns an empty bulk string for an empty scope. Kvslate counts live roots synchronously within limits and follows Redis 7.2.17 for null RANDOMKEY replies. Redis accepts SYNC and ASYNC flush options. Kvrocks accepts bare flushes and returns a DeleteRange error inside EXEC. Kvslate flushes atomically inside EXEC. Both flags defer physical reclamation.
- Kvslate follows Redis for a missing COPY source, same-key COPY, and numeric logical databases. Kvrocks reports a missing-source error for COPY and accepts same-key COPY with REPLACE. Its SELECT is an alias for the current namespace and MOVE leaves an existing source in that namespace. Kvslate moves to an isolated logical database.
- Both pins can restore the version 6 RDB values that Kvslate dumps for strings, hashes, sets, lists and sorted sets. Kvslate can restore those types from both pins, including the compact encodings produced by Redis. Kvrocks can introduce millisecond drift when restoring an absolute deadline. Kvslate rejects TTL overflow, access-frequency and idle-time metadata, and unknown payload layouts.
- Kvrocks is the only pinned reference for NAMESPACE and MOVEX. The commands work with per-namespace tokens. Kvslate keeps default credentials out of the namespace listing, revokes an active tenant's access after token rotation or deletion, and allocates a fresh scope after deleting and recreating a name. Watches and cursors survive changes in other namespaces. The Kvrocks fixture aborted a default WATCH after a tenant wrote the same key bytes.
- See the [key command compatibility report](../../compatibility/keys.md) for reply forms, limits and option errors.

## Formats and hooks

- Format 10 uses a distinct prefix for nonzero epochs and preserves every legacy epoch-zero key byte. FLUSHDB and FLUSHALL publish new live pointers in the same transaction as retirement records. Maintenance reclaims old roots and child rows in bounded batches. A first successful nonzero logical DB write also checks the epoch format gate.
- Format 11 protects the credential catalog. Named namespace identities and epoch slots share a monotonic allocation sequence. The shared format manifest preserves the independent JSON and t-digest layout markers.
- The three server hooks cover strings, hashes, sets, lists and sorted sets, including bitmap and HyperLogLog strings and geo sorted sets. The existing importer hooks and exact comparison remain in use for these types. This lane adds no importer value types.
- JSON has an inline relocation hook from lane J. JSON portable encoding and the Bloom filter, sorted integer, stream, t-digest and time-series hooks remain follow-up work. Types with no matching hook fail before staging root or child writes. The family fixture verifies JSON relocation, rejects JSON DUMP, and verifies that t-digest hook errors preserve the source, its deadline, and the destination across restart.

## Shared files

- The epoch change updates `src/storage/codec.rs`, `src/storage/mod.rs` and `src/storage/tests.rs` for physical keys and resumable cleanup. `src/operations.rs` decodes scoped records for checkpoint inspection. `src/engine.rs`, `src/transaction.rs` and `src/scan.rs` bind point reads, watches and cursor continuations to their epochs. `src/session.rs` authorizes flushes through the existing operator role.
- Portable restore reuses the member and score field encoders from `src/collections/zsets.rs`.
- The namespace unit adds the format 11 catalog in `src/storage/mod.rs`, orders authentication and scope checks through `src/engine.rs`, `src/session.rs` and `src/transaction.rs`, and keeps namespace token operations off MONITOR in `src/telemetry.rs`.
- The move unit uses the epoch format gate in `src/storage/mod.rs` and routes logical database selection and WATCH in `src/engine.rs`, `src/session.rs` and `src/transaction.rs`.
- The gate fix in `scripts/parity-p0.sh` keeps Docker arguments initialized when the optional Linux cache volume is omitted on macOS Bash.

## Validation

- The keyspace family fixture checks both pinned servers where a command exists. It covers direct and pipelined execution, WATCH and EXEC, RESP2 and RESP3 reply types, missing keys, binary keys and values, expiry, atomic limit failures and SIGKILL recovery. Portable payloads cross both reference boundaries in both directions. A scoped smoke check also exercised TTL, SCAN TYPE, OBJECT, MEMORY, DEL and UNLINK on identical binary keys.
- Recovery drills verified an unchanged epoch-zero store, format 2 to 10 activation, the first successful write in a nonzero logical DB, format 10 to 11 activation with JSON data, old-writer rejection, and restoration of pre-activation checkpoints with exact values and deadlines.
- Each command unit passed P0, including strict Clippy, Rust and wire tests, client/TLS and backup tests, local qualification, exact migration verification of 1,000 records before and after SIGKILL, and the Linux arm64 LunaTV rehearsal.
- On the first locked portable run, macOS Bash returned success after stopping at the Linux volume argument. The fast-forward preceded a complete locked run. The corrected invocation completed the entire gate on `ddbbfce`. Subsequent merge checks require the explicit P0 completion line.
- Local logs are in `target/parity-keyspace/`. Run the complete family fixture with `PYTHONPATH=scripts python3 -m wire_checks.keys`. The `--baseline-binary` and `--namespace-baseline-binary` options enable the rollback comparisons.

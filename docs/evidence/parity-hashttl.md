# Kvrocks parity lane H2

Lane H2 added `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` and `HPERSIST`, and integrated field deadlines with the existing `HSETEXPIRE`. Command commit `e36b799` includes the RESP fixtures. The [hash compatibility report](../../compatibility/hashes.md#hash-field-expiry) lists the verified forms, typed replies, limits and overwrite rules.

## Reference results

Both pinned images returned unknown-command errors for all nine names in RESP2 and RESP3, including pipelined calls and MULTI queuing. Redis 7.2.17 uses a protocol-specific null for the missing `COMMAND INFO` entry. Kvrocks 2.17.0 uses a bulk null in both protocols. The wave 2 premise that Kvrocks 2.17.0 supports these names differs from the image and from the inventory. Kvslate uses the documented Redis 7.4 semantics and the Redis 7.4 source for seconds rounding and the absolute deadline limit. The two pinned images provide negative coverage for these names. [Redis command documentation](https://redis.io/docs/latest/commands/hexpire/) and [Redis 7.4 handler source](https://github.com/redis/redis/blob/7.4/src/t_hash.c).

Kvrocks is the positive reference for `HSETEXPIRE`. It sets a key-level TTL, and a zero-second call can still read its value within the same EXEC. Redis 7.2.17 has no `HSETEXPIRE`. On Kvslate the fields written by `HSETEXPIRE` lose any old field deadline, and the remaining fields keep theirs. The key deadline and field deadlines commit together.

## Storage format and rollback

The format marker at `01 00` is a list of enabled layouts above the implicit format 1. Existing `[1]` and `[2]` stores open as before. The first timed field enables reserved ID 12 in the same transaction as the hash and its index entries. Adding format 2 data later preserves ID 12. Lane K uses IDs 10 and 11 for epochs and namespace credentials. Existing layout IDs remain enabled when a store adopts field expiry. Older builds refuse stores with ID 12.

| Row | Encoding |
| --- | --- |
| Hash root | Existing root version 1, tag 2, key deadline, unsigned 64-bit generation and physical count. The optional suffix is ascending pairs of big-endian signed 64-bit absolute millisecond deadline and unsigned 64-bit field count. A hash without deadlines keeps its previous encoding. |
| Hash field | Existing field row and raw value. |
| Field deadline | Tag `21` hex, existing scope and collection key encoding, hash generation and escaped field component. Value is the big-endian signed 64-bit deadline. |
| Ordered expiry | Tag `31` hex, signed deadline in the existing order-preserving key codec, existing scope and escaped hash key, unsigned 64-bit generation and escaped field component. Empty value. |
| Retired hash | Existing generation job and cursor. Job kind `81` hex identifies a generation with deadline rows; its bounded reclaim page removes the field's two index entries along with the value. |

Logical counts subtract root deadline groups at or before the command timestamp. Point lookups and scans use the corresponding field deadline when a field may have expired. This keeps HLEN, HGETALL, HSCAN, HRANDFIELD, typed key scans and key lookup consistent while cleanup is pending, including when the last field expires. The existing ordered maintenance transaction processes up to 32 due field entries per tick and checks the current hash generation and field deadline before deleting. WATCH records the first field deadline still live at registration so an EXEC sees logical expiry even before a sweep. Replies retain the ordinary WAL durability barrier.

The rollback drill starts with a format-2 store from `c64ecb6`, creates a checkpoint, activates format 12 and kills the writer. It checks mixed records and exact stored deadlines after reopen, verifies that the old binary rejects the upgraded store, and restores the pre-upgrade checkpoint into a separate directory that the old binary can read.

## Shared changes

- Format commit `b0f3318` updates the storage codec, maintenance, reclaim and telemetry, and the ordered engine's hash fixture.
- Liveness commit `070a002` updates HSCAN, WATCH/EXEC, and the hash lookup used by SORT.
- Migration commit `1682303` adds bounded preflight probes through the hash value hook. A live field deadline fails preflight before destination writes. Expired fields are omitted, and the existing exact hash verifier checks the remaining values and key deadlines.
- Relocation commit `3370063` updates the scoped snapshot hook so relocation retains live field deadlines in the destination epoch and generation. The RDB encoder rejects DUMP with live field deadlines because its portable format predates hash field expiry. RESTORE rejects Redis 7.4 field-expiry RDB types before writing. DUMP and RESTORE round-trip the remaining fields after expiry. Commit `2e2de34` checks COPY within and across databases, MOVE, RENAME, and atomic RESTORE rejection using the listpack and hashtable DUMP payloads captured from Redis 7.4.2. [Redis 7.4 RDB types](https://github.com/redis/redis/blob/7.4/src/rdb.h).

## Validation

- The hash family fixture passed typed RESP2 and RESP3 cases, the pinned server probes, pipelines, WATCH/EXEC, binary keys and fields, wrong types, missing values and zero partial writes at the field, deadline and index work limits.
- The SIGKILL fixture kept future deadlines intact and hid fields whose deadlines elapsed while the writer was down. It checked whole-key disappearance through generic key operations and verified the copied hash contents before and after restart. It also verified that importer preflight rejects live field deadlines with an empty destination.
- Format and namespace tests covered bounded sweeps, stale entries, multi-page retirement, coexistence with epoch and JSON markers, old-binary refusal, and pre-upgrade checkpoint rollback. The JSON wire fixture also passed against the pins.
- The local P0 gate exercises the full Rust and wire suites, qualification, TLS, backups, format rollback and a 1,000-key verification before and after SIGKILL. The ARM64 LunaTV rehearsal runs with the pinned Linux build. The final gate log records the exact revision tested under the merge lock.

Evidence logs are under `target/parity-hashttl/` in the lane worktree.

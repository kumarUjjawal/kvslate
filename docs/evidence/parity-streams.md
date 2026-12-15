# Kvrocks parity lane X

Lane X implements nonblocking Redis streams against the pinned Kvrocks 2.17.0 and Redis 7.2.17 images. Consumer groups and blocking reads are scheduled for wave 3.

| Unit | Commands | Validation |
| --- | --- | --- |
| Append, trim and range | XADD, XRANGE, XREVRANGE, XLEN, XTRIM | `1b902f3` |
| Stream history and metadata | XDEL, XSETID, XINFO STREAM | `78e7a48` |
| Nonblocking reads | XREAD without BLOCK and dynamic COMMAND GETKEYS | `a0484e2` |
| Keyspace hooks | Stream relocation, DUMP and RESTORE | Family fixtures and P0 regression gate |

The [compatibility report](../../compatibility/streams.md) records the verified forms and typed reply differences. Kvrocks is the sole reference for XLEN with an ID and direction. Redis 7.2.17 has all nine command names. The implementation preserves the full unsigned ID order, rejects overflow before mutation, and deduplicates XDEL IDs. The two pins differ on the XREAD RESP3 shape, LIMIT and approximate trim, XSETID's missing-key form and bounds, and XINFO metadata. The fixture asserts those differences individually.

## Storage and wave 3

Root tag 9 stores the live count, last-generated ID, maximum deleted ID and entries-added count beside the existing deadline and generation. Format 6 is committed with the first stream root. The format record retains both JSON and stream requirements alongside the namespace-epoch marker. A reader that lacks any required layout rejects the store. Root and entry writes use the ordered engine transaction, and entry scans use the transaction's active epoch. Entry rows use a generation-scoped component beginning with `e` followed by the 16-byte big-endian ID. Values store length-prefixed field/value pairs in input order. No separate reverse index is required.

The next wave can use generation-scoped components with distinct discriminators for group records, consumer records and pending entries. A group record can store a row version, the binary group name in its key, a 16-byte last-delivered ID, and counters or an entries-read sentinel in its value. The generation prefix already identifies the stream, and the `e` subprefix keeps these rows out of ordinary entry ranges. Group creation, delivery bookkeeping and acknowledgement can update their own rows in the same transaction. Missing group records mean the stream has no groups. An optional group summary can be a separate component if constant-time group counts are needed. This leaves the existing stream root and entry encoding intact. Reclaiming the generation removes the entry and group rows under the same prefix.

The server handles relocation across scopes and exchanges stream DUMP and RESTORE payloads with Redis 7.2.17. Kvrocks 2.17.0 supports relocation and rejects stream DUMP and RESTORE. Portable restore rejects consumer groups before writing rows or replacing an existing key.

Stream import explicitly fails preflight through the existing unsupported-type path, before writing destination keys. Preserving stream metadata across endpoints requires agreement on XSETID behavior for empty streams and on deletion history. The P0 migration fixture verifies the rejection and independently verifies 1,000 supported keys before and after SIGKILL.

## Shared changes

- `739080e` registers the family, routes ordered execution, adds the reserved codec tag and marker, and adds stream introspection and reclamation. It uses the shared format manifest so the first stream write activates format 6 alongside any existing layouts.
- `9c26a3b` reuses the entry discriminator in the storage scan.
- `9a4fb4a` adds the stream dispatch arms to the existing keyspace copy, dump and restore hooks and reuses the RDB checksum, decompression and listpack reader.

## Validation

- The stream fixture ran in RESP2 and RESP3 against both pins and checked direct commands, pipelining, WATCH and EXEC, binary data, missing and wrong-type keys, generational reuse, and recovery after SIGKILL.
- Limit probes checked the 4,096-entry boundary, aggregate limits across XREAD streams, and zero writes after failed append-trim and delete requests. The Rust storage test verifies the format transition, coexistence with namespace epochs, and paged reclamation while a replacement stream remains live.
- The portable fixture verified both directions against Redis, the pinned Kvrocks rejection, older empty-stream payloads, deadlines, cross-database COPY, overflow-safe IDs, and atomic rejection of bad checksums, grouped streams and oversized values.
- Each merge unit passed P0 before the lock and again after rebasing onto main under the lock. P0 covers format, strict Clippy, Rust tests, local wire and client checks, TLS, backup and format rollback, migration preflight and recovery, and the pinned Linux ARM64 LunaTV rehearsal.
- The pre-stream binary at `bde0832` opened the original JSON and epoch layouts, rejected the acknowledged stream layout after SIGKILL, and the current binary reopened all three values.
- Run the family fixture with `PYTHONPATH=scripts python3 -m wire_checks.streams`. Local transcripts and the tested heads are in `target/parity-streams/`.

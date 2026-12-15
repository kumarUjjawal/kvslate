# Streams

References are the pinned Kvrocks 2.17.0 and Redis 7.2.17 images. The fixture compares typed RESP2 and RESP3 replies. Redis 7.2.17 has basic XLEN, and Kvrocks is the sole reference for XLEN with an ID and direction.

| Command | Verified forms | Reference differences |
| --- | --- | --- |
| XADD | Explicit IDs, a millisecond alone, `<milliseconds>-*`, `*`, NOMKSTREAM, multiple binary field/value pairs including duplicate and empty fields. Works with MAXLEN and MINID before the ID. | Kvslate rejects ID exhaustion without writes, as Redis does. Kvrocks can wrap the maximum ID to `0-0` and loses maximum-millisecond entries from range reads. Wrong-type and runtime ID errors omit Kvrocks' `Invalid argument:` wrapper. |
| XRANGE, XREVRANGE | Closed and exclusive endpoints, `-` and `+`, default sequences for partial IDs, COUNT and empty results. | COUNT 0 returns a RESP2 bulk null as Kvrocks does. Redis sends a RESP2 null array and treats negative counts as zero. Exclusive bounds at the ends of the ID domain yield an empty range when impossible. |
| XLEN | Whole-stream length, entries strictly after an ID with the default direction or `+`, and strictly before with `-`. | The ID/direction forms are Kvrocks extensions. |
| XTRIM, XADD with trim | MAXLEN and MINID, implicit exact, `=`, `~`, and `LIMIT n` with `~`. | Without LIMIT, `~` removes eligible rows individually as Kvrocks does. Redis removes whole listpack nodes under `~` and can retain extra entries. Kvrocks rejects LIMIT even with `~`. Kvslate treats a positive LIMIT as a cap on entries removed and LIMIT 0 as no client cap. The server work limit applies in both cases. |
| XDEL | Existing and absent IDs, multiple IDs, duplicates, binary stream keys and missing streams. The empty stream retains its metadata and expiry. | A duplicate ID removes and counts one entry, as in Redis. Kvrocks counts the same deletion twice in a single command. |
| XSETID | Set the last generated ID, ENTRIESADDED and MAXDELETEDID, separately or together. A missing key can be created as an empty stream with both nonzero metadata options. | The empty-stream creation form is a Kvrocks extension. Redis requires a stream to exist. Kvslate enforces both the existing max-deleted bound (Redis) and the last generated ID bound on a nonempty stream (Kvrocks). |
| XINFO STREAM | Basic metadata and first/last entries, FULL, FULL COUNT n, FULL COUNT 0, and empty and missing streams. | The RESP2 list and RESP3 map match the Kvrocks fields. Redis additionally reports radix-tree and group fields. Kvslate keeps max-deleted-entry-id monotonic across trims, while Kvrocks can replace it with a smaller trim boundary and Redis leaves it unchanged by trimming. |
| XREAD | Nonblocking reads, one or more streams, duplicate keys, per-stream COUNT, exclusive cursors, partial IDs and `$`. COMMAND GETKEYS reports all stream keys. | RESP2 and RESP3 stream results are ordered arrays of key/entry-list pairs as in Kvrocks. Redis sends a RESP3 map. COUNT 0 returns a null result and a negative count returns an error as in Kvrocks. Redis treats both as an uncapped read. A `$` source is skipped as in Kvrocks, including wrong-type keys. |

XREAD applies one work and reply budget across the entire request. It returns a null when no stream has data and an error when the requested result exceeds the budget. BLOCK and consumer groups are scheduled for wave 3.

XREVRANGE inside EXEC sees a preceding XTRIM in the same transaction, matching Redis. The pinned Kvrocks instance still returned the trimmed entry in that transaction. Kvslate returns the standard WRONGTYPE reply. The pinned Kvrocks instance wraps stream type errors with `ERR Invalid argument:`.

## Limits and storage

The stream root survives deletion or trimming of the last entry and retains the ID high-water mark. A range or ID-constrained count that exceeds the work ceiling returns an error. To read a large stream, use COUNT and resume at an exclusive endpoint. An oversized reply returns an error. An oversized trim returns an error before staging deletions or the append. At most 4,096 entry mutations are allowed per command, including the new entry for XADD. Trim and ID-constrained length also have a cumulative scan byte budget. Redis and Kvrocks have their own work and reply limits.

Format 6 activates in the same transaction as the first stream root. The format record retains activated layouts, including JSON and namespace epochs, so each reader can reject a layout it does not recognize. Stream import is rejected at preflight. The importer checks TYPE before copying and reports streams among the unsupported types.

## Keyspace hooks

COPY, RENAME and cross-database COPY preserve binary entries, order, stream counters, last-generated ID, maximum deleted ID and absolute expiry. The generation relocation hook also serves RENAMENX, MOVE and MOVEX.

DUMP emits a Redis version 11 stream payload with one listpack per live entry. Redis 7.2.17 accepts it. RESTORE reads Redis stream RDB types 15, 19 and 21 for streams without groups, including compressed listpacks, deleted entries, full-width IDs and empty streams. Version 9 lacks the newer stream counters. Its empty-stream first-entry sentinel is normalized to `0-0`. The pinned Kvrocks image supports stream relocation and rejects stream DUMP and RESTORE.

The keyspace work limits apply to relocation and portable serialization. RESTORE checks the checksum, entry ordering, declared counts and group count before staging any state. A stream payload with consumer groups returns an explicit error before REPLACE. Stream migration via the separate importer continues to reject streams at preflight.

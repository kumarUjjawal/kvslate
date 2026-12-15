# Streams

| Commands | Options and replies |
| --- | --- |
| `XADD` | Accepts `*`, a millisecond value, `milliseconds-*`, or a full ID. Accepts `NOMKSTREAM` and the trim options below before the ID. |
| `XRANGE`, `XREVRANGE` | Accept inclusive or exclusive endpoints, `-`, `+`, partial IDs, and `COUNT n`. |
| `XLEN key [id [+\|-]]` | Counts the full stream or entries strictly after or before the ID. The default direction is after. |
| `XTRIM`, `XADD` trim | Accept `MAXLEN` or `MINID`, exact `=` or approximate `~`, and `LIMIT n` with `~`. A zero limit applies the server limit. |
| `XDEL` | Removes entries by ID. Counts each removed ID once. |
| `XSETID` | Sets the last ID. Accepts `ENTRIESADDED` and `MAXDELETEDID`. With both metadata values nonzero, it can create an empty stream. |
| `XINFO STREAM key [FULL [COUNT n]]` | Reports stream metadata. `FULL` includes entries. `COUNT 0` requests all entries within the work limit. |
| `XREAD [COUNT n] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]` | Reads after the given IDs. `BLOCK 0` waits indefinitely. For a blocking read, `$` captures the last generated ID once. |

A stream keeps its ID metadata and deadline after deletion of its last entry.
Inside `EXEC`, `XREAD BLOCK` reads staged data without waiting.
Multiple blocked readers can receive the same entry.

## Consumer groups

| Commands | Options and replies |
| --- | --- |
| `XGROUP CREATE`, `SETID`, `DESTROY` | Create, reposition, or remove a group. `CREATE` and `SETID` accept an ID or `$` and optional `ENTRIESREAD`. `CREATE` also accepts `MKSTREAM`. |
| `XGROUP CREATECONSUMER`, `DELCONSUMER`, `HELP` | Add or remove a consumer, or list group options. |
| `XREADGROUP GROUP group consumer [options] STREAMS key [key ...] id [id ...]` | Use `>` for new entries or an ID for the consumer's pending entries. Accepts `COUNT`, `BLOCK`, and `NOACK`. |
| `XACK` | Acknowledges pending IDs and returns the count removed. |
| `XPENDING` | Reports a summary or a range with `[IDLE ms] start end count [consumer]`. |
| `XCLAIM` | Claims selected IDs. Accepts `IDLE`, `TIME`, `RETRYCOUNT`, `FORCE`, `JUSTID`, and `LASTID`. |
| `XAUTOCLAIM` | Claims from a start ID. Accepts `COUNT` and `JUSTID`. Returns a next ID, claims, and deleted IDs. |
| `XINFO GROUPS`, `CONSUMERS`, `HELP` | Reports group state, consumer state, or help. |

`XREADGROUP` blocks only when all IDs are `>`. Its reply uses ordered stream/entry-list pairs in both protocols.
Redis returns a map in RESP3. Kvslate persists group state, consumers, and pending deliveries.
Each stream can have 32 groups. Each group can have 64 consumers and 1,024 pending entries.
Group and consumer names can use up to 128 bytes.

## Limits and Redis differences

- `XREAD` returns ordered stream/entry-list pairs in both protocols. Redis returns a map in RESP3.
- Nonblocking `XREAD` skips a source with `$`. `COUNT 0` returns null and negative counts return an error.
- `XRANGE COUNT 0` and `XREVRANGE COUNT 0` return RESP2 bulk null. Redis returns a null array.
- The `XLEN` ID and direction options and missing-key creation by `XSETID` extend Redis 7.2.
- Approximate trim removes eligible entries individually. Redis can retain extra entries at listpack boundaries.
- A command can mutate up to 4,096 entries. Range reads and trims also have byte and work limits.
- Blocking reads can wait on up to 32 streams. The aggregate work and reply limits apply to the full request.

## Portable values

Relocation preserves entries, stream metadata, consumer groups, and the deadline.
`DUMP` writes an RDB version 11 stream value. `RESTORE` accepts Redis stream encodings 15, 19, and 21 without consumer groups.
`DUMP` rejects streams with consumer groups. The logical importer rejects streams.

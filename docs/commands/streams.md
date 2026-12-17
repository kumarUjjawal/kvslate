# Streams

| Commands | Options and replies |
| --- | --- |
| `XADD` | Accepts `*`, a millisecond value, `milliseconds-*`, or a full ID. Accepts `NOMKSTREAM` and the `XTRIM` trim options before the ID. |
| `XRANGE`, `XREVRANGE` | Accept inclusive or exclusive endpoints, `-`, `+`, partial IDs, and `COUNT n`. |
| `XLEN key [id [+\|-]]` | Returns the count of the full stream, or of the entries strictly after or before the ID. The default direction is after. |
| `XTRIM`, `XADD` trim | Accept `MAXLEN` or `MINID`, exact `=` or approximate `~`, and `LIMIT n` with `~`. A zero limit applies the server limit. |
| `XDEL` | Removes entries by ID. Counts each removed ID one time. |
| `XSETID` | Sets the last ID. Accepts `ENTRIESADDED` and `MAXDELETEDID`. If the two metadata values are nonzero, it can create an empty stream. |
| `XINFO STREAM key [FULL [COUNT n]]` | Returns stream metadata. `FULL` includes entries. `COUNT 0` requests all entries within the work limit. |
| `XREAD [COUNT n] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]` | Reads after the given IDs. `BLOCK 0` waits without a time limit. For a blocking read, `$` captures the last generated ID one time. |

After deletion of its last entry, a stream keeps its ID metadata and its deadline.
Inside `EXEC`, `XREAD BLOCK` reads staged data and does not wait.
Multiple blocked readers can receive the same entry.

## Consumer groups

| Commands | Options and replies |
| --- | --- |
| `XGROUP CREATE`, `SETID`, `DESTROY` | Create, reposition, or remove a group. `CREATE` and `SETID` accept an ID or `$` and optional `ENTRIESREAD`. `CREATE` also accepts `MKSTREAM`. |
| `XGROUP CREATECONSUMER`, `DELCONSUMER`, `HELP` | Add or remove a consumer, or list group options. |
| `XREADGROUP GROUP group consumer [options] STREAMS key [key ...] id [id ...]` | `>` reads new entries. An ID reads the pending entries of the consumer. Accepts `COUNT`, `BLOCK`, and `NOACK`. |
| `XACK` | Acknowledges pending IDs. Returns the count of removed IDs. |
| `XPENDING` | Returns a summary, or a range with `[IDLE ms] start end count [consumer]`. |
| `XCLAIM` | Claims selected IDs. Accepts `IDLE`, `TIME`, `RETRYCOUNT`, `FORCE`, `JUSTID`, and `LASTID`. |
| `XAUTOCLAIM` | Claims from a start ID. Accepts `COUNT` and `JUSTID`. Returns a next ID, claims, and deleted IDs. |
| `XINFO GROUPS`, `CONSUMERS`, `HELP` | Return group state, consumer state, or help. |

If one ID is not `>`, `XREADGROUP` does not block.
Its reply uses ordered stream/entry-list pairs in both protocols. Redis returns a map in RESP3.
Kvslate persists group state, consumers, and pending deliveries.

Each stream can have 32 groups. Each group can have 64 consumers and 1,024 pending entries.
Group and consumer names can use up to 128 bytes.

## Limits and Redis differences

- `XREAD` returns ordered stream/entry-list pairs in both protocols. Redis returns a map in RESP3.
- Nonblocking `XREAD` skips a source with `$`. `COUNT 0` returns null. A negative count returns an error.
- `XRANGE COUNT 0` and `XREVRANGE COUNT 0` return RESP2 bulk null. Redis returns a null array.
- The ID option and the direction option of `XLEN` extend Redis 7.2. Missing-key creation by `XSETID` also extends Redis 7.2.
- Approximate trim removes eligible entries individually. Redis can retain extra entries at listpack boundaries.
- For direct `XRANGE` and `XREVRANGE`, the [collection snapshot limits](../architecture.md#limits) apply.
- A stream command can mutate up to 4,096 entries. Trims also have a byte limit.
- Blocking reads can wait on up to 32 streams. The aggregate work and reply limits apply to the full request.

## Portable values

Relocation preserves entries, stream metadata, consumer groups, and the deadline.
`DUMP` writes a stream value of RDB version 11. `RESTORE` accepts Redis stream encodings 15, 19, and 21 without consumer groups.
`DUMP` rejects streams with consumer groups. The logical importer rejects streams.

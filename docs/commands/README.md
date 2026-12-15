# Commands

Kvslate accepts a subset of Redis 7.2 commands and additional commands.
Use `COMMAND` to get the supported names from the running server.

| Family | Work |
| --- | --- |
| [Strings](strings.md) | Binary strings, arithmetic, compare-and-set, bitmaps, and HyperLogLog |
| [Keys](keys.md) | Expiry, key movement, portable values, and namespaces |
| [Scans](scans.md) | Key and collection cursors, patterns, and page limits |
| [Hashes](hashes.md) | Fields, arithmetic, and field expiry |
| [Lists](lists.md) | Indexed edits, moves, blocking pops, and sort |
| [Sets](sets.md) | Membership, samples, and set algebra |
| [Sorted sets](zsets.md) | Scores, ranges, blocking pops, and geographic search |
| [Streams](streams.md) | Append, trim, blocking reads, and consumer groups |
| [Connection and administration](connection.md) | Authentication, client control, transactions, and diagnostics |
| [Pub/Sub](pubsub.md) | Channel and pattern subscriptions and messages |
| [JSON](json.md) | Documents and JSONPath operations |
| [Bloom filters](bloom.md) | Probabilistic membership |
| [Sorted integers](sortedint.md) | Unsigned integer sets and ranges |
| [T-digest](tdigest.md) | Approximate distributions |
| [Time series](timeseries.md) | Timestamped samples, filters, and aggregation |

## Common client rules

Connections start in RESP2. Use `HELLO 3` to select RESP3.
Send each request as an array of bulk strings. Arguments can contain binary data.
A `TRYAGAIN` reply means Kvslate rejected the request before execution. The client can retry it.
If the connection closes before the reply, the outcome can be unknown.

See the [architecture](../architecture.md) for durability, [limits](../architecture.md#limits), and recovery.

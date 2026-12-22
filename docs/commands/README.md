# Commands

Kvslate accepts a subset of Redis 7.2 commands and additional commands.
To get the supported names from the server, send `COMMAND`.

| Family | Work |
| --- | --- |
| [Strings](strings.md) | Binary strings, arithmetic, compare-and-set, bitmaps, and HyperLogLog |
| [Keys](keys.md) | Expiry, key movement, portable values, and namespaces |
| [Scans](scans.md) | Key and collection cursors, patterns, and page limits |
| [Hashes](hashes.md) | Fields, arithmetic, and field expiry |
| [Lists](lists.md) | Indexed edits, moves, sort, and blocking pops |
| [Sets](sets.md) | Membership, samples, and set algebra |
| [Sorted sets](zsets.md) | Scores, ranges, geographic search, and blocking pops |
| [Streams](streams.md) | Append, trim, consumer groups, and blocking reads |
| [Connection and administration](connection.md) | Authentication, client control, transactions, and diagnostics |
| [Cluster](cluster.md) | Slot routing, discovery, slot transfers, shard replicas, and sharded Pub/Sub |
| [Replication](replication.md) | Read-only replicas, acknowledgments, and supervised promotion |
| [Failover](failover.md) | A supervisor that replaces a failed standalone writer or primaries in a fixed cluster topology |
| [Pub/Sub](pubsub.md) | Channel and pattern subscriptions and messages |
| [Lua scripting](scripting.md) | Atomic scripts and durable function libraries |
| [Search](search.md) | TAG and NUMERIC queries over hashes and JSON documents |
| [JSON](json.md) | Documents and JSONPath operations |
| [Bloom filters](bloom.md) | Probabilistic membership |
| [Sorted integers](sortedint.md) | Unsigned integer sets and ranges |
| [T-digest](tdigest.md) | Approximate distributions |
| [Time series](timeseries.md) | Timestamped samples, filters, and aggregation |

Kvslate omits some commands because they operate on a local storage engine.
These commands are `APPLYBATCH`, `COMPACT`, `DEBUG`, `DIGEST`, `DISK`, `FLUSHBACKUP`, `FLUSHBLOCKCACHE`, `FLUSHMEMTABLE`, `KMETADATA`, `KPROFILE`, `PERFLOG`, `POLLUPDATES`, `RDB`, `SST`, `_DB_NAME`, `_FETCH_FILE`, and `_FETCH_META`.

## Common client rules

Connections start in RESP2. To select RESP3, send `HELLO 3`.
Send each request as an array of bulk strings. Arguments can contain binary data.

A `TRYAGAIN` reply means that Kvslate rejected the request before execution. The client can retry it.
If the connection closes before the reply, the outcome can be unknown.

The [architecture](../architecture.md) page describes durability, [limits](../architecture.md#limits), and recovery.

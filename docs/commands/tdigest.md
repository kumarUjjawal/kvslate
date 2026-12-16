# T-digest

Kvslate provides these t-digest commands for approximate distributions. RedisBloom also provides commands with these names.
Redis 7.2 without modules has no t-digest commands.

| Commands | Options and replies |
| --- | --- |
| `TDIGEST.CREATE key [COMPRESSION n]` | Creates a sketch. The compression range is 1 to 1,000. The default is 100. |
| `TDIGEST.ADD`, `TDIGEST.RESET` | Add finite observations or clear the sketch. Reset keeps the compression and the deadline. |
| `TDIGEST.INFO` | Returns sketch counters as a RESP2 flat array or a RESP3 map. |
| `TDIGEST.MIN`, `TDIGEST.MAX` | Return exact endpoints as bulk decimals. For an empty sketch, return bulk `nan`. |
| `TDIGEST.QUANTILE`, `TDIGEST.TRIMMED_MEAN` | Accept fractions from 0 to 1. Quantile takes one or more fractions. Trimmed mean takes two ordered cutoffs and returns one result. |
| `TDIGEST.CDF` | Estimates the fraction that is less than or equal to each value. |
| `TDIGEST.RANK`, `TDIGEST.REVRANK` | Return estimates as integer ranks in request order. |
| `TDIGEST.BYRANK`, `TDIGEST.BYREVRANK` | Estimate values at nonnegative ranks. A rank that is out of range can return infinity. |
| `TDIGEST.MERGE destination numkeys source [source ...] [options]` | Accepts `COMPRESSION n` and `OVERRIDE`. Without `OVERRIDE`, the merge includes the existing destination. |

Quantile and trimmed mean return bulk decimals in both protocols.
CDF and by-rank return bulk decimals in RESP2 and doubles in RESP3.
Estimates depend on compression and merge order.

A command can process up to 4,096 sketch nodes and source references.
The maximum total weight is 2,147,483,647. The temporary data and reply limits also apply.

`TYPE` returns `TDIS-TYPE`. Relocation preserves the full sketch and the deadline.
`DUMP` and `RESTORE` use the module type `KvslateTD` of Kvslate RDB version 11.
You can use this payload between Kvslate stores. The logical importer rejects t-digests.

# Time series

Kvslate provides these commands for timestamped samples. RedisTimeSeries also provides commands with these names.
Redis 7.2 without modules has no time-series commands.

| Commands | Options and replies |
| --- | --- |
| `TS.CREATE`, `TS.ALTER` | Accept `RETENTION`, `CHUNK_SIZE`, `DUPLICATE_POLICY`, and `LABELS`. `TS.CREATE` also accepts `ENCODING COMPRESSED\|UNCOMPRESSED`. |
| `TS.ADD` | Takes a millisecond timestamp or `*` and a value. Accepts creation options and `ON_DUPLICATE`. |
| `TS.INCRBY`, `TS.DECRBY` | Apply a change at the newest or a later timestamp. Accept `TIMESTAMP` and creation options. |
| `TS.MADD` | Writes key, timestamp, and value triplets to existing series. Returns one result per triplet. |
| `TS.GET`, `TS.INFO` | Read the newest sample or series metadata. `GET` accepts `LATEST`. `INFO DEBUG` returns the same fields as `INFO`. |
| `TS.DEL` | Deletes an inclusive time range and updates affected downsample buckets. An empty series keeps its settings. |
| `TS.RANGE`, `TS.REVRANGE` | Read inclusive time ranges. Accept the range options below. |
| `TS.QUERYINDEX` | Lists series that match label predicates. |
| `TS.MGET` | Returns samples for series that match `FILTER` predicates. Accepts `LATEST`, `WITHLABELS`, and `SELECTED_LABELS`. |
| `TS.MRANGE`, `TS.MREVRANGE` | Combine range and label options. Accept `GROUPBY label REDUCE reducer`. |
| `TS.CREATERULE source destination AGGREGATION function width [align]` | Adds a rule between existing series. A source write and its generated samples commit together. |

Duplicate policies are `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, and `SUM`.
Range options include `LATEST`, `COUNT`, `FILTER_BY_TS`, `FILTER_BY_VALUE`, `AGGREGATION`, `ALIGN`, `BUCKETTIMESTAMP`, and `EMPTY`.
Aggregators are `AVG`, `SUM`, `MIN`, `MAX`, `RANGE`, `COUNT`, `FIRST`, `LAST`, `STD.P`, `STD.S`, `VAR.P`, and `VAR.S`.
Reducers accept the same names except `FIRST` and `LAST`. Label filters support equality, exclusion, existence, and value lists.
A filter needs at least one positive matcher. Sample values use double frames in both protocols.

## Limits and portable values

- Timestamps range from zero to the signed 64-bit maximum. Values must be finite binary64 numbers.
- A series can hold 4,096 samples, 64 labels, and 32 KiB of label data.
- Retention hides older samples. Increasing retention can expose only samples that still exist.
- Label queries scan live roots. Unrelated keys count toward the scan budget. Empty buckets also count toward the work limit.
- A series can have up to 16 outgoing rules and 32 KiB of rule link keys. Replacing an endpoint cannot attach its old rules to the new value.
- Relocation preserves samples, labels, settings, and deadlines. It detaches rule links.
- `DUMP` and `RESTORE` use the Kvslate RDB version 11 module type `KvslateTS`. The payload excludes rule links. The logical importer rejects time series.

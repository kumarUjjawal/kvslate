# Time series

Kvslate provides these commands for timestamped samples. RedisTimeSeries also provides commands with these names.
Redis 7.2 without modules has no time-series commands.

| Commands | Options and replies |
| --- | --- |
| `TS.CREATE`, `TS.ALTER` | Accept `RETENTION`, `CHUNK_SIZE`, `DUPLICATE_POLICY`, and `LABELS`. `TS.CREATE` also accepts `ENCODING COMPRESSED\|UNCOMPRESSED`. |
| `TS.ADD` | Takes a millisecond timestamp or `*`, and then a value. Accepts creation options and `ON_DUPLICATE`. |
| `TS.INCRBY`, `TS.DECRBY` | Apply a change at the newest timestamp or at a later timestamp. Accept `TIMESTAMP` and creation options. |
| `TS.MADD` | Writes triplets of key, timestamp, and value to existing series. Returns one result for each triplet. |
| `TS.GET`, `TS.INFO` | Read the newest sample or the series metadata. `GET` accepts `LATEST`. `INFO DEBUG` returns the same fields as `INFO`. |
| `TS.DEL` | Deletes an inclusive time range and updates the affected downsample buckets. An empty series keeps its settings. |
| `TS.RANGE`, `TS.REVRANGE` | Read inclusive time ranges. Accept the range options that come after this table. |
| `TS.QUERYINDEX` | Returns the series that match label predicates. |
| `TS.MGET` | Returns samples for series that match `FILTER` predicates. Accepts `LATEST`, `WITHLABELS`, and `SELECTED_LABELS`. |
| `TS.MRANGE`, `TS.MREVRANGE` | Combine range and label options. Accept `GROUPBY label REDUCE reducer`. |
| `TS.CREATERULE source destination AGGREGATION function width [align]` | Adds a rule between existing series. A source write and its generated samples commit together. |

The duplicate policies are `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, and `SUM`.
The range options include `LATEST`, `COUNT`, `FILTER_BY_TS`, `FILTER_BY_VALUE`, `AGGREGATION`, `ALIGN`, `BUCKETTIMESTAMP`, and `EMPTY`.
The aggregators are `AVG`, `SUM`, `MIN`, `MAX`, `RANGE`, `COUNT`, `FIRST`, `LAST`, `STD.P`, `STD.S`, `VAR.P`, and `VAR.S`.
Reducers accept the same names except `FIRST` and `LAST`.

Label filters support equality, exclusion, existence, and value lists.
A filter must have at least one positive matcher. Sample values use double frames in both protocols.

## Limits and portable values

- Timestamps range from zero to the signed 64-bit maximum. Values must be finite binary64 numbers.
- A series can hold 4,096 samples, 64 labels, and 32 KiB of label data.
- Retention hides older samples. If you increase retention, only the samples that still exist can become visible.
- Label queries scan live roots. Unrelated keys count toward the scan limit. Empty buckets also count toward the work limit.
- A series can have up to 16 outgoing rules and 32 KiB of rule link keys. If a new value replaces an endpoint, the old rules of the endpoint cannot attach to the new value.
- Relocation preserves samples, labels, settings, and deadlines. It detaches rule links.
- `DUMP` and `RESTORE` use the module type `KvslateTS` of Kvslate RDB version 11. The payload does not include rule links. The logical importer rejects time series.

# Time-series compatibility

All 16 commands use [Kvrocks 2.17.0](https://github.com/apache/kvrocks/blob/v2.17.0/src/commands/cmd_timeseries.cc) as the behavioral reference. The stock Redis 7.2.17 fixture reports all 16 names absent.

| Command | Verified forms |
| --- | --- |
| TS.CREATE | Default and explicit retention, compressed and uncompressed storage, positive chunk size, duplicate policy, binary labels and duplicate keys. |
| TS.ALTER | Replace labels, change retention and duplicate policy, clear retention and expose samples that remain stored. |
| TS.ADD | Exact timestamps and `*`, creation options, out-of-order samples, inclusive retention boundary, and all six duplicate policies. |
| TS.INCRBY and TS.DECRBY | Automatic creation, explicit or generated timestamp, same-timestamp updates, and rejection of older timestamps. |
| TS.MADD | Ordered reply per triplet, repeated keys, out-of-order input, missing or wrong-type targets and staged writes under EXEC. |
| TS.GET | Empty or one-sample arrays, including `LATEST`. |
| TS.INFO | Flat field/value array, sorted labels, sample bounds, retention, chunk settings, duplicate policy, rule source and rule definitions. `DEBUG` returns the same fields as the plain form. |
| TS.DEL | Inclusive timestamp ranges, open endpoints, empty or reversed ranges, and deletion of affected downsample buckets. Deleting all samples preserves the series. |
| TS.RANGE and TS.REVRANGE | Inclusive bounds, `COUNT`, `LATEST`, timestamp and value filters, aggregation, numerical and endpoint alignment, bucket timestamps and empty buckets. The pin selects the forward `COUNT` window before reversing. |
| TS.QUERYINDEX | Label equality, exclusion and existence predicates, value lists, positive matcher requirement and binary labels. |
| TS.MGET | Filters, `WITHLABELS`, `SELECTED_LABELS` and `LATEST`. Empty matching series are included. |
| TS.MRANGE and TS.MREVRANGE | Filtered series in key order, range options, selected labels, per-series aggregation, grouping and reducers. Reversal applies within each series or group. |
| TS.CREATERULE | Both endpoint keys, optional alignment, SUM and AVG, duplicate rule definitions, missing or ineligible endpoints, source updates and deletes, expired or recreated endpoints and pipeline/EXEC execution. |

Most differential replies compare exactly. Numeric samples and aggregations compare as typed doubles with a relative and absolute tolerance of `1e-13`. The wire fixture checks that the pin uses double frames for sample values and null frames for absent label values or rule sources in both RESP2 and RESP3. Kvslate uses its standard null array for an aborted RESP2 EXEC, where Kvrocks sends a null bulk string.

## Limits and differences

- Kvslate preserves a live key of another type when TS.CREATE, TS.ADD, TS.INCRBY or TS.DECRBY targets it. The pin can replace that value. TS.MADD preserves per-item errors while rejecting a command that would exceed the work budget before staging any writes.
- Samples are finite binary64 values at nonnegative timestamps through signed 64-bit maximum. Kvrocks accepts non-finite samples and unsigned timestamps beyond that cap. Kvslate rejects malformed, unsupported options and zero chunk size. Kvrocks ignores some unrecognized options and accepts zero chunk size during creation.
- A series can store up to 4,096 samples, 64 labels and 32 KiB of label data. Retention first hides older samples from reads. A series at capacity can free space by dropping samples outside its retention window. Increasing or clearing retention can only recover samples that are still stored.
- `TS.INFO` estimates `chunkCount` and `totalSamples` from the local payload and the configured chunk size. The pin uses its physical chunk count, which can differ after chunk splits, retention cleanup or changing chunk size. `MEMORY USAGE` measures Kvslate's inline root. Both formats use a versioned payload. Compressed series store timestamp deltas and XOR deltas of the value bits.
- Label queries scan live roots in the current scope under the existing row, byte and reply budgets. A query can reach its budget in a scope with many unrelated keys. An empty bucket expansion also stops at the work limit. Kvslate produces NaN for an empty LAST bucket.
- A series can have up to 16 outgoing rules and 32 KiB of link keys. Rule changes and generated samples commit with the source mutation. Endpoint tokens prevent deleting, expiring or replacing a key from reattaching an old rule to a new value. Rules honor the closed-bucket behavior tested against the pin. Compaction work and projected downstream writes are checked before any affected roots are staged.
- COPY, RENAME and scoped relocation preserve samples, labels, settings and deadlines. Time-series values are relocated independently of rule links, matching the pin's observed COPY and RENAME behavior. DUMP and RESTORE use the CRC64-protected RDB v11 `KvslateTS` module payload for exact local exchange. It excludes rule links from restored series. Kvrocks rejects TS DUMP, and both pinned servers reject restoring this module payload. Logical migration rejects time series at preflight, including from a reopened Kvslate instance.
- The first successful write activates marker 8 with root tag 11 in the same transaction. TS roots are inline. Generic deletion and expiry remove the root, and namespace epoch retirement reclaims the scoped rows.

Run `PYTHONPATH=scripts python3 -m wire_checks.timeseries` after building the debug binaries. Set `KVSLATE_TS_BASELINE` to a pre-TS daemon to check old-reader rejection and rollback.

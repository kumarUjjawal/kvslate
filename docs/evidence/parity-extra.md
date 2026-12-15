# Kvrocks parity lane E

Lane E covers all 14 TDIGEST and all 16 TS names in the Kvrocks 2.17.0 inventory. Stock Redis 7.2.17 advertises none of them.

| Group | Delivered commands and hooks |
| --- | --- |
| T-digest | ADD, BYRANK, BYREVRANK, CDF, CREATE, INFO, MAX, MERGE, MIN, QUANTILE, RANK, RESET, REVRANK and TRIMMED_MEAN. The group reached main at `8b81152`. |
| Time series | ADD, ALTER, CREATE, CREATERULE, DECRBY, DEL, GET, INCRBY, INFO, MADD, MGET, MRANGE, MREVRANGE, QUERYINDEX, RANGE and REVRANGE. |
| Keyspace hooks | COPY, RENAME, scoped relocation and local DUMP/RESTORE for both types. Local module payloads preserve sketch state or time-series samples, settings and labels. Time-series copies and portable records are independent of cross-key compaction rules. |

The [TDIGEST report](../../compatibility/tdigest.md) lists the verified estimates, bounds and reply differences. The [time-series report](../../compatibility/timeseries.md) lists the verified syntax, retention, label queries, range options and compaction behavior. Both reports describe the deliberate differences from Kvrocks and the work limits.

Kvrocks supports copying both types and rejects DUMP for them. Both references reject restoring the local RDB v11 module payloads. The logical importer rejects both types at preflight. The fixtures verify that a rejected import leaves the destination empty.

## Storage and shared changes

- T-digest uses tag 10 and marker 7. The shared commit “Wire TDIGEST dispatch and activate storage format 7 atomically” routes the family through the ordered executor, encodes the value, and keeps the layout markers compatible with namespace epochs and JSON. It also adds shared numeric reply encoding and inline OBJECT/MEMORY support.
- Time series uses tag 11 and marker 8. “Wire time-series dispatch and activate format 8 atomically” connects the family registry, RESP replies, root codec, format reader and OBJECT/MEMORY. Inline roots use the existing scoped key and expiry helpers, with no child generations to reclaim. Per-rule endpoint tokens and downstream sample changes are stored in the source command's transaction.
- “Connect t-digest and time-series to the shared portable value hooks” extends `src/keyspace.rs` and adjusts the keyspace fixture's unsupported-value case to use sorted integers.

## Validation

- The pinned family fixtures compare typed replies in RESP2 and RESP3 for direct commands, pipelines and WATCH/EXEC. They exercise errors, binary keys and labels, limits, rollback to a pre-upgrade checkpoint, older-binary format rejection, and acknowledged values and absolute deadlines after SIGKILL.
- The time-series fixture checks compaction on updates and deletions, endpoint recreation and expiry, rules inside EXEC, zero partial writes at the rule work limit, and continued rollup after reopening. It verifies byte-identical local DUMP before and after SIGKILL, scoped COPY, and rejection of bad checksums and malformed value payloads without replacing existing data.
- Both units use `scripts/parity-p0.sh` before the merge lock and again on the final rebased revision. The time-series validation includes 35 active Rust tests, both protocols, keyspace and JSON portability regressions, 1,000 exact migration records before and after SIGKILL, and the unchanged Linux ARM64 LunaTV rehearsal.
- Run the family fixtures with `PYTHONPATH=scripts python3 -m wire_checks.tdigest` and `PYTHONPATH=scripts python3 -m wire_checks.timeseries` after building the debug binaries. Gate logs and qualification and LunaTV reports are under `target/parity-extra/` in the lane worktree.

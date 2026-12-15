# T-digest compatibility

These 14 commands use [Kvrocks 2.17.0](https://github.com/apache/kvrocks/blob/v2.17.0/src/commands/cmd_tdigest.cc) as the wire reference. The pinned stock Redis 7.2.17 image reports all 14 names absent. The fixture compares reply types and values in RESP2 and RESP3. It compares compressed estimates with tolerances because equally weighted centroids can have different tie order.

| Command | Verified forms |
| --- | --- |
| TDIGEST.CREATE | Default compression 100, case-insensitive `COMPRESSION`, explicit compression 1 through 1000, duplicate key, wrong type and malformed options. |
| TDIGEST.ADD | One or several finite observations, duplicate values, negative values, subnormal values, signed zero and malformed numeric data. Returns OK and keeps a bounded pending buffer. |
| TDIGEST.INFO | Eight Kvrocks counters. RESP2 uses a flat array and RESP3 uses a map. Checks empty, buffered, compressed, merged and reset states. |
| TDIGEST.MIN and TDIGEST.MAX | Exact bounds as bulk decimals in both protocols. Empty sketches return the bulk string `nan`. |
| TDIGEST.QUANTILE | Multiple fractions, interpolation, endpoints, rejected fractions for a populated sketch and empty results as bulk `nan`. Results use 17 significant digits in bulk strings in both protocols. |
| TDIGEST.CDF | Multiple and repeated values, values outside the range, infinities and empty results. RESP2 uses bulk decimals and RESP3 uses doubles. |
| TDIGEST.RANK and TDIGEST.REVRANK | Integer arrays for multiple unordered and repeated values, ties, out-of-range values, empty sketches and equivalent numeric arguments with different spellings. |
| TDIGEST.BYRANK and TDIGEST.BYREVRANK | Multiple nonnegative integer indices, order and repeated indices, empty sketches and out-of-range infinities. RESP2 uses bulk decimals and RESP3 uses doubles. |
| TDIGEST.TRIMMED_MEAN | Whole and partial ranges, including fractional cutoffs and invalid or reversed cutoffs. Returns a bulk decimal or `nan` in both protocols. |
| TDIGEST.MERGE | Multiple sources, existing and missing destinations, empty sources, repeated sources, self-merge, explicit `COMPRESSION`, `OVERRIDE`, option order, malformed options and `COMMAND GETKEYS`. |
| TDIGEST.RESET | Empty and populated sketches retain compression and expiry. |

Missing keys return a command error except for create and merge's destination. Wrong-type errors use the pin's wrapped `WRONGTYPE` message. A failed merge keeps all roots and counters intact. A merge with repeated sources counts source observations once per distinct key and repeats its centroid weight, matching the pin. A destination that also appears in the source list contributes its previous sketch a second time when merged without `OVERRIDE`.

## Limits and differences

- Kvslate rejects NaN and infinity as observations before mutating the sketch. Kvrocks accepts them and can produce non-finite centroids and unusable estimates. Kvslate uses finite binary64 decimal input and avoids overflowing interpolation between opposite finite extremes.
- A command may process up to 4,096 sketch nodes and source references. The mutation and temporary-byte ceilings in the ordered executor also apply. Aggregate weight is capped at 2,147,483,647 so integer rank results remain representable under the pin's rank contract. Replies are subject to the server's frame limits. Rejected operations do not compact sources, change expiry or create a destination.
- The deterministic sample fixture verifies rank within 40 observations, quantile within 0.75 sample units, CDF within 0.012, by-rank within 0.8 sample units, and trimmed mean within 0.25 for a seeded 2,600-observation merge. These are fixture tolerances. Extrema are checked exactly.
- Query-triggered compression updates visible INFO counters without invalidating WATCH. Aborted EXEC uses Kvslate's standard RESP2 null array where Kvrocks sends a null bulk string.
- TYPE reports `TDIS-TYPE`. SCAN TYPE accepts that name case-insensitively in Kvslate and requires uppercase in the pin. OBJECT and MEMORY report Kvslate's inline storage representation. The pin returns null for MEMORY USAGE on this type.
- The sketch is a bounded, versioned inline root under tag 10. There are no child rows to reclaim. The first write activates format marker 7 in the same commit. TTL changes, reset, merge and compression keep the absolute deadline of a live destination.
- Logical import rejects `TDIS-TYPE` at preflight. Kvrocks exposes estimates and counters, so a wire extraction cannot recreate the exact pending observations, centroid state and compression history. The fixture verifies the destination stays empty when either pinned Kvrocks or reopened Kvslate is the source.

Run `PYTHONPATH=scripts python3 -m wire_checks.tdigest` after building the debug binaries. Set `KVSLATE_EXTRA_BASELINE` to a pre-TDIGEST daemon to check format rejection after SIGKILL and verify the restored pre-upgrade checkpoint with the old binary. The fixture also checks mixed collection and t-digest roots after reopen, and tests both activation orders for scoped namespace epochs and marker 7.

## Portable values

COPY and scoped relocation preserve the complete sketch, pending samples, compression counters and TTL. DUMP and RESTORE use a CRC64-protected RDB v11 `KvslateTD` module payload with exact local round trips. Kvrocks 2.17.0 supports COPY and RENAME for sketches and rejects DUMP. Both pinned servers reject RESTORE of a `KvslateTD` payload. The family gate verifies local restore, deadline preservation, rejection of malformed records before replacement and byte-for-byte DUMP after SIGKILL. The logical importer still rejects this type at preflight because the Kvrocks wire surface does not expose the exact sketch.

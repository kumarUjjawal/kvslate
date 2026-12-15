# Sorted-integer compatibility

Kvrocks 2.17.0 is the reference for these eight commands. The pinned stock Redis 7.2.17 image reports every command absent through `COMMAND INFO` in RESP2 and RESP3.

| Command | Verified forms and replies in both protocols |
| --- | --- |
| `SIADD` | Adds unsigned 64-bit integers, including zero and values above the signed integer maximum. Accepts decimal leading zeroes. Returns the number of distinct newly inserted integers. |
| `SIREM` | Removes requested integers and returns the number of distinct removed integers. Missing keys and members return zero. Removing the last entry deletes the live key. |
| `SICARD` | Returns the number of members or zero for a missing key. |
| `SIEXISTS` | Returns a request-ordered array of integers, including repeated probes and zeros for a missing key. |
| `SIRANGE` | Increasing unsigned order, zero-based offset, and optional exclusive `CURSOR id`. A zero limit requests all remaining results. Returns bulk decimal strings. |
| `SIREVRANGE` | Decreasing unsigned order with the same offset, limit and cursor rules. |
| `SIRANGEBYVALUE` | Increasing order, inclusive endpoints, exclusive `(` endpoints, `-inf`, `+inf` and optional `LIMIT offset count`. |
| `SIREVRANGEBYVALUE` | Same forms with maximum before minimum and decreasing order. |

Both rank commands skip member zero when the cursor is omitted or zero, as Kvrocks does. A nonzero reverse cursor can include zero. Value ranges include zero when the bounds allow it. For value ranges, a negative LIMIT offset acts as zero, and a nonpositive LIMIT count requests all remaining results. Missing ranges and inverted numeric intervals return empty arrays. Unsigned members and rank arguments reject signs and overflow.

Within a single SIADD or SIREM, the pin can count duplicate IDs multiple times even though it stores one row per integer. This can leave SICARD above the real cardinality. Kvslate counts actual membership changes once. Kvslate rejects incomplete or trailing `CURSOR` and `LIMIT` arguments that the pin can ignore. Wrong-type and arity errors use the standard Kvslate form. The pin wraps wrong type and uses generic arity errors. Both versions invalidate WATCH after a no-op SIADD or SIREM. A watched abort is a RESP2 null array in Kvslate and a null bulk string in Kvrocks.

Sorted integers use unsigned big-endian members in the existing field codec. A bounded scan seeks directly to the requested endpoints in either direction. An operation can visit up to 4,096 rows for ordinary keys, with one extra probe to detect overflow. The command also bounds work by encoded key size and reply bytes. A mutation that exceeds the work limit or contains an invalid integer leaves every member and the deadline intact.

`TYPE` and `SCAN TYPE` use `sortedint`. Kvslate reports the generation encoding through `OBJECT ENCODING` and supports its bounded `MEMORY USAGE` measurement for live rows. The pin exposes internal metadata through `OBJECT DUMP` and returns null for `MEMORY USAGE` on this type. The normal key expiry and retirement path handles field rows, including deletion of the last entry and reuse of a binary key.

The importer rejects `sortedint` at preflight. This slice leaves sorted-integer extraction and write hooks deferred. Rejection is verified on both endpoints with a mixed input before any keys are copied, and again after reopening Kvslate.

The shared integration commit registers the family, adds root tag 8 and format marker 5, and extends the storage field scan and keyspace inspection and reclamation. A lower reserved marker can be activated later without clearing marker 5.

Run `PYTHONPATH=scripts python3 -m wire_checks.sortedint`. Pass `--baseline-binary` with a pre-sorted-integer daemon to verify format rejection.

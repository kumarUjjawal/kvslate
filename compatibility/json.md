# JSON compatibility

The reference is Apache Kvrocks 2.17.0. The pinned Redis 7.2.17 image reports all 25 names as absent via COMMAND INFO in RESP2 and RESP3.

| Command | Forms checked against Kvrocks |
| --- | --- |
| JSON.SET | Root creation and replacement, new nested object fields, wildcard updates, missing root requirement, wrong type, duplicate input fields |
| JSON.GET | Unwrapped document, explicit root, ordered match arrays, multiple paths, indentation, newline, space, missing keys versus JSON null, wrong type, invalid and legacy paths |
| JSON.DEL | Implicit root deletion, missing path and key, union deletion with duplicate selectors, and wrong type |
| JSON.TYPE | Root and nested types, negative index, null, empty selection, missing key, and wrong type |

Kvslate stores a canonical UTF-8 JSON document inline in the root. The root type tag is 6 and the store format advances to at least 3 in the same transaction. With namespace epochs, the combined marker is `[10, 3]` so binaries that only understand epochs still reject the store. Generic TYPE and SCAN TYPE use `json`. Kvrocks TYPE returns `ReJSON-RL`. The inline layout has no child rows or retired generations. OBJECT and MEMORY report Kvslate's inline encoding and measured record bytes.

The JSONPath evaluator supports root, dotted and bracket fields, escaped quoted names, indexes, wildcards, unions, slices, recursive descent, and filters with a concrete relative path and a scalar comparison or existence test. Legacy paths such as `.a` are rejected by the pin. Function expressions, compound filters and other filter expressions beyond this grammar remain unsupported. A SET with no matches inserts through a concrete object path. Ambiguous missing-path insertion and some input error wording differ from Kvrocks.

Kvslate limits documents to depth 64 (root depth zero), 4,096 values and 1 MiB of encoded JSON. Requests also have aggregate work, selection, mutation, and reply limits. Kvrocks defaults to 1,024 JSON nesting levels. Oversized requests fail before writes. JSON integers are exact through signed 64-bit and unsigned 64-bit ranges. Decimal and exponent forms use binary64. Kvrocks has additional large-number representations. Exponents outside finite binary64 are rejected.

The existing migration importer rejects both `json` and `ReJSON-RL` at source preflight.

The decoder uses existing `serde_json` (MIT OR Apache-2.0) with its round-trip float feature and makes the existing transitive `serde` (MIT OR Apache-2.0) a direct dependency to enforce parse limits and retain the first duplicate field.

| Command | Forms checked against Kvrocks |
| --- | --- |
| JSON.NUMINCRBY, JSON.NUMMULTBY | Integer and fractional operations, duplicate union targets, mixed types, no matches, malformed operands, missing keys, wrong types, and overflow with zero partial writes |
| JSON.STRAPPEND, JSON.STRLEN | UTF-8 byte lengths, escaped NUL, mixed matches, missing keys, wrong types, and append size rollback |
| JSON.TOGGLE | Default and explicit paths, repeated union targets, boolean-to-integer replies, mixed types, missing keys, and wrong type |

Numeric results and array edit results follow reverse JSONPath location order. String append and toggle follow ascending location order. Read selections preserve path order and duplicates. Mutating selectors deduplicate locations. Arithmetic uses binary64 like the reference, with a finite-result check before the write. Exact integral arithmetic results in the signed 64-bit range use JSON integers. The document decoder preserves `-0` as integer zero and stores floating zero as `0.0`. Integers beyond the signed-negative or unsigned-positive range and non-finite exponents are rejected. Kvrocks also has an out-of-range numeric representation.

Kvslate supports the root-only form of STRAPPEND. The pinned server closed the fixture connection on that form and on malformed JSON input in the exploratory run, so the fixture compares well-formed explicit-path appends and tests the safe root form locally.

COPY and RENAME operate on the inline value and preserve its absolute deadline. SCAN TYPE accepts the Kvrocks name `ReJSON-RL` as an alias for `json`. Kvrocks rejects DUMP for JSON. Kvslate uses the module payload described below.

| Command | Forms checked against Kvrocks |
| --- | --- |
| JSON.ARRAPPEND, JSON.ARRINSERT | Multiple JSON values, mixed matches, negative insertion, out-of-range indexes, missing keys, wrong type, and append node-limit rollback |
| JSON.ARRINDEX, JSON.ARRLEN | Explicit ranges, negative indexes, exclusive stop and stop zero, scalar and structured equality, mixed matches, lengths, missing keys, and wrong types |
| JSON.ARRPOP, JSON.ARRTRIM | Default and explicit indexes, clamped positive and negative indexes, empty and mixed matches, missing keys, wrong types, and resulting contents |
| JSON.OBJKEYS, JSON.OBJLEN | Ordered field names, empty objects, mixed matches, missing keys, and wrong types |
| JSON.CLEAR | Emptying arrays and objects, setting numbers to zero, leaving other JSON scalars intact, repeat clear, missing keys, and wrong type |

ARRINDEX supports omitted bounds and safely returns `-1` for an empty matched array. The pinned server closed the fixture connection in exploratory probes involving these forms. The reference fixture uses explicit bounds and nonempty arrays for ARRINDEX. Read-only missing paths return empty outer arrays. Invalid ARRINSERT positions return a null slot, while ARRPOP clamps an out-of-range index to the nearest end.

| Command | Forms checked against Kvrocks |
| --- | --- |
| JSON.MGET | Explicit path, binary and repeated keys, missing keys, wrong type, missing paths, invalid path, ordered results, and aggregate work limits |
| JSON.MSET | Repeated edits to one document, multiple binary keys, nested insertion, root creation, missing-root and wrong-type rollback, node-limit rollback across keys, and exact TTL preservation |
| JSON.MERGE | Root and nested object merge, removal with null fields, preserving embedded nulls when inserting a missing field, malformed input on an existing key, missing-root constraint, and wrong type |

A rejected MSET leaves every input key and deadline as they were. Later tuples on the same key see earlier tuples. A successful MSET publishes all new roots in the same durable transaction.

| Command | Forms checked against Kvrocks |
| --- | --- |
| JSON.FORGET | Path deletion, missing keys, wrong type, and execution with INFO and RESP in one watched transaction |
| JSON.INFO | Inline JSON storage format, missing keys, and wrong type |
| JSON.DEBUG | MEMORY at the root and a matching path, missing keys with and without a path, unknown subcommand, and wrong type |
| JSON.RESP | Implicit root, explicit root, path arrays, nested JSON object and array markers, strings with escaped NUL, booleans, binary64 bulk text, signed integer replies, null tags, missing paths, missing keys, and wrong type |

RESP emits unsigned integers greater than `i64::MAX` as exact decimal bulk strings. The pinned Kvrocks server wraps these to negative RESP integers. DEBUG MEMORY reports the compact JSON encoding length of each match. INFO reports the inline JSON storage format. Kvslate's shared registry provides read/write flags and key ranges. Kvslate uses simple strings for COMMAND INFO flag entries while Kvrocks uses bulk strings. Kvrocks also marks JSON.ARRTRIM, JSON.CLEAR and JSON.DEL with `no-dbsize-check`.

## COPY, DUMP and RESTORE

COPY, RENAME and MOVE retain JSON as an inline document and preserve the absolute expiry. DUMP emits a CRC64-protected RDB version 11 module record with type name `KvslateJS` and encoding version 1. Its body is one compact JSON string. RESTORE validates the checksum, module identity, framing and JSON limits before it stages any write. ABSTTL and REPLACE use the normal keyspace rules. As with other types, the RESTORE command and payload must fit in one request frame. [Redis 7.2.17 RDB module framing](https://github.com/redis/redis/blob/7.2.17/src/rdb.h)

Kvrocks 2.17.0 rejects DUMP on JSON and rejects the Kvslate module record on RESTORE. Redis 7.2.17 has no native JSON type and returns `ERR Bad data format` for the Kvslate payload. The fixture compares the replies that both pins return and checks exact Kvslate-to-Kvslate content and deadlines before and after SIGKILL, including cross-DB COPY.

When a watched key receives no document write, Kvslate preserves the watch for a missing-path DEL, empty ARRPOP or CLEAR, and a TOGGLE or NUMINCRBY with no applicable match. Kvrocks aborts EXEC in those cases. Both abort on a SET that rewrites the same value. Kvrocks returns bulk null for the aborted RESP2 EXEC, while Kvslate returns an array null.

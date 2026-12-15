# Strings

| Commands | Reply and supported options |
| --- | --- |
| `GET`, `MGET` | Bulk, null bulk or ordered bulk array. GET on a hash returns WRONGTYPE. MGET emits null for non-string keys. |
| `SET`, `MSET` | OK, or null for a failed SET condition. `SET` accepts `NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, and `KEEPTTL`. GET returns the old bulk value or null, with type checking before the condition. MSET writes pairs atomically, with the last value winning for duplicate keys. |
| `INCR`, `INCRBY`, `DECR`, `DECRBY` | Signed integer result, with strict integer syntax and checked arithmetic. |

## P1

The string fixture runs the same typed cases in RESP2 and RESP3 on the local server, Redis 7.2.17 and Kvrocks 2.17.0. It checks direct commands, pipelined replies, and ordered execution under `WATCH` and `EXEC`.

| Command | Verified forms and effects |
| --- | --- |
| `STRLEN` | Binary byte length, zero for missing keys, wrong-type error. |
| `SETNX` | Integer 1 for new or expired keys and 0 for existing strings or hashes. A failed condition preserves the watched revision on Kvslate and Redis. |
| `SETEX`, `PSETEX` | Status reply, second and millisecond deadlines, overwrite of a hash, and rejection of zero expiry with the old value intact. |
| `GETSET` | Old binary bulk or protocol-specific null. Overwrite clears the deadline. A hash produces a wrong-type error and stays intact. |
| `GETDEL` | Old binary bulk or null. Deletion invalidates a watch. A hash produces a wrong-type error and stays intact. |
| `GETEX` | Read with no options, relative `EX` and `PX`, absolute `EXAT` and `PXAT`, repeated matching expiry options, and `PERSIST`. A positive absolute deadline in the past deletes the key and returns its old value. Conflicting units are syntax errors. Missing keys return null and hashes return wrong-type errors for valid options. |

Kvslate matches Redis on the tested forms. Kvrocks prefixes wrong-type replies with `ERR Invalid argument: ` and omits the command name from invalid `SETEX` and `PSETEX` expiry errors. For `GETEX`, Kvrocks validates each expiry argument before looking up the key, uses `ERR out of numeric range` for zero, `ERR not started as an integer` for an invalid integer, and `ERR no more item to parse` for a missing expiry operand. Kvslate and Redis validate the final expiry argument after looking up the string and reject relative millisecond overflow. Kvrocks accepted the maximum signed 64-bit millisecond delay in the probe. Kvrocks aborts a watch after a failed `SETNX` and uses null bulk for an aborted RESP2 `EXEC`. Kvslate and Redis use null array for that abort.

The local fixture holds pipelined `GETSET`, `GETEX` and `GETDEL` replies behind the configured WAL flush interval. After SIGKILL, it checks the acknowledged binary replacement, exact absolute deadline, deleted key and persistent `SETNX` value.

## P2 binary editing

| Command | Verified forms and effects |
| --- | --- |
| `APPEND` | Binary suffix, new byte length, empty input creates an empty string, existing deadline preserved, wrong type rejected. |
| `GETRANGE`, `SUBSTR` | Binary slices, inclusive positive and negative offsets, clipping, out-of-order and missing ranges, empty strings, wrong-type errors. |
| `SETRANGE` | Binary overwrite and zero padding, empty input leaves a missing key absent, and successful edits preserve the deadline. Negative offsets and wrong types return errors. |
| `LCS` | Binary subsequence, `LEN`, `IDX`, `WITHMATCHLEN`, `MINMATCHLEN`, empty result for missing input, distinct wrong-type error, and rejection of `LEN IDX`. `IDX` returns alternating entries in RESP2 and a map in RESP3. |

Kvslate follows Redis's signed 64-bit range offsets and returns an empty bulk string for a missing or empty range. Kvrocks bounds offsets to a signed 32-bit integer and can return null for those ranges. In the pinned fixture, offsets far before the start returned null in Kvrocks and the leading byte in Redis and Kvslate. Kvrocks uses the generic integer error for a negative `SETRANGE` offset, the prefixed wrong-type error for a hash, and reports a nonnumeric `MINMATCHLEN` as `ERR not started as an integer`. The latter is a generic invalid-integer error on Redis and Kvslate.

Kvslate accepts string growth and zero padding through 1 MiB. LCS checks the full dynamic programming table against a 262,144-cell limit before allocation. Local tests exercise the exact accepted size, the first rejected range write, rejected appends and LCS requests, per-command errors inside `EXEC`, and sparse bytes and exact deadlines after SIGKILL.

## P2 atomic conditions and arithmetic

| Command | Verified forms and effects |
| --- | --- |
| `MSETNX` | All keys must be absent, including when an existing key has another type. A duplicate absent key succeeds and its last value wins. A failed condition leaves every key and watch unchanged on Kvslate. |
| `MSETEX` | Positive key count, integer success, and all-keys `NX` or `XX` conditions. Supports `KEEPTTL`, `EX`, `PX`, `EXAT` and `PXAT`. Duplicate keys use the last value. This command can overwrite a hash. |
| `CAS` | Binary comparison, with -1 for a missing key, 0 for mismatch and 1 for replacement. Defaults to clearing the old deadline and accepts `EX`, `PX`, `EXAT` and `PXAT`. Rejects wrong types. |
| `CAD` | Binary comparison, with -1 for a missing key, 0 for mismatch and 1 for deletion. Rejects wrong types. |
| `DELEX` | Unconditional string deletion, `IFEQ` and `IFNE` with binary values, and `IFDEQ` and `IFDNE` with case-insensitive, 16-character XXH3-64 digests. Returns 0 for missing or mismatched keys and 1 for deletion. Rejects wrong types and invalid digest lengths. Digest tests cover short, medium and multi-block values. |
| `INCRBYFLOAT` | Binary64 decimal arithmetic, a bulk string with up to 17 significant digits, and identical stored and returned bytes. Preserves the deadline, treats a missing or empty string as zero, and rejects wrong types and nonfinite results before writing. |

Redis 7.2.17 does not register `MSETEX`, `CAS`, `CAD` or `DELEX`. The supported forms follow Kvrocks, apart from canonical wrong-type errors in Kvslate. Kvslate also rejects a relative expiry that would overflow its signed millisecond deadline. The legacy `COMMAND INFO` fields report zero key positions for `MSETEX`, matching Kvrocks. `COMMAND GETKEYS` uses the declared count and returns only the keys, in order, including binary keys.

`MSETEX` reuses the dynamic key extraction introduced by the lists lane. The separate shared commit `Support explicit first-key positions in COMMAND` updates `src/command.rs` and `src/command/connection.rs` so `BITOP` can declare position 2.

`INCRBYFLOAT` follows Kvrocks binary64 arithmetic and general-format rendering. For example, incrementing `0.1` by `0.2` yields `0.30000000000000004` on Kvslate and Kvrocks and `0.3` on Redis. Redis's extended precision also accepts exponents beyond the binary64 range and hex floats. Kvslate uses a generic invalid-float error for nonnumeric stored strings where Kvrocks adds a status prefix and different text. Redis uses an unprefixed nonfinite-result error. Kvslate preserves hashes on wrong-type errors.

The local fixture checks failed multi-key conditions, failed CAS under WATCH, and overflow in EXEC. The reopen check verifies the binary replacement and deadline, deletion, persistent numeric text, and absence of keys from failed conditions after SIGKILL.

## Bitmaps and bitfields

| Command | Verified forms and effects |
| --- | --- |
| `GETBIT`, `SETBIT` | Most-significant-bit first within each byte, integer old bit, zero for missing bits and keys, zero padding on sparse writes, and rejection of out-of-domain offsets, invalid bits and wrong types. |
| `BITCOUNT`, `BITPOS` | Whole strings, byte and bit ranges, negative offsets, missing keys, and invalid arguments. For `BITPOS 0`, implicit trailing zeros apply only with no explicit end. |
| `BITOP` | `AND`, `OR`, `XOR`, unary `NOT`, destination aliasing, unequal source lengths and missing sources. A result replaces the destination and clears its TTL. A zero-length result deletes the destination. Wrong-type inputs leave the destination intact. |
| `BITFIELD` | `GET`, `SET` and `INCRBY` with signed widths through 64 bits and unsigned widths through 63, literal and `#` offsets, overflow `WRAP`, `SAT` and `FAIL`, and ordered replies. Failed fields return a protocol-specific null. Redis and Kvslate can create the zero-padded string when a failing operation extends its length. |
| `BITFIELD_RO` | Read-only `GET`, including missing bits. It rejects mutating subcommands and leaves missing keys absent. |

Kvslate uses the binary string representation used by Redis. Kvrocks creates native bitmap values for bitmap writes to missing keys and for `BITOP` destinations. It supports `GET` on those values but reports type `bitmap` and rejects `STRLEN`. Its `BITOP` rejects ordinary string sources with `ERR Not implemented: WRONGTYPE …`. Kvrocks bitfield reads and writes over native bitmaps use a different bit order in the tested cases, leave a missing key absent on a failed extending field, return an empty array on hash input, and wrap the tested signed 64-bit minimum-minus-one case to -2. Kvslate and Redis wrap that case to the signed maximum. Kvrocks accepts uppercase or zero-padded width descriptors rejected by Kvslate and Redis. Kvslate parses range operands before missing-key lookup. Redis can return its missing-key default before parsing an invalid range. Kvrocks prefixes the other wrong-type errors.

Bitmap growth is capped at 1 MiB. `BITFIELD` checks the furthest write of all subcommands before allocation or mutation. `BITOP` accepts up to 2 MiB of aggregate source bytes and reads sources before writing the destination. Tests check the last writable bit, the first rejected offset, a failing late field inside the same command, an over-budget store in `EXEC`, and exact counts, positions and TTL after SIGKILL. `COMMAND GETKEYS BITOP` starts at the destination in argument 2 and preserves source order and repetitions.

An unsigned saturating `SET` treats a negative operand as unsigned and saturates to the maximum. A subsequent negative `INCRBY` can saturate to zero. Kvrocks invalidates `WATCH` for same-value `SETBIT` and `BITFIELD SET` in the tested cases. Redis and Kvslate preserve the watch when the value and length stay the same.

## HyperLogLog

| Command | Verified forms and effects |
| --- | --- |
| `PFADD` | Binary elements, multiple elements, duplicate additions, empty creation, and invalid strings and wrong types. Returns 1 when it creates a sketch or changes any register. |
| `PFCOUNT` | Single-key estimate and union estimate, missing keys as empty, duplicate sources, fixed-corpus accuracy, and errors for invalid strings, invalid payloads and wrong types. |
| `PFMERGE` | Union with the existing destination, including destination aliasing, repeated merges, missing inputs and an empty source list. Preserves the live destination's deadline. Invalid input or a work-limit error leaves the destination unchanged. |

Kvslate stores Redis-compatible `HYLL` bytes inside an ordinary string. It writes dense encoding 0 and accepts dense encoding 0 and sparse encoding 1. Writes are always dense, so a small sketch can have different bytes and length on Kvslate and Redis. `PFCOUNT` computes the estimate without writing a cache into the stored string. The fixture exchanges actual Redis sparse and dense payloads in both directions, checks exact estimates after interchange, and verifies byte-for-byte recovery after SIGKILL. Register merge work is capped at 128 inputs, including an existing or missing merge destination. Malformed sparse runs and out-of-domain dense ranks fail validation. [Redis 7.2.17 HyperLogLog implementation](https://github.com/redis/redis/blob/7.2.17/src/hyperloglog.c).

Kvrocks uses type `hyperloglog`, rejects `GET` and `STRLEN` for these values, and reports an ordinary string used with `PFADD` or `PFCOUNT` as the prefixed wrong-type error. Kvrocks leaves the key absent for `PFADD key` and `PFMERGE key` on missing keys. Kvslate and Redis create an empty sketch. In the tested merge containing a plain string source, Kvrocks skips that source. Kvslate and Redis return an invalid HyperLogLog error. All three produce estimates within the fixture's tolerance for the 4,000-element union.

Kvslate sketches use the existing string root and value codec. The existing importer copied a Redis sketch and bitmap as strings, and verified both exact records and the sketch deadline before and after SIGKILL. Native Kvrocks `hyperloglog` and `bitmap` both failed preflight. The target stayed empty, including for an ordinary string in the same source.

# Strings

| Commands | Options and replies |
| --- | --- |
| `GET`, `MGET`, `STRLEN` | `GET` returns a bulk string or null. `MGET` returns null for each missing key or key of another type. `STRLEN` counts bytes. |
| `SET`, `MSET` | `SET` accepts `NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, and `KEEPTTL`. `GET` returns the previous value. `MSET` writes key/value pairs. |
| `SETNX`, `MSETNX` | Write only if all target keys are absent. Repeated keys in `MSETNX` use the last value. |
| `SETEX`, `PSETEX` | Set a string with a deadline in seconds or milliseconds. |
| `GETSET`, `GETDEL`, `GETEX` | Return the old value. `GETSET` replaces it and clears its deadline. `GETDEL` deletes it. `GETEX` accepts `EX`, `PX`, `EXAT`, `PXAT`, or `PERSIST`. |
| `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCRBYFLOAT` | Use signed 64-bit integers or finite binary64 decimals. Increments preserve the deadline. |
| `APPEND`, `SETRANGE` | Append or replace bytes and preserve the deadline. `SETRANGE` pads gaps with zero bytes. |
| `GETRANGE`, `SUBSTR` | Read inclusive byte ranges. Negative offsets count from the end. |
| `LCS` | Accepts `LEN` or `IDX`. Index output supports `MINMATCHLEN` and `WITHMATCHLEN`. `IDX` returns RESP2 pairs or a RESP3 map. |

## Additional string commands

Redis 7.2 does not have these forms.

| Command | Options and replies |
| --- | --- |
| `MSETEX numkeys key value [key value ...] [options]` | Accepts `NX` or `XX` and `EX`, `PX`, `EXAT`, `PXAT`, or `KEEPTTL`. Returns 1 for success or 0 for a failed condition. |
| `CAS key old new [expiry]` | Replaces a matching string. Accepts `EX`, `PX`, `EXAT`, or `PXAT`. Without expiry, it clears the deadline. |
| `CAD key old` | Deletes a matching string. `CAD` and `CAS` return -1 for a missing key, 0 for a mismatch, and 1 for success. |
| `DELEX key [condition value]` | Accepts `IFEQ` and `IFNE` for byte comparison. `IFDEQ` and `IFDNE` take a 16-digit hexadecimal XXH3-64 digest. Returns the number deleted. |

## Bitmaps and HyperLogLog

| Commands | Options and replies |
| --- | --- |
| `GETBIT`, `SETBIT` | Number bits from the most significant bit of each byte. `SETBIT` returns the previous bit. |
| `BITCOUNT`, `BITPOS` | Accept optional ranges in `BYTE` or `BIT` units. Negative offsets count from the end. |
| `BITOP` | Accepts `AND`, `OR`, `XOR`, and unary `NOT`. Replaces the destination and clears its deadline. |
| `BITFIELD`, `BITFIELD_RO` | Accept `GET` with literal or `#` offsets. `BITFIELD` also accepts `SET`, `INCRBY`, and `OVERFLOW WRAP`, `SAT`, or `FAIL`. |
| `PFADD`, `PFCOUNT`, `PFMERGE` | Add elements, estimate a count or union, and merge sketches. `PFMERGE` includes the existing destination and keeps its deadline. |

## Limits and Redis differences

- A string or bitmap can use up to 1 MiB. `BITOP` reads up to 2 MiB of source bytes.
- `BITFIELD` accepts signed widths up to 64 bits and unsigned widths up to 63 bits.
- `LCS` limits the comparison table to 262,144 cells.
- HyperLogLog merges accept up to 128 inputs, including the destination for `PFMERGE`.
- `INCRBYFLOAT` uses up to 17 significant digits. It has the same [Redis precision difference as `HINCRBYFLOAT`](hashes.md#limits-and-redis-differences).
- Kvslate reads dense and sparse Redis HyperLogLog values. It writes dense values and leaves stored bytes unchanged on `PFCOUNT`.

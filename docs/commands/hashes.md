# Hashes

| Commands | Options and replies |
| --- | --- |
| `HSET`, `HMSET`, `HSETNX` | Accept field/value pairs. `HSETNX` adds absent fields and returns their count. If a new field occurs more than one time, the last value applies. |
| `HGET`, `HMGET`, `HGETALL` | Return one value, an ordered array of values, or all pairs. `HGETALL` uses a flat array in RESP2 and a map in RESP3. |
| `HDEL`, `HLEN`, `HEXISTS`, `HSTRLEN` | Return the number of deleted fields, the field count, the field presence, or the value length in bytes. |
| `HKEYS`, `HVALS` | Return an array of fields or values. |
| `HINCRBY`, `HINCRBYFLOAT` | Add a signed 64-bit integer or a binary64 decimal. A missing field starts at zero. |
| `HRANDFIELD key [count [WITHVALUES]]` | A positive count selects distinct fields. A negative count samples with replacement. Without a count, returns one field or null. |
| `HRANGEBYLEX key min max [REV] [LIMIT offset count]` | Returns flat field/value pairs in byte order. `[` includes a bound and `(` excludes a bound. `-` and `+` are open bounds. `REV` takes the upper bound first. |
| `HSETEXPIRE key seconds field value [field value ...]` | Writes the pairs and sets the deadline of the whole hash. With zero seconds, the hash expires after the command time moves forward. |
| `HSCAN` | Returns field/value pairs in pages. See [scans](scans.md). |

## Hash field expiry

Redis 7.4 adds these field expiry commands. Each form takes `FIELDS n field [field ...]`.
Each form returns an integer for each requested field.

| Commands | Options and replies |
| --- | --- |
| `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT` | Take a relative or absolute time in seconds or milliseconds. An optional `NX`, `XX`, `GT`, or `LT` comes after the time. |
| `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` | Return the remaining time or the absolute time. Seconds round up. |
| `HPERSIST` | If it clears a field deadline, returns 1. |

The setters return 1 for success, 0 for a failed condition, and 2 for immediate deletion.
All forms return -2 for a missing field or key. Queries and `HPERSIST` return -1 for a persistent field.
With `GT` or `LT`, a persistent field has an infinite deadline.

`HSET`, `HMSET`, and `HSETEXPIRE` clear the deadlines on fields that they overwrite.
Increments keep live field deadlines. Key deadlines and field deadlines are independent.

## Limits and Redis differences

- For direct `HGETALL`, `HKEYS`, `HVALS`, and `HRANDFIELD`, the [collection snapshot limits](../architecture.md#limits) apply.
- `HRANGEBYLEX` accepts up to 4,096 live fields and uses the 2 MiB reply limit.
- A hash can have up to 4,096 timed fields and 512 distinct deadlines. The maximum deadline is 2⁴⁶ − 1 milliseconds.
- Redis 7.2 accepts one pair for `HSETNX`. Kvslate accepts more than one pair. Redis 7.2 does not have `HRANGEBYLEX` and `HSETEXPIRE`.
- `HINCRBY` accepts leading zeros and negative zero. `HINCRBYFLOAT` returns up to 17 significant digits.
- If you add `1e20` to `1`, Kvslate returns and stores `1e+20`. Redis 7.2.17 returns `100000000000000000000` on Linux amd64 and `100000000000000000001` on Linux arm64.
- `HRANDFIELD WITHVALUES` returns flat pairs in both protocols. Redis uses nested pairs in RESP3.
- Relocation preserves live field deadlines. `DUMP` and the importer reject hashes with live field deadlines. `RESTORE` rejects field expiry payloads.

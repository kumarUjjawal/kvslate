# Hashes

| Commands | Options and replies |
| --- | --- |
| `HSET`, `HMSET`, `HSETNX` | Accept field/value pairs. `HSETNX` adds absent fields and returns their count. The last value for a repeated new field wins. |
| `HGET`, `HMGET`, `HGETALL` | Return one value, an ordered array of values, or all pairs. `HGETALL` uses a flat array in RESP2 and a map in RESP3. |
| `HDEL`, `HLEN`, `HEXISTS`, `HSTRLEN` | Return the number deleted, the field count, field presence, or the value length in bytes. |
| `HKEYS`, `HVALS` | Return an array of fields or values. |
| `HINCRBY`, `HINCRBYFLOAT` | Add a signed 64-bit integer or a binary64 decimal. A missing field starts at zero. |
| `HRANDFIELD key [count [WITHVALUES]]` | Positive counts select distinct fields. Negative counts sample with replacement. One field or null returns without a count. |
| `HRANGEBYLEX key min max [REV] [LIMIT offset count]` | Returns flat field/value pairs in byte order. Use `[` for inclusion, `(` for exclusion, and `-` or `+` for open bounds. `REV` takes the upper bound first. |
| `HSETEXPIRE key seconds field value [field value ...]` | Writes the pairs and sets the deadline of the whole hash. Zero seconds expires the hash after command time moves forward. |
| `HSCAN` | Pages through field/value pairs. See [scans](scans.md). |

## Hash field expiry

Redis 7.4 adds these field expiry commands. Every form takes `FIELDS n field [field ...]` and returns an integer for each requested field.

| Commands | Options and replies |
| --- | --- |
| `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT` | Take a relative or absolute time in seconds or milliseconds, then optional `NX`, `XX`, `GT`, or `LT`. |
| `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` | Return remaining or absolute time. Seconds round up. |
| `HPERSIST` | Returns 1 when it clears a field deadline. |

The setters return 1 for success, 0 for a failed condition, and 2 for immediate deletion.
All forms return -2 for a missing field or key. Queries and `HPERSIST` return -1 for a persistent field.
With `GT` or `LT`, a persistent field has an infinite deadline.

`HSET`, `HMSET`, and `HSETEXPIRE` clear deadlines on fields they overwrite.
Increments keep live field deadlines. Key and field deadlines are independent.

## Limits and Redis differences

- Hash enumeration and sampling accept up to 4,096 fields. The 2 MiB reply limit applies.
- A hash can have up to 4,096 timed fields and 512 distinct deadlines. The deadline maximum is 2⁴⁶ − 1 milliseconds.
- Redis 7.2 accepts one pair for `HSETNX`. Kvslate accepts more than one pair. Redis 7.2 lacks `HRANGEBYLEX` and `HSETEXPIRE`.
- `HINCRBY` accepts leading zeros and negative zero. `HINCRBYFLOAT` returns up to 17 significant digits.
- If you add `1e20` to `1`, Kvslate returns and stores `1e+20`. Redis 7.2.17 returns `100000000000000000000` on Linux amd64 and `100000000000000000001` on Linux arm64.
- `HRANDFIELD WITHVALUES` returns flat pairs in both protocols. Redis uses nested pairs in RESP3.
- Relocation preserves live field deadlines. `DUMP` and the importer reject hashes with live field deadlines. `RESTORE` rejects field expiry payloads.

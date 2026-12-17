# Sorted sets and geo

| Commands | Options and replies |
| --- | --- |
| `ZADD`, `ZINCRBY` | `ZADD` accepts `NX`, `XX`, `GT`, `LT`, `CH`, and `INCR`. `INCR` takes one pair. Scores accept signed infinity. |
| `ZREM`, `ZSCORE`, `ZMSCORE`, `ZCARD` | Remove members, read one or more scores, or count members. |
| `ZRANK`, `ZREVRANK` | Return the zero-based rank. `WITHSCORE` also returns the score. |
| `ZCOUNT`, `ZLEXCOUNT` | Return the count for a score range or a bytewise lexicographic range. The two commands support inclusive, exclusive, and open bounds. |
| `ZRANDMEMBER key [count [WITHSCORES]]` | A positive count selects distinct members. A negative count samples with replacement. |
| `ZRANGE`, `ZRANGESTORE` | Select by rank, `BYSCORE`, or `BYLEX`. Accept `REV`. Accept `LIMIT offset count` for score ranges and lexicographic ranges. `ZRANGE` accepts `WITHSCORES` for rank ranges and score ranges. |
| `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX` | Legacy forms of `ZRANGE`. For score ranges and lexicographic ranges, the reverse forms accept the upper bound first. |
| `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX` | Remove the members in the specified range and return the count. |
| `ZPOPMIN`, `ZPOPMAX` | Remove and return pairs from one end. Accept an optional nonnegative count. |
| `ZMPOP numkeys key [key ...] MIN\|MAX [COUNT n]` | Pops from the first available sorted set. Returns its key and nested pairs, or null. |
| `BZPOPMIN`, `BZPOPMAX`, `BZMPOP` | Blocking pops. The single-member forms take a timeout last and return the key, the member, and the score. `BZMPOP` takes a timeout first. |
| `ZUNION`, `ZINTER`, `ZUNIONSTORE`, `ZINTERSTORE` | Accept `WEIGHTS` and `AGGREGATE SUM\|MIN\|MAX`. Read forms accept `WITHSCORES`. |
| `ZDIFF`, `ZDIFFSTORE`, `ZINTERCARD` | Difference keeps scores from the first input. `ZDIFF` accepts `WITHSCORES`. `ZINTERCARD` accepts `LIMIT n`. A positive value sets the maximum count. |
| `ZSCAN` | Returns a cursor and flat member/score pairs. See [scans](scans.md). |

Equal scores sort by member bytes. If the scores differ, lexicographic ranges still use member bytes.

Store forms replace the destination and clear its deadline. An empty result deletes the destination.

Blocking timeouts use seconds. A timeout of zero waits without a time limit.
Inside `EXEC`, blocking pops do not wait.

## Geo

| Commands | Options and replies |
| --- | --- |
| `GEOADD` | Accepts `NX`, `XX`, and `CH` before the triplets of longitude, latitude, and member. |
| `GEOPOS`, `GEOHASH` | Return coordinates or hash strings. Coordinates are bulk strings in RESP2 and doubles in RESP3. |
| `GEODIST` | Returns a bulk decimal. Accepts `m`, `km`, `ft`, or `mi`. |
| `GEORADIUS`, `GEORADIUSBYMEMBER`, `GEORADIUS_RO`, `GEORADIUSBYMEMBER_RO` | Search by radius from coordinates or from a member. Only the write forms accept `STORE` or `STOREDIST`. |
| `GEOSEARCH`, `GEOSEARCHSTORE` | Accept `FROMMEMBER` or `FROMLONLAT`, and `BYRADIUS` or `BYBOX`. The store form accepts `STOREDIST`. |

Searches accept `ASC`, `DESC`, and `COUNT n [ANY]`. Read forms accept `WITHCOORD`, `WITHDIST`, and `WITHHASH`.
Without a specified order, the result order can be different from Redis. `COUNT ANY` can select different members.
Scores outside the geographic encoding range return missing coordinates.

## Limits

For direct range reads, `ZCOUNT`, `ZLEXCOUNT`, `ZRANK`, and `ZREVRANK`, the [collection snapshot limits](../architecture.md#limits) apply.

Direct range removals, range stores, algebra stores, and `ZPOPMIN` or `ZPOPMAX` with a count use an 8,192-row work limit.
For algebra, this limit includes membership checks.
Sample reads, algebra reads, other pops, and geo searches use a 4,096-row work limit.
Inside `MULTI`/`EXEC` and Lua, these commands use a 4,096-row work limit.

The 2 MiB temporary data and reply limits apply to these writes and to the reads with a 4,096-row limit.
Range removals, pops, and stores also use a 4 MiB limit on index write data.
If an operation fails, both sorted-set indexes stay the same.

# Sorted sets and geo

| Commands | Options and replies |
| --- | --- |
| `ZADD`, `ZINCRBY` | `ZADD` accepts `NX`, `XX`, `GT`, `LT`, `CH`, and `INCR`. `INCR` takes one pair. Scores accept signed infinity. |
| `ZREM`, `ZSCORE`, `ZMSCORE`, `ZCARD` | Remove members, read one or more scores, or count members. |
| `ZRANK`, `ZREVRANK` | Return the zero-based rank. `WITHSCORE` also returns the score. |
| `ZCOUNT`, `ZLEXCOUNT` | Count score or bytewise lexicographic ranges. Both support inclusive, exclusive, and open bounds. |
| `ZRANDMEMBER key [count [WITHSCORES]]` | Positive counts select distinct members. Negative counts sample with replacement. |
| `ZRANGE`, `ZRANGESTORE` | Select by rank, `BYSCORE`, or `BYLEX`. Accept `REV` and score or lexicographic `LIMIT offset count`. `ZRANGE` accepts `WITHSCORES` for ranks and scores. |
| `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX` | Legacy forms of `ZRANGE`. Reverse forms accept the upper bound first for score and lexicographic ranges. |
| `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX` | Remove members in the specified range and return the count. |
| `ZPOPMIN`, `ZPOPMAX` | Remove and return pairs from one end. Accept an optional nonnegative count. |
| `ZMPOP numkeys key [key ...] MIN\|MAX [COUNT n]` | Pops from the first available sorted set. Returns its key and nested pairs or null. |
| `BZPOPMIN`, `BZPOPMAX`, `BZMPOP` | Blocking pops. The single-member forms take a timeout last and return key, member, and score. `BZMPOP` takes a timeout first. |
| `ZUNION`, `ZINTER`, `ZUNIONSTORE`, `ZINTERSTORE` | Accept `WEIGHTS` and `AGGREGATE SUM\|MIN\|MAX`. Read forms accept `WITHSCORES`. |
| `ZDIFF`, `ZDIFFSTORE`, `ZINTERCARD` | Difference keeps scores from the first input. `ZDIFF` accepts `WITHSCORES`. `ZINTERCARD` accepts `LIMIT n`, where a positive value caps the count. |
| `ZSCAN` | Returns a cursor and flat member/score pairs. See [scans](scans.md). |

Equal scores sort by member bytes. Lexicographic ranges use member bytes even when scores differ.
Store forms replace the destination and clear its deadline. An empty result deletes the destination.
Blocking timeouts use seconds, with zero for an indefinite wait. Inside `EXEC`, blocking pops run without waiting.

## Geo

| Commands | Options and replies |
| --- | --- |
| `GEOADD` | Accepts `NX`, `XX`, and `CH` before longitude, latitude, and member triplets. |
| `GEOPOS`, `GEOHASH` | Return coordinates or hash strings. Coordinates are bulk strings in RESP2 and doubles in RESP3. |
| `GEODIST` | Returns a bulk decimal. Accepts `m`, `km`, `ft`, or `mi`. |
| `GEORADIUS`, `GEORADIUSBYMEMBER`, `GEORADIUS_RO`, `GEORADIUSBYMEMBER_RO` | Search by radius from coordinates or a member. Only the write forms accept `STORE` or `STOREDIST`. |
| `GEOSEARCH`, `GEOSEARCHSTORE` | Accept `FROMMEMBER` or `FROMLONLAT`, and `BYRADIUS` or `BYBOX`. The store form accepts `STOREDIST`. |

Searches accept `ASC`, `DESC`, and `COUNT n [ANY]`. Read forms accept `WITHCOORD`, `WITHDIST`, and `WITHHASH`.
Without a specified order, result order can differ from Redis. `COUNT ANY` can select different members.
Scores outside the geographic encoding range return missing coordinates.

## Limits

Ranges, pops, algebra, and geo searches use a 4,096-row work limit. For algebra, this includes membership checks.
The temporary data, write, and reply limits also apply. A failed operation leaves both sorted-set indexes unchanged.

# Sets

| Commands | Options and replies |
| --- | --- |
| `SADD`, `SREM`, `SISMEMBER`, `SCARD`, `SMEMBERS` | Accept binary members. `SMEMBERS` returns a RESP2 array or a RESP3 set. |
| `SMISMEMBER` | Returns integer predicates in request order. The reply includes repeated members. |
| `SPOP key [count]` | Removes distinct members. Without a count, returns a bulk member or null. With a count, returns a RESP2 array or a RESP3 set. |
| `SRANDMEMBER key [count]` | A positive count samples distinct members. A negative count samples with replacement. A reply with a count uses an array in both protocols. |
| `SMOVE source destination member` | If the source contains the member, moves the member and returns 1. If the source and the destination are the same key, returns membership and does not change the set. |
| `SINTER`, `SUNION`, `SDIFF` | Return members as a RESP2 array or a RESP3 set. The result order is not specified. |
| `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE` | Replace the destination and clear its deadline. Return the count. An empty result deletes the destination. |
| `SINTERCARD numkeys key [key ...] [LIMIT n]` | Returns the intersection count. A positive limit sets the maximum count. Zero applies the server limit. |
| `SSCAN` | Returns a cursor and an array of members. See [scans](scans.md). |

## Limits and Redis differences

- For direct `SMEMBERS` and `SRANDMEMBER`, the [collection snapshot limits](../architecture.md#limits) apply.
- If a direct `SPOP` has a count, it accepts up to 8,192 live members and results. The single-member form uses a 4,096-member limit.
- Direct set algebra store commands allow up to 8,192 scans and lookups in total and up to 8,192 member writes. Set algebra read commands use a 4,096-row limit.
- Inside `MULTI`/`EXEC` and Lua, set writes use a 4,096-row limit.
- For these writes and for set algebra reads, temporary data, encoded member keys for writes, and replies have 2 MiB limits. If a store fails, the destination stays the same.
- A scan token works one time and expires. Clients that use Redis cursors must use the Kvslate rules.
